#![deny(warnings)]

use orbit_api::proto::control_plane_client::ControlPlaneClient;
use orbit_api::proto::{NodeHeartbeat, NodeRegistration};
use std::path::PathBuf;
use std::time::Duration;
use tonic::transport::Channel;
use tonic::Request;

#[derive(Clone, Copy)]
struct CpuSample {
    total: u64,
    idle: u64,
}

fn cpu_sample() -> Option<CpuSample> {
    let line = std::fs::read_to_string("/proc/stat").ok()?
        .lines().next()?.to_owned();
    let mut values = line.split_whitespace().skip(1)
        .map(str::parse::<u64>);
    let user = values.next()?.ok()?;
    let nice = values.next()?.ok()?;
    let system = values.next()?.ok()?;
    let idle = values.next()?.ok()?;
    let iowait = values.next().and_then(Result::ok).unwrap_or(0);
    let irq = values.next().and_then(Result::ok).unwrap_or(0);
    let softirq = values.next().and_then(Result::ok).unwrap_or(0);
    let steal = values.next().and_then(Result::ok).unwrap_or(0);
    let total = [user, nice, system, idle, iowait, irq, softirq, steal]
        .into_iter().fold(0_u64, u64::saturating_add);
    Some(CpuSample { total, idle: idle.saturating_add(iowait) })
}

fn memory_sample() -> Option<(u64, u64)> {
    let content = std::fs::read_to_string("/proc/meminfo").ok()?;
    let mut total = None;
    let mut available = None;
    for line in content.lines() {
        let mut fields = line.split_whitespace();
        match fields.next()? {
            "MemTotal:" => total = fields.next()?.parse::<u64>().ok()?.checked_mul(1024),
            "MemAvailable:" => available = fields.next()?.parse::<u64>().ok()?.checked_mul(1024),
            _ => {}
        }
    }
    let total = total?;
    let used = total.saturating_sub(available?);
    Some((total, used))
}

fn disk_sample() -> Option<(u64, u64)> {
    use std::ffi::CString;
    let path = CString::new("/").ok()?;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::zeroed();
    // SAFETY: statvfs writes a complete statvfs value into the supplied storage.
    if unsafe { libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: statvfs succeeded and initialized the output structure.
    let stats = unsafe { stats.assume_init() };
    let block_size = stats.f_frsize as u64;
    let total = (stats.f_blocks as u64).saturating_mul(block_size);
    let available = (stats.f_bavail as u64).saturating_mul(block_size);
    Some((total, total.saturating_sub(available)))
}

fn cpu_used_millis(previous: &mut Option<CpuSample>, cpu_count: u32) -> u64 {
    let Some(current) = cpu_sample() else { return 0; };
    let result = previous.map_or(0, |prior| {
        let total = current.total.saturating_sub(prior.total);
        let idle = current.idle.saturating_sub(prior.idle);
        if total == 0 { 0 } else {
            u64::from(cpu_count).saturating_mul(1000)
                .saturating_mul(total.saturating_sub(idle)) / total
        }
    });
    *previous = Some(current);
    result
}

fn configured_address(name: &str, default: &str) -> Result<std::net::SocketAddr, Box<dyn std::error::Error + Send + Sync>> {
    Ok(std::env::var(name).unwrap_or_else(|_| default.to_owned()).parse()?)
}

async fn connect_control_plane(
    address: &str,
) -> Result<ControlPlaneClient<Channel>, Box<dyn std::error::Error + Send + Sync>> {
    Ok(ControlPlaneClient::connect(address.to_owned()).await?)
}

async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let node_id = std::env::var("ORBIT_NODE_ID")
        .map_err(|_| "ORBIT_NODE_ID must uniquely identify this node")?;
    let control_planes = std::env::var("ORBIT_CONTROL_PLANE_ADDRS")
        .or_else(|_| std::env::var("ORBIT_CONTROL_PLANE_ADDR"))
        .unwrap_or_else(|_| "http://127.0.0.1:9090".to_owned())
        .split(',')
        .map(str::trim)
        .filter(|address| !address.is_empty())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if control_planes.is_empty() {
        return Err("at least one control-plane gRPC endpoint is required".into());
    }
    let bind_address = configured_address("ORBIT_AGENT_ADDR", "127.0.0.1:9091")?;
    let advertise_address = std::env::var("ORBIT_AGENT_ADVERTISE_ADDR")
        .unwrap_or_else(|_| format!("http://{bind_address}"));
    let state_path = std::env::var_os("ORBIT_AGENT_STATE")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(".orbit-agent/agent.sqlite"));

    let server_path = state_path.clone();
    let server = tokio::spawn(async move {
        orbit_api::serve_agent_grpc(bind_address, &server_path).await
    });

    let cpu_count = std::thread::available_parallelism()
        .map_or(1, |count| u32::try_from(count.get()).unwrap_or(u32::MAX));
    let architecture = std::env::consts::ARCH.to_owned();
    let (memory_bytes, _) = memory_sample().ok_or("could not read host memory from /proc/meminfo")?;
    let (disk_bytes, _) = disk_sample().ok_or("could not read host disk capacity with statvfs")?;

    let mut fencing_term = 0;
    let mut fencing_index = 0;
    let mut sequence = 0_u64;
    let mut prior_cpu = None;

    loop {
        if server.is_finished() {
            return Err("local Agent gRPC server exited".into());
        }

        let mut accepted = false;
        if fencing_term == 0 || fencing_index == 0 {
            let registration = NodeRegistration {
                node_id: node_id.clone(),
                address: advertise_address.clone(),
                architecture: architecture.clone(),
                cpu_count,
                memory_bytes,
                disk_bytes,
            };
            for address in &control_planes {
                let mut client = match connect_control_plane(address).await {
                    Ok(client) => client,
                    Err(error) => {
                        eprintln!("orbit-agent: control-plane {address} unavailable: {error}");
                        continue;
                    }
                };
                match client.register_node(Request::new(registration.clone())).await {
                    Ok(response) => {
                        let reply = response.into_inner();
                        if reply.accepted {
                            fencing_term = reply.fencing_term;
                            fencing_index = reply.fencing_index;
                            accepted = fencing_term > 0 && fencing_index > 0;
                            if accepted { break; }
                        } else {
                            eprintln!("orbit-agent: registration rejected by {address}: {}", reply.reason);
                        }
                    }
                    Err(error) => eprintln!("orbit-agent: registration retry via {address}: {error}"),
                }
            }
        } else {
            sequence = sequence.saturating_add(1);
            let (_, memory_used_bytes) = memory_sample().unwrap_or((memory_bytes, memory_bytes));
            let (_, disk_used_bytes) = disk_sample().unwrap_or((disk_bytes, disk_bytes));
            let heartbeat = NodeHeartbeat {
                node_id: node_id.clone(),
                sequence,
                fencing_term,
                fencing_index,
                cpu_used_millis: cpu_used_millis(&mut prior_cpu, cpu_count),
                memory_used_bytes,
                disk_used_bytes,
                healthy: true,
            };
            for address in &control_planes {
                let mut client = match connect_control_plane(address).await {
                    Ok(client) => client,
                    Err(error) => {
                        eprintln!("orbit-agent: control-plane {address} unavailable: {error}");
                        continue;
                    }
                };
                match client.heartbeat(Request::new(heartbeat.clone())).await {
                    Ok(response) => {
                        let reply = response.into_inner();
                        if reply.accepted {
                            fencing_term = reply.fencing_term;
                            fencing_index = reply.fencing_index;
                            accepted = fencing_term > 0 && fencing_index > 0;
                            if accepted { break; }
                        } else {
                            eprintln!("orbit-agent: heartbeat rejected by {address}: {}", reply.reason);
                        }
                    }
                    Err(error) => eprintln!("orbit-agent: heartbeat retry via {address}: {error}"),
                }
            }
            if !accepted {
                // A leader change can advance the committed cluster epoch. Re-register
                // on the next cycle so a surviving node adopts the new leader's fence.
                fencing_term = 0;
                fencing_index = 0;
            }
        }

        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run().await
}
