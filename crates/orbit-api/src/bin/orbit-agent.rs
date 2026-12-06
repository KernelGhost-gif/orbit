#![deny(warnings)]

use orbit_api::proto::control_plane_client::ControlPlaneClient;
use orbit_api::proto::{NodeHeartbeat, NodeRegistration};
use std::ffi::CString;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::sleep;
use tonic::transport::Endpoint;
use tonic::Request;

fn memory_stats() -> (u64, u64) {
    let Ok(contents) = std::fs::read_to_string("/proc/meminfo") else {
        return (0, 0);
    };
    let mut total = 0_u64;
    let mut available = 0_u64;
    for line in contents.lines() {
        let Some((key, value)) = line.split_once(':') else { continue; };
        let kilobytes = value.split_whitespace().next()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        match key {
            "MemTotal" => total = kilobytes.saturating_mul(1024),
            "MemAvailable" => available = kilobytes.saturating_mul(1024),
            _ => {}
        }
    }
    (total, total.saturating_sub(available))
}

fn cpu_counters() -> Option<(u64, u64)> {
    let contents = std::fs::read_to_string("/proc/stat").ok()?;
    let cpu = contents.lines().find(|line| line.starts_with("cpu "))?;
    let values = cpu.split_whitespace().skip(1)
        .map(str::parse::<u64>)
        .collect::<Result<Vec<_>, _>>().ok()?;
    if values.len() < 5 {
        return None;
    }
    let total = values.iter().copied().fold(0_u64, u64::saturating_add);
    let idle = values[3].saturating_add(values[4]);
    Some((total, idle))
}

fn cpu_used_millis(previous: Option<(u64, u64)>, current: Option<(u64, u64)>, cores: u32) -> u64 {
    let (Some((previous_total, previous_idle)), Some((current_total, current_idle))) = (previous, current) else {
        return 0;
    };
    let total_delta = current_total.saturating_sub(previous_total);
    let idle_delta = current_idle.saturating_sub(previous_idle);
    if total_delta == 0 {
        return 0;
    }
    let busy = total_delta.saturating_sub(idle_delta);
    u64::from(cores).saturating_mul(1000).saturating_mul(busy) / total_delta
}

fn disk_stats() -> (u64, u64) {
    let Ok(path) = CString::new("/") else { return (0, 0); };
    // SAFETY: statvfs writes a statvfs structure for the stable NUL-terminated root path.
    let mut stats: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: both pointers are valid for the duration of this call.
    if unsafe { libc::statvfs(path.as_ptr(), &mut stats) } != 0 {
        return (0, 0);
    }
    let block_size = if stats.f_frsize == 0 { stats.f_bsize } else { stats.f_frsize } as u64;
    let total = block_size.saturating_mul(stats.f_blocks as u64);
    let available = block_size.saturating_mul(stats.f_bavail as u64);
    (total, total.saturating_sub(available))
}

fn parse_socket(value: &str, description: &str) -> Result<SocketAddr, Box<dyn std::error::Error>> {
    value.parse::<SocketAddr>()
        .map_err(|error| format!("invalid {description} '{value}': {error}").into())
}

async fn wait_for_agent_listener(address: SocketAddr) -> Result<(), Box<dyn std::error::Error>> {
    let local = if address.ip().is_unspecified() {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), address.port())
    } else {
        address
    };
    for _ in 0..100 {
        if TcpStream::connect(local).await.is_ok() {
            return Ok(());
        }
        sleep(Duration::from_millis(50)).await;
    }
    Err(format!("agent gRPC listener {local} did not become ready").into())
}

async fn connect_control_plane(address: &str) -> Result<ControlPlaneClient<tonic::transport::Channel>, Box<dyn std::error::Error>> {
    let endpoint = Endpoint::from_shared(address.to_owned())?
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(5));
    for _ in 0..30 {
        match endpoint.clone().connect().await {
            Ok(channel) => return Ok(ControlPlaneClient::new(channel)),
            Err(_) => sleep(Duration::from_secs(1)).await,
        }
    }
    Err(format!("control plane {address} was not reachable").into())
}

async fn register(
    client: &mut ControlPlaneClient<tonic::transport::Channel>,
    request: NodeRegistration,
) -> Result<(u64, u64), Box<dyn std::error::Error>> {
    let reply = client.register_node(Request::new(request)).await?.into_inner();
    if !reply.accepted {
        return Err(format!("node registration rejected: {}", reply.reason).into());
    }
    if reply.fencing_term == 0 || reply.fencing_index == 0 {
        return Err("control plane returned an invalid registration fencing token".into());
    }
    Ok((reply.fencing_term, reply.fencing_index))
}

async fn heartbeat_loop(
    control_plane: String,
    node_id: String,
    agent_address: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let (memory_total, _) = memory_stats();
    if memory_total == 0 {
        return Err("could not determine host memory capacity from /proc/meminfo".into());
    }
    let (disk_total, _) = disk_stats();
    let cores = std::thread::available_parallelism().map_or(1, |count| count.get() as u32);
    let registration = NodeRegistration {
        node_id: node_id.clone(),
        address: format!("http://{agent_address}"),
        architecture: std::env::consts::ARCH.to_owned(),
        cpu_count: cores,
        memory_bytes: memory_total,
        disk_bytes: disk_total,
    };
    let (mut client, (mut fencing_term, mut fencing_index)) = loop {
        match connect_control_plane(&control_plane).await {
            Ok(mut client) => match register(&mut client, registration.clone()).await {
                Ok(token) => break (client, token),
                Err(error) => eprintln!("initial registration failed: {error}; retrying"),
            },
            Err(error) => eprintln!("control plane unavailable: {error}; retrying"),
        }
        sleep(Duration::from_secs(2)).await;
    };
    println!(
        "agent {node_id} registered at {agent_address} with fencing epoch {fencing_term}:{fencing_index}"
    );

    let mut sequence = 0_u64;
    let mut previous_cpu = cpu_counters();
    loop {
        sleep(Duration::from_secs(5)).await;
        sequence = sequence.saturating_add(1);
        let current_cpu = cpu_counters();
        let cpu_used = cpu_used_millis(previous_cpu, current_cpu, cores);
        previous_cpu = current_cpu;
        let (_, memory_used) = memory_stats();
        let (_, disk_used) = disk_stats();
        let request = NodeHeartbeat {
            node_id: node_id.clone(),
            sequence,
            fencing_term,
            fencing_index,
            cpu_used_millis: cpu_used,
            memory_used_bytes: memory_used,
            disk_used_bytes: disk_used,
            healthy: true,
        };
        match client.heartbeat(Request::new(request)).await {
            Ok(response) => {
                let response = response.into_inner();
                if response.accepted {
                    fencing_term = response.fencing_term;
                    fencing_index = response.fencing_index;
                }
            }
            Err(error) => {
                eprintln!("heartbeat failed: {error}; attempting a fresh registration");
                match connect_control_plane(&control_plane).await {
                    Ok(mut new_client) => match register(&mut new_client, registration.clone()).await {
                        Ok(token) => {
                            client = new_client;
                            fencing_term = token.0;
                            fencing_index = token.1;
                        }
                        Err(register_error) => eprintln!("re-registration failed: {register_error}"),
                    },
                    Err(connect_error) => eprintln!("control plane reconnect failed: {connect_error}"),
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let node_id = std::env::var("ORBIT_NODE_ID")
        .map_err(|_| "ORBIT_NODE_ID must be configured for the agent")?;
    let control_plane = std::env::var("ORBIT_CONTROL_PLANE_ADDR")
        .unwrap_or_else(|_| "http://127.0.0.1:9090".to_owned());
    let bind_address = std::env::var("ORBIT_AGENT_BIND")
        .unwrap_or_else(|_| "0.0.0.0:9091".to_owned());
    let agent_address = std::env::var("ORBIT_AGENT_ADVERTISE_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:9091".to_owned());
    let bind_address = parse_socket(&bind_address, "agent bind address")?;
    let agent_address = parse_socket(&agent_address, "agent advertised address")?;
    let state_path = std::env::var_os("ORBIT_AGENT_STATE")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(format!(".orbit-agent-{node_id}.sqlite")));

    let server_path = state_path.clone();
    let server = tokio::spawn(async move {
        orbit_api::serve_agent_grpc(bind_address, &server_path).await
    });
    wait_for_agent_listener(bind_address).await?;
    heartbeat_loop(control_plane, node_id, agent_address.to_string()).await?;
    server.abort();
    Ok(())
}
