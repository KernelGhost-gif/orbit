#![deny(warnings)]
use clap::{Parser, Subcommand};
use orbit_consensus::Wal;
use orbit_core::{Identifier, ResourceVector};
use orbit_runtime::{run_container_with_network, run_init_with_network, RuntimeLimits, RuntimeNetworkConfig};
use std::ffi::OsString;
use std::io;
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Parser)]
#[command(name = "orbit", version, about = "Linux-native container and cluster runtime")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Pull an OCI image and execute a command inside an isolated Linux container.
    Run {
        /// OCI image reference. Unqualified names are resolved on Docker Hub.
        image: String,
        #[arg(long, default_value = "1")]
        cpu: String,
        #[arg(long, default_value = "256M")]
        memory: String,
        #[arg(long, default_value = "0")]
        memory_swap: String,
        #[arg(long, default_value_t = 128)]
        pids: u64,
        /// Attach the container to orbit's Linux bridge with this IPv4 address.
        #[arg(long)]
        network_ip: Option<Ipv4Addr>,
        #[arg(long, default_value = "orbit0")]
        network_bridge: String,
        #[arg(long, default_value = "10.88.0.1")]
        network_gateway: Ipv4Addr,
        #[arg(long, default_value_t = 24)]
        network_prefix: u8,
        /// Command and arguments to execute after the container rootfs is ready.
        #[arg(last = true, required = true, allow_hyphen_values = true)]
        command: Vec<OsString>,
    },
    /// Validate a workload identifier and its resource request.
    Validate {
        #[arg(long)]
        id: String,
        #[arg(long)]
        cpu_millis: u64,
        #[arg(long)]
        memory_bytes: u64,
        #[arg(long, default_value_t = 0)]
        disk_bytes: u64,
    },
    /// Open and validate the local ORBIT write-ahead log.
    WalCheck { #[arg(value_name = "PATH")] path: PathBuf },
    /// Report host-kernel prerequisites without modifying host state.
    Doctor,
    /// Initialize the local control-plane node registration.
    Cluster {
        #[command(subcommand)]
        command: ClusterCommand,
    },
    /// Register a node with an existing control plane.
    Node {
        #[command(subcommand)]
        command: NodeCommand,
    },
    /// Create a deployment through the real gRPC control-plane API.
    Deploy {
        app: String,
        #[arg(long)]
        image: String,
        #[arg(long, default_value_t = 1)]
        replicas: u32,
        #[arg(long, default_value = "1")]
        cpu: String,
        #[arg(long, default_value = "256M")]
        memory: String,
        #[arg(long, default_value_t = 0)]
        disk_bytes: u64,
        #[arg(long)]
        service: Option<String>,
        #[arg(long, default_value_t = 80)]
        container_port: u32,
        #[arg(long, default_value_t = 0)]
        host_port: u32,
        #[arg(long, default_value_t = 1)]
        max_surge: u32,
        #[arg(long, default_value_t = 0)]
        max_unavailable: u32,
        #[arg(long, value_delimiter = ',')]
        command: Vec<String>,
        #[arg(long, default_value = "http://127.0.0.1:9090")]
        server: String,
    },
    /// List deployment-backed services from the control plane.
    Service {
        #[command(subcommand)]
        command: ServiceCommand,
    },
    /// Tail container logs from a node agent.
    Logs {
        workload_id: String,
        #[arg(long, default_value_t = 0)]
        since_unix_ms: u64,
        #[arg(long, default_value = "http://127.0.0.1:9091")]
        server: String,
    },
    #[command(name = "__orbit-init", hide = true)]
    Init {
        #[arg(long)]
        rootfs: PathBuf,
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        cpu_millis: u64,
        #[arg(long)]
        memory_bytes: u64,
        #[arg(long)]
        memory_swap_max: u64,
        #[arg(long)]
        pids_max: u64,
        #[arg(long)]
        network_bridge: Option<String>,
        #[arg(long)]
        network_host_ifname: Option<String>,
        #[arg(long)]
        network_peer_ifname: Option<String>,
        #[arg(long)]
        network_address: Option<Ipv4Addr>,
        #[arg(long)]
        network_prefix: Option<u8>,
        #[arg(long)]
        network_gateway: Option<Ipv4Addr>,
        #[arg(last = true, required = true, allow_hyphen_values = true)]
        command: Vec<OsString>,
    },
}


#[derive(Debug, Subcommand)]
enum ClusterCommand {
    Init {
        #[arg(long)]
        node_id: String,
        #[arg(long)]
        address: String,
        #[arg(long, default_value = "http://127.0.0.1:9090")]
        server: String,
    },
    Status {
        #[arg(long, default_value = "http://127.0.0.1:9090")]
        server: String,
    },
}

#[derive(Debug, Subcommand)]
enum NodeCommand {
    Join {
        #[arg(long)]
        node_id: String,
        #[arg(long)]
        address: String,
        #[arg(long, default_value = "http://127.0.0.1:9090")]
        server: String,
    },
}

#[derive(Debug, Subcommand)]
enum ServiceCommand {
    List {
        #[arg(long, default_value = "http://127.0.0.1:9090")]
        server: String,
    },
}

fn parse_bytes(input: &str) -> Result<u64, String> {
    let normalized = input.trim();
    let (number, multiplier) = if let Some(value) = normalized.strip_suffix("GiB") {
        (value, 1024_u64.pow(3))
    } else if let Some(value) = normalized.strip_suffix("MiB") {
        (value, 1024_u64.pow(2))
    } else if let Some(value) = normalized.strip_suffix("KiB") {
        (value, 1024)
    } else if let Some(value) = normalized.strip_suffix("GB") {
        (value, 1000_u64.pow(3))
    } else if let Some(value) = normalized.strip_suffix("MB") {
        (value, 1000_u64.pow(2))
    } else if let Some(value) = normalized.strip_suffix("KB") {
        (value, 1000)
    } else if let Some(value) = normalized.strip_suffix('G') {
        (value, 1024_u64.pow(3))
    } else if let Some(value) = normalized.strip_suffix('M') {
        (value, 1024_u64.pow(2))
    } else if let Some(value) = normalized.strip_suffix('K') {
        (value, 1024)
    } else {
        (normalized, 1)
    };
    let (whole_text, fractional_text) = number.split_once('.').unwrap_or((number, ""));
    if whole_text.is_empty()
        || !whole_text.bytes().all(|byte| byte.is_ascii_digit())
        || !fractional_text.bytes().all(|byte| byte.is_ascii_digit())
        || fractional_text.len() > 9
        || (number.contains('.') && fractional_text.is_empty())
    {
        return Err(format!("invalid byte quantity: {input}"));
    }
    let whole: u64 = whole_text.parse().map_err(|_| format!("invalid byte quantity: {input}"))?;
    let base = whole
        .checked_mul(multiplier)
        .ok_or_else(|| format!("byte quantity overflows u64: {input}"))?;
    if fractional_text.is_empty() {
        return Ok(base);
    }
    let fractional: u64 = fractional_text.parse().map_err(|_| format!("invalid byte quantity: {input}"))?;
    let scale = 10_u64
        .checked_pow(fractional_text.len() as u32)
        .ok_or_else(|| format!("invalid fractional precision: {input}"))?;
    let extra = fractional
        .checked_mul(multiplier)
        .ok_or_else(|| format!("byte quantity overflows u64: {input}"))?
        / scale;
    base.checked_add(extra)
        .ok_or_else(|| format!("byte quantity overflows u64: {input}"))
}

fn parse_cpu_millis(input: &str) -> Result<u64, String> {
    let (whole, fractional) = input.split_once('.').unwrap_or((input, ""));
    if fractional.len() > 3 || !fractional.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(format!("CPU value must have at most three fractional digits: {input}"));
    }
    let whole: u64 = whole.parse().map_err(|_| format!("invalid CPU value: {input}"))?;
    let fraction_text = format!("{fractional:0<3}");
    let fraction: u64 = if fraction_text.is_empty() {
        0
    } else {
        fraction_text.parse().map_err(|_| format!("invalid CPU value: {input}"))?
    };
    whole.checked_mul(1000)
        .and_then(|value| value.checked_add(fraction))
        .filter(|value| *value > 0)
        .ok_or_else(|| format!("CPU request must be positive and fit in u64: {input}"))
}

fn orbit_home() -> Result<PathBuf, io::Error> {
    if let Some(path) = std::env::var_os("ORBIT_HOME") {
        return Ok(PathBuf::from(path));
    }
    let home = std::env::var_os("HOME")
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "HOME is unset; set ORBIT_HOME"))?;
    Ok(PathBuf::from(home).join(".local/share/orbit"))
}


fn host_memory_bytes() -> u64 {
    let Ok(contents) = std::fs::read_to_string("/proc/meminfo") else { return 0; };
    for line in contents.lines() {
        if let Some(value) = line.strip_prefix("MemTotal:") {
            let kilobytes = value.split_whitespace().next()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            return kilobytes.saturating_mul(1024);
        }
    }
    0
}

async fn register_node(
    server: &str,
    node_id: String,
    address: String,
) -> Result<(), Box<dyn std::error::Error>> {
    use orbit_api::proto::control_plane_client::ControlPlaneClient;
    use orbit_api::proto::NodeRegistration;

    let mut client = ControlPlaneClient::connect(server.to_owned()).await?;
    let cpu_count = std::thread::available_parallelism().map_or(1, |count| count.get() as u32);
    let response = client.register_node(NodeRegistration {
        node_id: node_id.clone(),
        address,
        architecture: std::env::consts::ARCH.to_owned(),
        cpu_count,
        memory_bytes: host_memory_bytes(),
        disk_bytes: 0,
    }).await?.into_inner();
    if !response.accepted {
        return Err(format!("node registration rejected: {}", response.reason).into());
    }
    println!("node registered: {node_id} (fencing term {})", response.fencing_term);
    Ok(())
}

async fn cluster_status(server: &str) -> Result<(), Box<dyn std::error::Error>> {
    use orbit_api::proto::consensus_client::ConsensusClient;
    use orbit_api::proto::deployment_service_client::DeploymentServiceClient;
    use orbit_api::proto::{ListDeploymentsRequest, ReadIndexRequest};

    let mut consensus = ConsensusClient::connect(server.to_owned()).await?;
    let read = consensus.read_index(ReadIndexRequest { minimum_index: 0, context: 0 })
        .await?.into_inner();
    if !read.linearizable {
        return Err("control-plane did not provide a linearizable cluster status read".into());
    }
    let mut deployments = DeploymentServiceClient::connect(server.to_owned()).await?;
    let list = deployments.list_deployments(ListDeploymentsRequest { minimum_revision: read.read_index })
        .await?.into_inner();
    println!("Raft term: {}", read.term);
    println!("Committed revision: {}", read.read_index);
    println!("Deployments: {}", list.workloads.len());
    for workload in list.workloads {
        println!(
            "{}  {}  replicas={}  cpu={}m  memory={}B  fence={}:{}",
            workload.id,
            workload.image,
            workload.replicas,
            workload.cpu_millis,
            workload.memory_bytes,
            workload.fencing_term,
            workload.fencing_index
        );
    }
    Ok(())
}

struct DeployRequest {
    server: String,
    app: String,
    image: String,
    replicas: u32,
    cpu: String,
    memory: String,
    disk_bytes: u64,
    service: Option<String>,
    container_port: u32,
    host_port: u32,
    max_surge: u32,
    max_unavailable: u32,
    command: Vec<String>,
}

async fn deploy(request: DeployRequest) -> Result<(), Box<dyn std::error::Error>> {
    use orbit_api::proto::deployment_service_client::DeploymentServiceClient;
    use orbit_api::proto::{CreateDeploymentRequest, WorkloadSpec};

    let cpu_millis = parse_cpu_millis(&request.cpu)?;
    let memory_bytes = parse_bytes(&request.memory)?;
    let mut client = DeploymentServiceClient::connect(request.server).await?;
    let response = client.create_deployment(CreateDeploymentRequest {
        workload: Some(WorkloadSpec {
            id: request.app,
            image: request.image,
            replicas: request.replicas,
            cpu_millis,
            memory_bytes,
            disk_bytes: request.disk_bytes,
            fencing_term: 0,
            fencing_index: 0,
            command: request.command,
            service_name: request.service.unwrap_or_default(),
            container_port: request.container_port,
            host_port: request.host_port,
            max_surge: Some(request.max_surge),
            max_unavailable: Some(request.max_unavailable),
        }),
    }).await?.into_inner();
    if !response.found {
        return Err(format!("deployment was not created: {}", response.reason).into());
    }
    let workload = response.workload.ok_or("server returned no deployment after creation")?;
    println!(
        "deployment {} committed at revision {} (fence {}:{})",
        workload.id, response.revision, workload.fencing_term, workload.fencing_index
    );
    Ok(())
}

async fn list_services(server: &str) -> Result<(), Box<dyn std::error::Error>> {
    use orbit_api::proto::control_plane_client::ControlPlaneClient;
    use orbit_api::proto::deployment_service_client::DeploymentServiceClient;
    use orbit_api::proto::{ListDeploymentsRequest, ListReplicasRequest};

    let mut client = DeploymentServiceClient::connect(server.to_owned()).await?;
    let response = client.list_deployments(ListDeploymentsRequest { minimum_revision: 0 }).await?.into_inner();
    println!("services at revision {}:", response.revision);
    let mut control = ControlPlaneClient::connect(server.to_owned()).await?;
    for workload in response.workloads {
        println!("{}\t{}\tdesired={}", workload.id, workload.image, workload.replicas);
        let replicas = control.list_replicas(ListReplicasRequest {
            deployment_id: workload.id.clone(),
        }).await?.into_inner();
        for replica in replicas.replicas {
            println!(
                "  replica={}\t{}\t{}\t{}",
                replica.replica_index, replica.phase, replica.node_id, replica.address
            );
        }
    }
    Ok(())
}

async fn tail_logs(
    server: &str,
    workload_id: String,
    since_unix_ms: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    use orbit_api::proto::agent_client::AgentClient;
    use orbit_api::proto::LogRequest;
    use std::io::Write;

    let mut client = AgentClient::connect(server.to_owned()).await?;
    let mut stream = client.stream_logs(LogRequest { workload_id, since_unix_ms }).await?.into_inner();
    while let Some(entry) = stream.message().await? {
        let line = String::from_utf8_lossy(&entry.command);
        println!("[{}] {}", entry.timestamp_unix_ms, line);
        std::io::stdout().flush()?;
    }
    Ok(())
}

fn helper_main(
    rootfs: PathBuf,
    state_dir: PathBuf,
    limits: RuntimeLimits,
    network: Option<RuntimeNetworkConfig>,
    command: Vec<OsString>,
) -> ! {
    match run_init_with_network(&rootfs, &state_dir, limits, network, &command) {
        Ok(code) => std::process::exit(code),
        Err(error) => {
            eprintln!("orbit-init: {error}");
            std::process::exit(125);
        }
    }
}

fn status_code(status: ExitStatus) -> i32 {
    use std::os::unix::process::ExitStatusExt;
    status.code().unwrap_or_else(|| 128 + status.signal().unwrap_or(0))
}

fn run_async<T>(
    future: impl std::future::Future<Output = Result<T, Box<dyn std::error::Error>>>,
) -> Result<T, Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(future)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    match Cli::parse().command {
        Command::Run {
            image, cpu, memory, memory_swap, pids, network_ip, network_bridge,
            network_gateway, network_prefix, command,
        } => {
            let limits = RuntimeLimits {
                cpu_millis: parse_cpu_millis(&cpu)?,
                memory_bytes: parse_bytes(&memory)?,
                memory_swap_max: parse_bytes(&memory_swap)?,
                pids_max: pids,
            };
            limits.validate()?;
            let home = orbit_home()?;
            let rootfs = orbit_image::pull_image(&image, &home)?;
            let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let state_dir = home.join("containers").join(format!("run-{}-{nonce:x}", std::process::id()));
            std::fs::create_dir_all(&state_dir)?;
            let network = network_ip.map(|address| RuntimeNetworkConfig {
                bridge: network_bridge,
                host_ifname: format!("oh{:x}", nonce % 0xffff_ffff),
                peer_ifname: "eth0".to_owned(),
                address,
                prefix: network_prefix,
                gateway: network_gateway,
            });
            let status = run_container_with_network(&rootfs, &state_dir, limits, network, &command)?;
            let code = status_code(status);
            let _ = std::fs::remove_dir_all(&state_dir);
            if code != 0 {
                std::process::exit(code);
            }
        }
        Command::Init {
            rootfs, state_dir, cpu_millis, memory_bytes, memory_swap_max, pids_max,
            network_bridge, network_host_ifname, network_peer_ifname, network_address,
            network_prefix, network_gateway, command,
        } => {
            let network_fields = (
                network_bridge,
                network_host_ifname,
                network_peer_ifname,
                network_address,
                network_prefix,
                network_gateway,
            );
            let network = match network_fields {
                (None, None, None, None, None, None) => None,
                (Some(bridge), Some(host_ifname), Some(peer_ifname), Some(address), Some(prefix), Some(gateway)) => {
                    Some(RuntimeNetworkConfig { bridge, host_ifname, peer_ifname, address, prefix, gateway })
                }
                _ => return Err("incomplete hidden network configuration".into()),
            };
            helper_main(
                rootfs,
                state_dir,
                RuntimeLimits { cpu_millis, memory_bytes, memory_swap_max, pids_max },
                network,
                command,
            );
        }
        Command::Validate { id, cpu_millis, memory_bytes, disk_bytes } => {
            let id = Identifier::new(id)?;
            let resources = ResourceVector { cpu_millis, memory_bytes, disk_bytes }.validate()?;
            println!("valid workload: {} ({}m CPU, {} bytes RAM)", id.as_str(), resources.cpu_millis, resources.memory_bytes);
        }
        Command::WalCheck { path } => {
            let wal = Wal::open(&path)?;
            println!("WAL valid: {} records", wal.records().len());
        }
        Command::Doctor => {
            println!("ORBIT host requirements:");
            println!("- Linux kernel with cgroup v2 and delegated cpu, memory, and pids controllers");
            println!("- user namespaces, PID, mount, network, UTS, and IPC namespaces");
            println!("- OverlayFS, procfs, seccomp-BPF, and close_range support");
            println!("- set ORBIT_CGROUP_ROOT to a delegated cgroup v2 subtree when /sys/fs/cgroup is not delegated");
            println!("- privileged kernel isolation tests are separate from this diagnostic");
        }
        Command::Cluster { command: ClusterCommand::Init { node_id, address, server } } => {
            run_async(register_node(&server, node_id, address))?;
        }
        Command::Cluster { command: ClusterCommand::Status { server } } => {
            run_async(cluster_status(&server))?;
        }
        Command::Node { command: NodeCommand::Join { node_id, address, server } } => {
            run_async(register_node(&server, node_id, address))?;
        }
        Command::Deploy { app, image, replicas, cpu, memory, disk_bytes, service, container_port, host_port, max_surge, max_unavailable, command, server } => {
            run_async(deploy(DeployRequest {
                server, app, image, replicas, cpu, memory, disk_bytes, service,
                container_port, host_port, max_surge, max_unavailable, command,
            }))?;
        }
        Command::Service { command: ServiceCommand::List { server } } => {
            run_async(list_services(&server))?;
        }
        Command::Logs { workload_id, since_unix_ms, server } => {
            run_async(tail_logs(&server, workload_id, since_unix_ms))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_binary_and_decimal_memory_units() {
        assert_eq!(parse_bytes("256M").expect("binary MB"), 256 * 1024 * 1024);
        assert_eq!(parse_bytes("1.5GB").expect("decimal GB"), 1_500_000_000);
        assert_eq!(parse_bytes("1.25MiB").expect("fractional binary unit"), 1_310_720);
        assert!(parse_bytes("1.GB").is_err());
        assert!(parse_bytes("1.1234567890GB").is_err());
    }

    #[test]
    fn parses_cpu_to_millicores() {
        assert_eq!(parse_cpu_millis("1").expect("one core"), 1000);
        assert_eq!(parse_cpu_millis("0.25").expect("quarter core"), 250);
    }
}
