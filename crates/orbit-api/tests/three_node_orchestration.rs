#![deny(warnings)]

use orbit_api::proto::consensus_client::ConsensusClient;
use orbit_api::proto::control_plane_client::ControlPlaneClient;
use orbit_api::proto::deployment_service_client::DeploymentServiceClient;
use orbit_api::proto::telemetry_client::TelemetryClient;
use orbit_api::proto::{
    CreateDeploymentRequest, ListReplicasRequest, NodeTelemetry, ReadIndexRequest,
    ReplicaStatus, TelemetryRequest, UpdateDeploymentRequest, WorkloadSpec,
};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};
use tokio::process::{Child, Command};
use tokio::time::sleep;
use tonic::transport::{Channel, Endpoint};
use tonic::Request;

struct NodeProcess {
    id: String,
    api: Child,
    agent: Child,
    api_log: PathBuf,
    agent_log: PathBuf,
}

fn free_address() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve ephemeral TCP port");
    listener.local_addr().expect("read ephemeral address")
}

fn temporary_root() -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("wall clock")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "orbit-orchestration-{}-{nonce:x}",
        std::process::id()
    ))
}

fn peer_list(self_id: &str, addresses: &BTreeMap<String, SocketAddr>) -> String {
    addresses.iter()
        .filter(|(id, _)| id.as_str() != self_id)
        .map(|(id, address)| format!("{id}=http://{address}"))
        .collect::<Vec<_>>()
        .join(",")
}

fn all_control_planes(addresses: &BTreeMap<String, SocketAddr>) -> String {
    addresses.values()
        .map(|address| format!("http://{address}"))
        .collect::<Vec<_>>()
        .join(",")
}

async fn connect(address: SocketAddr) -> Result<Channel, tonic::transport::Error> {
    Endpoint::from_shared(format!("http://{address}"))
        .expect("valid endpoint")
        .connect_timeout(Duration::from_millis(300))
        .timeout(Duration::from_secs(3))
        .connect()
        .await
}

fn unix_context() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH)
        .map_or(1, |duration| duration.as_nanos() as u64)
        .max(1)
}

async fn wait_for_leader(
    addresses: &BTreeMap<String, SocketAddr>,
    timeout: Duration,
) -> Option<String> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        for (id, address) in addresses {
            let Ok(channel) = connect(*address).await else { continue; };
            let mut client = ConsensusClient::new(channel);
            let result = client.read_index(Request::new(ReadIndexRequest {
                minimum_index: 1,
                context: unix_context(),
            })).await;
            if result.is_ok_and(|response| response.into_inner().linearizable) {
                return Some(id.clone());
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    None
}

async fn wait_for_three_nodes(address: SocketAddr, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(channel) = connect(address).await {
            let mut client = TelemetryClient::new(channel);
            if let Ok(response) = client.stream_telemetry(Request::new(TelemetryRequest {
                node_id: String::new(),
                interval_ms: 200,
            })).await {
                let mut stream = response.into_inner();
                let mut seen = BTreeSet::<String>::new();
                while Instant::now() < deadline && seen.len() < 3 {
                    match tokio::time::timeout(Duration::from_millis(500), stream.message()).await {
                        Ok(Ok(Some(NodeTelemetry { node_id, healthy, .. }))) if healthy => {
                            seen.insert(node_id);
                        }
                        Ok(Ok(Some(_))) => {}
                        Ok(Ok(None)) | Ok(Err(_)) | Err(_) => break,
                    }
                }
                if seen.len() == 3 { return true; }
            }
        }
        sleep(Duration::from_millis(200)).await;
    }
    false
}

async fn list_replicas(address: SocketAddr) -> Result<Vec<ReplicaStatus>, tonic::Status> {
    let channel = connect(address).await.map_err(|error| {
        tonic::Status::unavailable(format!("connect to control plane: {error}"))
    })?;
    let mut client = ControlPlaneClient::new(channel);
    Ok(client.list_replicas(Request::new(ListReplicasRequest {
        deployment_id: "web".to_owned(),
    })).await?.into_inner().replicas)
}

fn healthy_distribution(replicas: &[ReplicaStatus], expected_nodes: usize) -> bool {
    let running = replicas.iter()
        .filter(|replica| replica.phase == "running" && replica.fencing_term > 0 && replica.fencing_index > 0)
        .collect::<Vec<_>>();
    let nodes = running.iter().map(|replica| replica.node_id.as_str()).collect::<BTreeSet<_>>();
    running.len() == 6 && nodes.len() == expected_nodes
}

async fn http_ok(address: SocketAddr) -> bool {
    let Ok(Ok(mut stream)) = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(address)).await else {
        return false;
    };
    if stream.write_all(b"GET / HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.is_err() {
        return false;
    }
    let mut response = [0_u8; 128];
    let Ok(Ok(length)) = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut response)).await else {
        return false;
    };
    response[..length].starts_with(b"HTTP/1.1 2")
        || response[..length].starts_with(b"HTTP/1.0 2")
        || response[..length].starts_with(b"HTTP/1.1 3")
        || response[..length].starts_with(b"HTTP/1.0 3")
}

async fn query_service_dns(name: &str) -> Option<std::net::Ipv4Addr> {
    let socket = UdpSocket::bind("127.0.0.1:0").await.ok()?;
    let mut query = vec![0x4f, 0x52, 0x01, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0];
    for label in name.split('.') {
        let length = u8::try_from(label.len()).ok()?;
        query.push(length);
        query.extend_from_slice(label.as_bytes());
    }
    query.push(0);
    query.extend_from_slice(&1_u16.to_be_bytes());
    query.extend_from_slice(&1_u16.to_be_bytes());
    socket.send_to(&query, "10.88.0.1:53").await.ok()?;
    let mut response = [0_u8; 512];
    let (length, _) = tokio::time::timeout(Duration::from_secs(2), socket.recv_from(&mut response)).await.ok()?.ok()?;
    if length < 4 || u16::from_be_bytes([response[6], response[7]]) == 0 {
        return None;
    }
    Some(std::net::Ipv4Addr::new(
        response[length - 4],
        response[length - 3],
        response[length - 2],
        response[length - 1],
    ))
}

async fn wait_for_healthy_distribution(
    addresses: &BTreeMap<String, SocketAddr>,
    expected_nodes: usize,
    timeout: Duration,
) -> Option<(String, Vec<ReplicaStatus>)> {
    let deadline = Instant::now() + timeout;
    let mut last_snapshot = String::from("no leader or no replica response");
    let mut last_report = Instant::now();
    while Instant::now() < deadline {
        if let Some(leader) = wait_for_leader(addresses, Duration::from_secs(2)).await {
            match list_replicas(addresses[&leader]).await {
                Ok(replicas) => {
                    let running = replicas.iter().filter(|replica| replica.phase == "running").count();
                    let nodes = replicas.iter()
                        .filter(|replica| replica.phase == "running")
                        .map(|replica| replica.node_id.clone())
                        .collect::<BTreeSet<_>>();
                    last_snapshot = format!(
                        "leader={leader}; replicas=[{}]",
                        replicas.iter().map(|replica| format!(
                            "r{}:{}:{}@{}:{} fence={}:{} detail={}",
                            replica.replica_index,
                            replica.workload_id,
                            replica.phase,
                            replica.node_id,
                            replica.address,
                            replica.fencing_term,
                            replica.fencing_index,
                            replica.detail
                        )).collect::<Vec<_>>().join(", ")
                    );
                    if healthy_distribution(&replicas, expected_nodes) {
                        return Some((leader, replicas));
                    }
                    if last_report.elapsed() >= Duration::from_secs(10) {
                        eprintln!("orchestration waiting: running={running}/6 nodes={}/{} {last_snapshot}", nodes.len(), expected_nodes);
                        last_report = Instant::now();
                    }
                }
                Err(error) => {
                    last_snapshot = format!("leader={leader} ListReplicas error: {error}");
                }
            }
        }
        sleep(Duration::from_millis(250)).await;
    }
    eprintln!("orchestration deadline expired: {last_snapshot}");
    None
}

async fn create_deployment(address: SocketAddr, host_port: u16) -> Result<u64, tonic::Status> {
    let channel = connect(address).await.map_err(|error| {
        tonic::Status::unavailable(format!("connect to deployment service: {error}"))
    })?;
    let mut client = DeploymentServiceClient::new(channel);
    let response = client.create_deployment(Request::new(CreateDeploymentRequest {
        workload: Some(WorkloadSpec {
            id: "web".to_owned(),
            image: "nginx:alpine".to_owned(),
            replicas: 6,
            // Reserve scheduler capacity for max-surge=1 even on 1-vCPU CI nodes.
            cpu_millis: 250,
            memory_bytes: 256 * 1024 * 1024,
            disk_bytes: 1,
            fencing_term: 0,
            fencing_index: 0,
            command: vec!["nginx".to_owned(), "-g".to_owned(), "daemon off;".to_owned()],
            service_name: "web".to_owned(),
            container_port: 80,
            host_port: u32::from(host_port),
            max_surge: Some(1),
            max_unavailable: Some(0),
        }),
    })).await?.into_inner();
    if !response.found {
        return Err(tonic::Status::internal(format!("deployment not committed: {}", response.reason)));
    }
    Ok(response.revision)
}

async fn update_deployment(address: SocketAddr, host_port: u16) -> Result<u64, tonic::Status> {
    let channel = connect(address).await.map_err(|error| {
        tonic::Status::unavailable(format!("connect to deployment service: {error}"))
    })?;
    let mut client = DeploymentServiceClient::new(channel);
    let response = client.update_deployment(Request::new(UpdateDeploymentRequest {
        workload: Some(WorkloadSpec {
            id: "web".to_owned(),
            image: "nginx:alpine".to_owned(),
            replicas: 6,
            // Reserve scheduler capacity for max-surge=1 even on 1-vCPU CI nodes.
            cpu_millis: 250,
            memory_bytes: 256 * 1024 * 1024,
            disk_bytes: 1,
            fencing_term: 0,
            fencing_index: 0,
            // Select the image's standard config explicitly to create a distinct
            // workload generation without injecting a duplicate main-context
            // worker_processes directive into nginx.conf.
            command: vec![
                "nginx".to_owned(),
                "-g".to_owned(),
                "daemon off;".to_owned(),
                "-c".to_owned(),
                "/etc/nginx/nginx.conf".to_owned(),
            ],
            service_name: "web".to_owned(),
            container_port: 80,
            host_port: u32::from(host_port),
            max_surge: Some(1),
            max_unavailable: Some(0),
        }),
    })).await?.into_inner();
    if !response.found {
        return Err(tonic::Status::internal(format!("deployment update failed: {}", response.reason)));
    }
    Ok(response.revision)
}

async fn wait_for_rolling_update(
    addresses: &BTreeMap<String, SocketAddr>,
    previous: &BTreeSet<String>,
    timeout: Duration,
) -> Option<Vec<ReplicaStatus>> {
    let deadline = Instant::now() + timeout;
    let mut maximum_running = 0_usize;
    let mut minimum_running = usize::MAX;
    let mut last_observation = String::from("no current leader or ListReplicas response");
    let mut last_report = Instant::now();
    while Instant::now() < deadline {
        // ListReplicas performs a linearizable ReadIndex and correctly rejects a
        // follower. Resolve the leader on every poll so a legitimate Raft
        // leadership change during rollout does not terminate verification early.
        let replicas = match wait_for_leader(addresses, Duration::from_secs(2)).await {
            Some(leader) => match list_replicas(addresses[&leader]).await {
                Ok(replicas) => {
                    last_observation = format!("leader={leader}");
                    Some(replicas)
                }
                Err(error) => {
                    last_observation = format!("leader={leader} ListReplicas error: {error}");
                    None
                }
            },
            None => {
                last_observation = "no current Raft leader".to_owned();
                None
            }
        };
        if let Some(replicas) = replicas {
            let running = replicas.iter().filter(|replica| replica.phase == "running").collect::<Vec<_>>();
            maximum_running = maximum_running.max(running.len());
            minimum_running = minimum_running.min(running.len());
            if running.iter().any(|replica| previous.contains(&replica.workload_id)) {
                assert!(running.len() >= 6, "max_unavailable=0 must keep all six replicas healthy");
            }
            assert!(running.len() <= 7, "max_surge=1 must never exceed seven active healthy generations");
            let replacement_ids = running.iter()
                .filter(|replica| !previous.contains(&replica.workload_id))
                .map(|replica| replica.replica_index)
                .collect::<BTreeSet<_>>();
            if running.len() == 6 && replacement_ids.len() == 6 {
                assert!(maximum_running <= 7);
                assert!(minimum_running >= 6);
                return Some(replicas);
            }
            last_observation = format!(
                "{last_observation}; running={}/6 replacement_indexes={:?}",
                running.len(),
                replacement_ids
            );
        }
        if last_report.elapsed() >= Duration::from_secs(10) {
            eprintln!("rolling update waiting: {last_observation}");
            last_report = Instant::now();
        }
        sleep(Duration::from_millis(250)).await;
    }
    eprintln!("rolling update deadline expired: {last_observation}");
    None
}

async fn kill_node(node: &mut NodeProcess) {
    if let Some(raw_pid) = node.agent.id()
        && let Ok(pid) = libc::pid_t::try_from(raw_pid)
    {
        // SAFETY: PID is obtained from the direct child process handle.
        unsafe { libc::kill(pid, libc::SIGKILL); }
    }
    let _ = node.agent.wait().await;
    if let Some(raw_pid) = node.api.id()
        && let Ok(pid) = libc::pid_t::try_from(raw_pid)
    {
        // SAFETY: PID is obtained from the direct child process handle.
        unsafe { libc::kill(pid, libc::SIGKILL); }
    }
    let _ = node.api.wait().await;
}

async fn stop_node(node: &mut NodeProcess) {
    let _ = node.agent.kill().await;
    let _ = node.agent.wait().await;
    let _ = node.api.kill().await;
    let _ = node.api.wait().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn three_node_cluster_runs_six_http_replicas_and_recovers_after_node_sigkill() {
    if std::env::var("ORBIT_PRIVILEGED_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping real container orchestration test; requires ORBIT_PRIVILEGED_TESTS=1");
        return;
    }

    let cli_binary = std::env::var("ORBIT_CLI_BIN")
        .expect("ORBIT_CLI_BIN must point to the built orbit executable");
    assert!(std::path::Path::new(&cli_binary).is_file(), "orbit executable must exist");
    let root = temporary_root();
    std::fs::create_dir_all(&root).expect("create cluster work root");
    let ids = ["node-a", "node-b", "node-c"];
    let mut api_addresses = BTreeMap::new();
    let mut agent_addresses = BTreeMap::new();
    for id in ids {
        api_addresses.insert(id.to_owned(), free_address());
        agent_addresses.insert(id.to_owned(), free_address());
    }

    let api_binary = env!("CARGO_BIN_EXE_orbit-api");
    let agent_binary = env!("CARGO_BIN_EXE_orbit-agent");
    let cp_list = all_control_planes(&api_addresses);
    let mut nodes = Vec::new();

    for id in ids {
        let node_dir = root.join(id);
        std::fs::create_dir_all(&node_dir).expect("create node directory");
        let api_log = node_dir.join("api.log");
        let agent_log = node_dir.join("agent.log");
        let api = Command::new(api_binary)
            .env("ORBIT_NODE_ID", id)
            .env("ORBIT_RAFT_DIR", node_dir.join("raft"))
            .env("ORBIT_AGENT_STATE", node_dir.join("agent.sqlite"))
            .env("ORBIT_API_ADDR", "127.0.0.1:0")
            .env("ORBIT_GRPC_ADDR", api_addresses[id].to_string())
            .env("ORBIT_RAFT_PEERS", peer_list(id, &api_addresses))
            .env("ORBIT_HOME", std::env::var("ORBIT_HOME").unwrap_or_else(|_| root.join("orbit-home").display().to_string()))
            .stdin(Stdio::null())
            .stdout(Stdio::from(std::fs::File::create(&api_log).expect("create API log")))
            .stderr(Stdio::from(std::fs::File::options().append(true).open(&api_log).expect("append API log")))
            .kill_on_drop(true)
            .spawn()
            .expect("spawn control-plane process");

        let agent = Command::new(agent_binary)
            .env("ORBIT_NODE_ID", id)
            .env("ORBIT_AGENT_ADDR", agent_addresses[id].to_string())
            .env("ORBIT_AGENT_ADVERTISE_ADDR", format!("http://{}", agent_addresses[id]))
            .env("ORBIT_AGENT_STATE", node_dir.join("agent.sqlite"))
            .env("ORBIT_CONTROL_PLANE_ADDRS", &cp_list)
            .env("ORBIT_CLI_BIN", &cli_binary)
            .env("ORBIT_HOME", std::env::var("ORBIT_HOME").unwrap_or_else(|_| root.join("orbit-home").display().to_string()))
            .stdin(Stdio::null())
            .stdout(Stdio::from(std::fs::File::create(&agent_log).expect("create Agent log")))
            .stderr(Stdio::from(std::fs::File::options().append(true).open(&agent_log).expect("append Agent log")))
            .kill_on_drop(true)
            .spawn()
            .expect("spawn node Agent process");

        nodes.push(NodeProcess {
            id: id.to_owned(),
            api,
            agent,
            api_log,
            agent_log,
        });
    }

    let deadline = Duration::from_secs(45);
    let initial_leader = wait_for_leader(&api_addresses, deadline)
        .await
        .expect("three-node Raft cluster must elect a leader");
    assert!(
        wait_for_three_nodes(api_addresses[&initial_leader], Duration::from_secs(45)).await,
        "all three real Agents must register and publish telemetry"
    );

    let host_port = free_address().port();
    create_deployment(api_addresses[&initial_leader], host_port)
        .await
        .expect("six-replica deployment must commit through Raft");

    let initial = wait_for_healthy_distribution(
        &api_addresses,
        3,
        Duration::from_secs(180),
    ).await;
    let Some((healthy_leader, initial_replicas)) = initial else {
        eprintln!("ORBIT orchestration startup failed; captured process diagnostics follow");
        for node in &mut nodes {
            let api_log = std::fs::read_to_string(&node.api_log).unwrap_or_else(|error| format!("<unavailable: {error}>"));
            let agent_log = std::fs::read_to_string(&node.agent_log).unwrap_or_else(|error| format!("<unavailable: {error}>"));
            eprintln!("--- {} API log ---\n{api_log}", node.id);
            eprintln!("--- {} Agent log ---\n{agent_log}", node.id);
            eprintln!(
                "--- {} process state: api={:?}, agent={:?} ---",
                node.id,
                node.api.try_wait().ok().flatten(),
                node.agent.try_wait().ok().flatten()
            );
        }
        panic!("all six HTTP-ready replicas must be spread across three nodes");
    };
    assert_eq!(initial_replicas.len(), 6);
    assert_eq!(
        initial_replicas.iter().filter(|replica| replica.phase == "running").count(),
        6
    );
    assert!(http_ok(SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, host_port))).await, "host-forwarded service must return HTTP");
    let dns_address = query_service_dns("web.orbit.internal").await
        .expect("service DNS must return an A record");
    assert!(
        initial_replicas.iter().any(|replica| replica.phase == "running" && replica.address == dns_address.to_string()),
        "service DNS must resolve to a healthy replica IP"
    );

    let previous_ids = initial_replicas.iter()
        .filter(|replica| replica.phase == "running")
        .map(|replica| replica.workload_id.clone())
        .collect::<BTreeSet<_>>();
    assert_eq!(previous_ids.len(), 6, "initial deployment must have six distinct replica generations");
    update_deployment(api_addresses[&healthy_leader], host_port)
        .await
        .expect("rolling deployment update must commit");
    let rolled_out = wait_for_rolling_update(
        &api_addresses,
        &previous_ids,
        Duration::from_secs(180),
    ).await;
    let Some(rolled_out) = rolled_out else {
        eprintln!("ORBIT rolling update failed; captured process diagnostics follow");
        for node in &mut nodes {
            let api_log = std::fs::read_to_string(&node.api_log)
                .unwrap_or_else(|error| format!("<unavailable: {error}>"));
            let agent_log = std::fs::read_to_string(&node.agent_log)
                .unwrap_or_else(|error| format!("<unavailable: {error}>"));
            eprintln!("--- {} API log ---\n{api_log}", node.id);
            eprintln!("--- {} Agent log ---\n{agent_log}", node.id);
            eprintln!(
                "--- {} process state: api={:?}, agent={:?} ---",
                node.id,
                node.api.try_wait().ok().flatten(),
                node.agent.try_wait().ok().flatten()
            );
        }
        panic!("max-surge=1, max-unavailable=0 rollout must replace all six replicas");
    };
    assert_eq!(
        rolled_out.iter().filter(|replica| replica.phase == "running").count(),
        6
    );
    assert!(
        rolled_out.iter().filter(|replica| replica.phase == "running")
            .all(|replica| !previous_ids.contains(&replica.workload_id)),
        "all healthy replicas must use the replacement workload generation"
    );
    assert!(http_ok(SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, host_port))).await, "host forwarding must survive rolling replacement");

    let failed_node = healthy_leader.clone();
    let failed = nodes.iter_mut().find(|node| node.id == failed_node)
        .expect("elected leader has a node/Agent process pair");
    kill_node(failed).await;

    let mut survivors = api_addresses.clone();
    survivors.remove(&failed_node);
    let replacement_leader = wait_for_leader(&survivors, Duration::from_secs(45))
        .await
        .expect("the two surviving control-plane processes must elect a new leader");

    let (recovered_leader, recovered) = wait_for_healthy_distribution(
        &survivors,
        2,
        Duration::from_secs(180),
    ).await.expect("all six HTTP probes must recover on the two surviving nodes");
    assert_eq!(recovered_leader, replacement_leader);
    let recovered_running = recovered.iter()
        .filter(|replica| replica.phase == "running")
        .collect::<Vec<_>>();
    assert_eq!(
        recovered_running.len(),
        6,
        "all six replicas must be running after leader loss; stopped rollout generations remain visible in replica history"
    );
    assert!(
        recovered_running.iter().all(|replica| replica.node_id != failed_node),
        "no running replica may remain assigned to the killed node"
    );
    assert!(http_ok(SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, host_port))).await, "host-forwarded service must recover after node SIGKILL");
    let recovered_dns = query_service_dns("web.orbit.internal").await
        .expect("service DNS must remain available after leader loss");
    assert!(
        recovered.iter().any(|replica| replica.phase == "running" && replica.address == recovered_dns.to_string()),
        "DNS must converge to an IP on a surviving node"
    );

    for node in &mut nodes {
        if node.id != failed_node {
            stop_node(node).await;
        }
    }
    let _ = std::fs::remove_dir_all(&root);
}
