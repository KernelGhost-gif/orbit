#![deny(warnings)]

use orbit_api::proto::consensus_client::ConsensusClient;
use orbit_api::proto::deployment_service_client::DeploymentServiceClient;
use orbit_api::proto::{
    CreateDeploymentRequest, GetDeploymentRequest, ListDeploymentsRequest, ReadIndexRequest, WorkloadSpec,
};
use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::process::{Child, Command};
use tokio::time::sleep;
use tonic::transport::{Channel, Endpoint};
use tonic::Request;

struct NodeProcess {
    id: String,
    grpc_address: SocketAddr,
    child: Child,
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
    std::env::temp_dir().join(format!("orbit-api-three-node-{}-{nonce:x}", std::process::id()))
}

fn peer_list(self_id: &str, addresses: &BTreeMap<String, SocketAddr>) -> String {
    addresses.iter()
        .filter(|(id, _)| id.as_str() != self_id)
        .map(|(id, address)| format!("{id}=http://{address}"))
        .collect::<Vec<_>>()
        .join(",")
}

async fn connect(address: SocketAddr) -> Result<Channel, tonic::transport::Error> {
    Endpoint::from_shared(format!("http://{address}"))
        .expect("valid endpoint")
        .connect_timeout(Duration::from_millis(300))
        .timeout(Duration::from_secs(2))
        .connect()
        .await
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

fn unix_context() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH)
        .map_or(1, |duration| duration.as_nanos() as u64)
        .max(1)
}

async fn create_deployment(address: SocketAddr) -> Result<u64, tonic::Status> {
    let channel = connect(address).await.map_err(|error| {
        tonic::Status::unavailable(format!("connect to control plane: {error}"))
    })?;
    let mut client = DeploymentServiceClient::new(channel);
    let response = client.create_deployment(Request::new(CreateDeploymentRequest {
        workload: Some(WorkloadSpec {
            id: "api-failover-test".to_owned(),
            image: "alpine:latest".to_owned(),
            replicas: 6,
            cpu_millis: 1000,
            memory_bytes: 256 * 1024 * 1024,
            disk_bytes: 0,
            fencing_term: 0,
            fencing_index: 0,
            command: Vec::new(),
            service_name: String::new(),
            container_port: 80,
            host_port: 0,
            max_surge: Some(1),
            max_unavailable: Some(0),
        }),
    })).await?.into_inner();
    assert!(response.found, "deployment creation must return the committed object");
    assert!(response.revision > 0, "deployment revision must be committed");
    let workload = response.workload.expect("created deployment");
    assert!(workload.fencing_term > 0 && workload.fencing_index > 0, "deployment returns a committed fence");
    Ok(response.revision)
}

async fn list_deployment(address: SocketAddr) -> Result<Option<(u64, WorkloadSpec)>, tonic::Status> {
    let channel = connect(address).await.map_err(|error| {
        tonic::Status::unavailable(format!("connect to deployment service: {error}"))
    })?;
    let mut client = DeploymentServiceClient::new(channel);
    let list = client.list_deployments(Request::new(ListDeploymentsRequest {
        minimum_revision: 0,
    })).await?.into_inner();
    Ok(list.workloads.into_iter()
        .find(|workload| workload.id == "api-failover-test")
        .map(|workload| (list.revision, workload)))
}

async fn create_until_committed(
    addresses: &BTreeMap<String, SocketAddr>,
    timeout: Duration,
) -> (String, u64) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(leader) = wait_for_leader(addresses, Duration::from_secs(2)).await {
            if let Ok(revision) = create_deployment(addresses[&leader]).await {
                return (leader, revision);
            }
            if let Ok(Some((revision, workload))) = list_deployment(addresses[&leader]).await
                && workload.id == "api-failover-test"
            {
                return (leader, revision);
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("no Raft leader committed the deployment within the deadline");
}

async fn verify_deployment(address: SocketAddr, minimum_revision: u64) -> bool {
    let Ok(Some((revision, workload))) = list_deployment(address).await else { return false; };
    revision >= minimum_revision
        && workload.replicas == 6
        && workload.fencing_term > 0
        && workload.fencing_index > 0
}


async fn verify_local_deployment(address: SocketAddr, minimum_revision: u64) -> bool {
    let Ok(channel) = connect(address).await else { return false; };
    let mut client = DeploymentServiceClient::new(channel);
    let Ok(response) = client.get_deployment(Request::new(GetDeploymentRequest {
        workload_id: "api-failover-test".to_owned(),
        linearizable: false,
    })).await else { return false; };
    let response = response.into_inner();
    response.revision >= minimum_revision
        && response.workload.is_some_and(|workload| {
            workload.replicas == 6
                && workload.fencing_term > 0
                && workload.fencing_index > 0
        })
}

async fn stop_process(process: &mut NodeProcess) {
    let _ = process.child.kill().await;
    let _ = process.child.wait().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_real_control_plane_processes_replicate_and_fail_over_after_sigkill() {
    let root = temporary_root();
    std::fs::create_dir_all(&root).expect("create cluster state root");
    let ids = ["a", "b", "c"];
    let mut addresses = BTreeMap::new();
    for id in ids {
        addresses.insert(id.to_owned(), free_address());
    }

    let executable = env!("CARGO_BIN_EXE_orbit-api");
    let mut processes = Vec::new();
    for id in ids {
        let grpc_address = addresses[id];
        let node_directory = root.join(id);
        std::fs::create_dir_all(&node_directory).expect("create node directory");
        let peers = peer_list(id, &addresses);
        let child = Command::new(executable)
            .env("ORBIT_NODE_ID", id)
            .env("ORBIT_RAFT_DIR", node_directory.join("raft"))
            .env("ORBIT_AGENT_STATE", node_directory.join("agent.sqlite"))
            .env("ORBIT_API_ADDR", "127.0.0.1:0")
            .env("ORBIT_GRPC_ADDR", grpc_address.to_string())
            .env("ORBIT_RAFT_PEERS", peers)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn independent API process");
        processes.push(NodeProcess {
            id: id.to_owned(),
            grpc_address,
            child,
        });
    }

    let addresses = processes.iter()
        .map(|node| (node.id.clone(), node.grpc_address))
        .collect::<BTreeMap<_, _>>();

    async {
        let (initial_leader, committed_revision) =
            create_until_committed(&addresses, Duration::from_secs(30)).await;

        // A successful create means the API has acknowledged a majority commit.
        // Kill the actual leader process before issuing any follow-up mutation.
        let leader_process = processes.iter_mut()
            .find(|node| node.id == initial_leader)
            .expect("leader process exists");
        stop_process(leader_process).await;

        let mut survivors = addresses.clone();
        survivors.remove(&initial_leader);
        let replacement = wait_for_leader(&survivors, Duration::from_secs(30))
            .await
            .expect("the surviving two-node quorum must elect a replacement leader");
        let replacement_address = survivors[&replacement];

        let deadline = Instant::now() + Duration::from_secs(15);
        let mut leader_visible = false;
        while Instant::now() < deadline {
            if verify_deployment(replacement_address, committed_revision).await {
                leader_visible = true;
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        assert!(leader_visible, "deployment must survive leader SIGKILL and be visible at the replacement leader");

        let (follower_id, follower_address) = survivors.iter()
            .find(|(id, _)| id.as_str() != replacement)
            .expect("surviving follower");
        let _ = follower_id;
        let deadline = Instant::now() + Duration::from_secs(15);
        let mut follower_visible = false;
        while Instant::now() < deadline {
            if verify_local_deployment(*follower_address, committed_revision).await {
                follower_visible = true;
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        assert!(follower_visible, "surviving follower must converge to the committed deployment");
    }.await;

    for process in &mut processes {
        stop_process(process).await;
    }
    let _ = std::fs::remove_dir_all(&root);
}
