#![deny(warnings)]

use crate::proto;
use orbit_agent::NodeStore;
use orbit_consensus::{
    AppendEntriesRequest as RaftAppendEntriesRequest,
    InstallSnapshotRequest as RaftInstallSnapshotRequest,
    PreVoteRequest,
    RaftConfig,
    RaftEngine,
    RaftRole,
    RequestVoteRequest,
};
use orbit_core::{FencingToken, ResourceVector};
use orbit_network::{NetlinkRoute, ServiceDns};
use orbit_scheduler::{choose_node, NodeCapacity, Strategy, Workload};
use serde::{Deserialize, Serialize};
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::fs;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command as TokioCommand};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc, Mutex as AsyncMutex};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::Stream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Status};

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct NodeRecord {
    node_id: String,
    address: String,
    architecture: String,
    cpu_count: u32,
    memory_bytes: u64,
    disk_bytes: u64,
    sequence: u64,
    cpu_used_millis: u64,
    memory_used_bytes: u64,
    disk_used_bytes: u64,
    healthy: bool,
    fencing: FencingToken,
    last_seen_unix_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct WorkloadRecord {
    id: String,
    image: String,
    replicas: u32,
    cpu_millis: u64,
    memory_bytes: u64,
    disk_bytes: u64,
    #[serde(default = "default_nginx_command")]
    command: Vec<String>,
    #[serde(default)]
    service_name: String,
    #[serde(default = "default_container_port")]
    container_port: u32,
    #[serde(default)]
    host_port: u32,
    #[serde(default = "default_max_surge")]
    max_surge: u32,
    #[serde(default)]
    max_unavailable: u32,
    fencing: FencingToken,
}

fn default_nginx_command() -> Vec<String> {
    vec!["nginx".to_owned(), "-g".to_owned(), "daemon off;".to_owned()]
}
fn default_container_port() -> u32 { 80 }
fn default_max_surge() -> u32 { 1 }

impl WorkloadRecord {
    fn from_proto(workload: proto::WorkloadSpec) -> Result<Self, Status> {
        validate_name(&workload.id, "workload ID")?;
        validate_name(&workload.image, "image reference")?;
        if workload.replicas == 0 || workload.cpu_millis == 0 || workload.memory_bytes == 0 {
            return Err(Status::invalid_argument("replicas, CPU and memory must be positive"));
        }
        let id = workload.id;
        let service_name = if workload.service_name.is_empty() { id.clone() } else { workload.service_name };
        validate_name(&service_name, "service name")?;
        let container_port = if workload.container_port == 0 { 80 } else { workload.container_port };
        if container_port > u16::MAX as u32 || workload.host_port > u16::MAX as u32 {
            return Err(Status::invalid_argument("service ports must be within 1..65535"));
        }
        let command = if workload.command.is_empty() { default_nginx_command() } else { workload.command };
        let max_surge = workload.max_surge.unwrap_or(1);
        let max_unavailable = workload.max_unavailable.unwrap_or(0);
        if max_surge == 0 && max_unavailable == 0 {
            return Err(Status::invalid_argument("rolling updates require max_surge or max_unavailable greater than zero"));
        }
        Ok(Self {
            id,
            image: workload.image,
            replicas: workload.replicas,
            cpu_millis: workload.cpu_millis,
            memory_bytes: workload.memory_bytes,
            disk_bytes: workload.disk_bytes,
            command,
            service_name,
            container_port,
            host_port: workload.host_port,
            max_surge,
            max_unavailable,
            fencing: FencingToken {
                term: workload.fencing_term,
                index: workload.fencing_index,
            },
        })
    }

    fn to_proto(&self) -> proto::WorkloadSpec {
        proto::WorkloadSpec {
            id: self.id.clone(),
            image: self.image.clone(),
            replicas: self.replicas,
            cpu_millis: self.cpu_millis,
            memory_bytes: self.memory_bytes,
            disk_bytes: self.disk_bytes,
            fencing_term: self.fencing.term,
            fencing_index: self.fencing.index,
            command: self.command.clone(),
            service_name: self.service_name.clone(),
            container_port: self.container_port,
            host_port: self.host_port,
            max_surge: Some(self.max_surge),
            max_unavailable: Some(self.max_unavailable),
        }
    }
}

fn replica_workload_id(deployment: &WorkloadRecord, replica_index: u32, fingerprint: &str) -> String {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    deployment.id.hash(&mut hasher);
    replica_index.hash(&mut hasher);
    fingerprint.hash(&mut hasher);
    format!("w{:016x}", hasher.finish())
}

fn is_active_replica_phase(phase: &str) -> bool {
    matches!(phase, "starting" | "running" | "unhealthy" | "stopping" | "failed")
}

fn replica_attempt(detail: &str) -> u32 {
    let mut parts = detail.split(':');
    match parts.next() {
        Some("retry") => {
            let _timestamp = parts.next();
            parts.next().and_then(|value| value.parse::<u32>().ok()).unwrap_or(0)
        }
        Some("starting") => {
            let _timestamp = parts.next();
            parts.next().and_then(|value| value.parse::<u32>().ok()).unwrap_or(0)
        }
        _ => 0,
    }
}

const REPLICA_READINESS_TIMEOUT: Duration = Duration::from_secs(60);
const REPLICA_STARTING_GRACE_MS: u64 = 75_000;

fn retry_delay_ms(attempt: u32) -> u64 {
    5_000_u64
        .saturating_mul(1_u64.checked_shl(attempt.saturating_sub(1).min(6)).unwrap_or(64))
        .min(300_000)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ObservedRecord {
    node_id: String,
    workload_id: String,
    phase: String,
    fencing_term: u64,
    fencing_index: u64,
    detail: String,
    #[serde(default)]
    deployment_id: String,
    #[serde(default)]
    replica_index: u32,
    #[serde(default)]
    address: String,
}

impl From<proto::AgentEvent> for ObservedRecord {
    fn from(event: proto::AgentEvent) -> Self {
        Self {
            node_id: event.node_id,
            workload_id: event.workload_id,
            phase: event.phase,
            fencing_term: event.fencing_term,
            fencing_index: event.fencing_index,
            detail: event.detail,
            deployment_id: event.deployment_id,
            replica_index: event.replica_index,
            address: event.address,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum StateCommand {
    RegisterNode(NodeRecord),
    Heartbeat(NodeRecord),
    UpsertDeployment(WorkloadRecord),
    DeleteDeployment(String),
    Observe(ObservedRecord),
}

#[derive(Clone, Debug, Default)]
struct ClusterStore {
    revision: u64,
    nodes: BTreeMap<String, NodeRecord>,
    deployments: BTreeMap<String, WorkloadRecord>,
    observations: BTreeMap<String, proto::AgentEvent>,
}

impl ClusterStore {
    fn apply(&mut self, command: StateCommand, revision: u64) {
        match command {
            StateCommand::RegisterNode(node) | StateCommand::Heartbeat(node) => {
                self.nodes.insert(node.node_id.clone(), node);
            }
            StateCommand::UpsertDeployment(workload) => {
                self.deployments.insert(workload.id.clone(), workload);
            }
            StateCommand::DeleteDeployment(id) => {
                self.deployments.remove(&id);
            }
            StateCommand::Observe(event) => {
                self.observations.insert(
                    event.workload_id.clone(),
                    proto::AgentEvent {
                        node_id: event.node_id,
                        workload_id: event.workload_id,
                        phase: event.phase,
                        fencing_term: event.fencing_term,
                        fencing_index: event.fencing_index,
                        detail: event.detail,
                        deployment_id: event.deployment_id,
                        replica_index: event.replica_index,
                        address: event.address,
                    },
                );
            }
        }
        self.revision = self.revision.max(revision);
    }

    fn desired_state(&self) -> proto::DesiredState {
        proto::DesiredState {
            revision: self.revision,
            workloads: self.deployments.values().map(WorkloadRecord::to_proto).collect(),
        }
    }

    fn replica_statuses(&self, deployment_id: &str) -> Vec<proto::ReplicaStatus> {
        self.observations.values()
            .filter(|event| {
                let owner = if event.deployment_id.is_empty() { &event.workload_id } else { &event.deployment_id };
                owner == deployment_id
            })
            .map(|event| proto::ReplicaStatus {
                deployment_id: if event.deployment_id.is_empty() { event.workload_id.clone() } else { event.deployment_id.clone() },
                replica_index: event.replica_index,
                workload_id: event.workload_id.clone(),
                node_id: event.node_id.clone(),
                phase: event.phase.clone(),
                address: event.address.clone(),
                fencing_term: event.fencing_term,
                fencing_index: event.fencing_index,
                detail: event.detail.clone(),
            })
            .collect()
    }

    fn replay(bytes: &[u8], revision: u64) -> Result<Self, Status> {
        let mut store = Self::default();
        for line in bytes.split(|byte| *byte == b'\n').filter(|line| !line.is_empty()) {
            let command: StateCommand = serde_json::from_slice(line)
                .map_err(|error| Status::data_loss(format!("invalid committed state command: {error}")))?;
            store.apply(command, revision);
        }
        Ok(store)
    }
}

#[derive(Default)]
struct NetworkRuntime {
    dns: ServiceDns,
    dns_names: std::collections::BTreeSet<String>,
    dns_udp: Option<tokio::task::JoinHandle<()>>,
    dns_tcp: Option<tokio::task::JoinHandle<()>>,
}


fn raft_random_seed(node_id: &str) -> u64 {
    let identity = node_id.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        hash.wrapping_mul(0x100_0000_01b3).wrapping_add(u64::from(byte))
    });
    let clock = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            duration.as_secs().rotate_left(23) ^ u64::from(duration.subsec_nanos())
        });
    let process = u64::from(std::process::id()).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    // SplitMix64 finalizer: stable identity is mixed with per-process entropy so
    // nodes with adjacent IDs do not repeat correlated election schedules.
    let mut seed = identity ^ clock.rotate_left(17) ^ process;
    seed ^= seed >> 30;
    seed = seed.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    seed ^= seed >> 27;
    seed = seed.wrapping_mul(0x94d0_49bb_1331_11eb);
    seed ^= seed >> 31;
    seed.max(1)
}

#[derive(Clone)]
pub struct ApiState {
    raft: Arc<Mutex<RaftEngine>>,
    store: Arc<Mutex<ClusterStore>>,
    desired_updates: broadcast::Sender<proto::DesiredState>,
    read_context: Arc<AtomicU64>,
    peers: Arc<BTreeMap<String, Channel>>,
    reconcile_gate: Arc<AsyncMutex<()>>,
    network: Arc<AsyncMutex<NetworkRuntime>>,
}

impl ApiState {
    pub fn open(state_dir: &Path) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        fs::create_dir_all(state_dir)?;
        let node_id = std::env::var("ORBIT_NODE_ID").unwrap_or_else(|_| "orbit-control".to_owned());
        let random_seed = raft_random_seed(&node_id);
        let mut peers = BTreeMap::new();
        if let Ok(raw) = std::env::var("ORBIT_RAFT_PEERS") {
            for item in raw.split(',').filter(|item| !item.is_empty()) {
                let (peer_id, address) = item.split_once('=')
                    .ok_or_else(|| format!("invalid ORBIT_RAFT_PEERS entry: {item}"))?;
                validate_name(peer_id, "Raft peer ID")?;
                if peers.contains_key(peer_id) || peer_id == node_id {
                    return Err(format!("duplicate/self Raft peer ID: {peer_id}").into());
                }
                let endpoint = Endpoint::from_shared(address.to_owned())?
                    .connect_timeout(Duration::from_millis(700))
                    .timeout(Duration::from_millis(1_500));
                peers.insert(peer_id.to_owned(), endpoint.connect_lazy());
            }
        }
        let peer_ids = peers.keys().cloned().collect::<Vec<_>>();
        let config = RaftConfig {
            id: node_id,
            peers: peer_ids,
            election_timeout_min_ms: 300,
            election_timeout_max_ms: 700,
            heartbeat_interval_ms: 50,
            random_seed,
        };
        let now = unix_time_ms();
        let mut raft = RaftEngine::open(config, state_dir, now)?;
        if peers.is_empty() && raft.role() != RaftRole::Leader {
            let _ = raft.begin_pre_vote(now)?;
        }
        let store = ClusterStore::replay(raft.state_machine(), raft.commit_index())?;
        let (desired_updates, _) = broadcast::channel(128);
        Ok(Self {
            raft: Arc::new(Mutex::new(raft)),
            store: Arc::new(Mutex::new(store)),
            desired_updates,
            read_context: Arc::new(AtomicU64::new(1)),
            peers: Arc::new(peers),
            reconcile_gate: Arc::new(AsyncMutex::new(())),
            network: Arc::new(AsyncMutex::new(NetworkRuntime::default())),
        })
    }

    pub fn in_memory() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let path = std::env::temp_dir().join(format!("orbit-api-{}-{nonce:x}", std::process::id()));
        Self::open(&path)
    }

    pub fn start_driver(&self) {
        // Raft heartbeats and elections must not wait behind workload reconciliation.
        // Reconciliation performs network I/O, container dispatch and HTTP readiness
        // probes; any of those can take seconds, while Raft election deadlines are
        // intentionally sub-second.
        let consensus_state = self.clone();
        tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_millis(20));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                timer.tick().await;
                if !consensus_state.peers.is_empty() {
                    consensus_state.drive_consensus_once().await;
                }
            }
        });

        let reconcile_state = self.clone();
        tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_millis(500));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                timer.tick().await;
                reconcile_state.reconcile_once().await;
            }
        });
    }

    async fn drive_consensus_once(&self) {
        let pre_vote = {
            let mut raft = match self.raft.lock() {
                Ok(raft) => raft,
                Err(_) => return,
            };
            raft.tick(unix_time_ms()).unwrap_or_default()
        };

        if let Some(request) = pre_vote {
            // Issue every peer request concurrently and consume replies as they
            // arrive. Waiting for a dead peer before contacting a live voter can
            // exceed the 250–550 ms election window and prevent a quorum.
            let mut pending = FuturesUnordered::new();
            for (peer, channel) in self.peers.iter().map(|(peer, channel)| {
                (peer.clone(), channel.clone())
            }) {
                let prospective_term = request.prospective_term;
                let candidate_id = request.candidate_id.clone();
                let last_log_index = request.last_log_index;
                let last_log_term = request.last_log_term;
                pending.push(async move {
                    let mut client = proto::consensus_client::ConsensusClient::new(channel);
                    let response = client.request_vote(Request::new(proto::VoteRequest {
                        term: prospective_term,
                        candidate_id,
                        last_log_index,
                        last_log_term,
                        pre_vote: true,
                    })).await;
                    (peer, response)
                });
            }

            let mut election = None;
            while let Some((peer, response)) = pending.next().await {
                let Ok(response) = response else { continue; };
                let response = response.into_inner();
                let result = match self.raft.lock() {
                    Ok(mut raft) => raft.record_pre_vote_response(
                        &peer,
                        request.prospective_term,
                        &orbit_consensus::PreVoteResponse {
                            term: response.term,
                            vote_granted: response.vote_granted,
                        },
                        unix_time_ms(),
                    ),
                    Err(_) => return,
                };
                if let Ok(Some(vote_request)) = result {
                    election = Some(vote_request);
                    break;
                }
            }

            if let Some(vote_request) = election {
                let mut votes = FuturesUnordered::new();
                for (peer, channel) in self.peers.iter().map(|(peer, channel)| {
                    (peer.clone(), channel.clone())
                }) {
                    let term = vote_request.term;
                    let candidate_id = vote_request.candidate_id.clone();
                    let last_log_index = vote_request.last_log_index;
                    let last_log_term = vote_request.last_log_term;
                    votes.push(async move {
                        let mut client = proto::consensus_client::ConsensusClient::new(channel);
                        let response = client.request_vote(Request::new(proto::VoteRequest {
                            term,
                            candidate_id,
                            last_log_index,
                            last_log_term,
                            pre_vote: false,
                        })).await;
                        (peer, response)
                    });
                }

                while let Some((peer, response)) = votes.next().await {
                    let Ok(response) = response else { continue; };
                    let response = response.into_inner();
                    let became_leader = match self.raft.lock() {
                        Ok(mut raft) => {
                            let _ = raft.record_vote_response(
                                &peer,
                                &orbit_consensus::RequestVoteResponse {
                                    term: response.term,
                                    vote_granted: response.vote_granted,
                                },
                                unix_time_ms(),
                            );
                            raft.role() == RaftRole::Leader
                        }
                        Err(_) => return,
                    };
                    if became_leader {
                        break;
                    }
                }
            }
        }

        let leader = self.raft.lock().map(|raft| raft.role() == RaftRole::Leader).unwrap_or(false);
        if leader {
            self.replicate_round().await;
        }
        let _ = self.refresh_applied_state();
    }

    async fn replicate_round(&self) {
        enum PeerReplicationResult {
            Append(orbit_consensus::AppendEntriesResponse),
            Snapshot { index: u64, accepted: bool },
        }

        let (term, required_log_index, required_remote_acks) = match self.raft.lock() {
            Ok(raft) if raft.role() == RaftRole::Leader => (
                raft.current_term(),
                raft.last_log_index(),
                raft.quorum_size().saturating_sub(1),
            ),
            _ => return,
        };
        if required_remote_acks == 0 {
            return;
        }

        let mut pending = FuturesUnordered::new();
        for (peer, channel) in self.peers.iter().map(|(peer, channel)| {
            (peer.clone(), channel.clone())
        }) {
            let state = self.clone();
            pending.push(async move {
                let request = {
                    let raft = match state.raft.lock() {
                        Ok(raft) => raft,
                        Err(_) => return (peer, None),
                    };
                    raft.append_entries_for(&peer, 128)
                };

                let result = match request {
                    Ok(request) => {
                        let wire = proto::AppendEntriesRequest {
                            term: request.term,
                            leader_id: request.leader_id,
                            previous_log_index: request.previous_log_index,
                            previous_log_term: request.previous_log_term,
                            entries: request.entries.into_iter().map(|entry| proto::LogEntry {
                                term: entry.term,
                                index: entry.index,
                                crc32: crc32fast::hash(&entry.payload),
                                command: entry.payload,
                                workload_id: String::new(),
                                timestamp_unix_ms: 0,
                            }).collect(),
                            leader_commit: request.leader_commit,
                        };
                        let mut client = proto::consensus_client::ConsensusClient::new(channel);
                        client.append_entries(Request::new(wire)).await.ok().map(|response| {
                            PeerReplicationResult::Append({
                                let response = response.into_inner();
                                orbit_consensus::AppendEntriesResponse {
                                    term: response.term,
                                    success: response.success,
                                    match_index: response.match_index,
                                    conflict_index: response.conflict_index,
                                    conflict_term: response.conflict_term,
                                }
                            })
                        })
                    }
                    Err(orbit_consensus::RaftError::InvalidSnapshot(_)) => {
                        let snapshot = {
                            let raft = match state.raft.lock() {
                                Ok(raft) => raft,
                                Err(_) => return (peer, None),
                            };
                            let chunks = match raft.snapshot_chunks(0, 64 * 1024) {
                                Ok(chunks) => chunks,
                                Err(_) => return (peer, None),
                            };
                            (raft.id().to_owned(), raft.snapshot().last_included_index, chunks)
                        };
                        let (leader_id, last_included_index, chunks) = snapshot;
                        let wire_chunks = chunks.into_iter().map(move |chunk| proto::SnapshotChunk {
                            term: chunk.term,
                            last_included_index: chunk.last_included_index,
                            last_included_term: chunk.last_included_term,
                            offset: chunk.offset,
                            data: chunk.data,
                            done: chunk.done,
                            total_length: chunk.total_length,
                            checksum: chunk.checksum,
                            leader_id: leader_id.clone(),
                        });
                        let mut client = proto::consensus_client::ConsensusClient::new(channel);
                        client.install_snapshot(tokio_stream::iter(wire_chunks)).await.ok().map(|response| {
                            PeerReplicationResult::Snapshot {
                                index: last_included_index,
                                accepted: response.into_inner().accepted,
                            }
                        })
                    }
                    Err(_) => None,
                };
                (peer, result)
            });
        }

        let mut acknowledged = 0_usize;
        while let Some((peer, result)) = pending.next().await {
            let Some(result) = result else { continue; };
            let current_term_ack = match result {
                PeerReplicationResult::Append(response) => {
                    let acknowledged = response.success
                        && response.term == term
                        && response.match_index >= required_log_index;
                    let mut raft = match self.raft.lock() {
                        Ok(raft) => raft,
                        Err(_) => return,
                    };
                    let _ = raft.record_append_response(&peer, &response);
                    if raft.role() != RaftRole::Leader || raft.current_term() != term {
                        return;
                    }
                    acknowledged
                }
                PeerReplicationResult::Snapshot { index, accepted } => {
                    let mut raft = match self.raft.lock() {
                        Ok(raft) => raft,
                        Err(_) => return,
                    };
                    if accepted {
                        let _ = raft.record_snapshot_response(&peer, index);
                    }
                    if raft.role() != RaftRole::Leader || raft.current_term() != term {
                        return;
                    }
                    accepted && index >= required_log_index
                }
            };
            if current_term_ack {
                acknowledged = acknowledged.saturating_add(1);
                if acknowledged >= required_remote_acks {
                    // We have a current-term majority. Drop any slower/dead peer
                    // futures instead of letting one unreachable voter stall
                    // commits, ReadIndex callers, or the next heartbeat tick.
                    break;
                }
            }
        }
    }

    fn refresh_applied_state(&self) -> Result<(), Status> {
        let (bytes, revision, current_revision) = {
            let mut raft = self.raft.lock()
                .map_err(|_| Status::internal("Raft mutex poisoned"))?;
            let current_revision = self.store.lock()
                .map_err(|_| Status::internal("cluster store mutex poisoned"))?
                .revision;
            let snapshot_index = raft.snapshot().last_included_index;
            let last_applied = raft.last_applied();
            if last_applied > snapshot_index {
                let state = raft.state_machine().to_vec();
                raft.create_snapshot(last_applied, state)
                    .map_err(|error| Status::internal(format!("persist applied snapshot: {error}")))?;
            }
            let _ = raft.drain_applied();
            (raft.state_machine().to_vec(), raft.commit_index(), current_revision)
        };
        if revision <= current_revision {
            return Ok(());
        }
        let rebuilt = ClusterStore::replay(&bytes, revision)?;
        let desired = rebuilt.desired_state();
        *self.store.lock()
            .map_err(|_| Status::internal("cluster store mutex poisoned"))? = rebuilt;
        let _ = self.desired_updates.send(desired);
        Ok(())
    }

    async fn read_index(&self, minimum: u64) -> Result<u64, Status> {
        let context = self.read_context.fetch_add(1, Ordering::Relaxed);
        let request = {
            let mut raft = self.raft.lock()
                .map_err(|_| Status::internal("Raft mutex poisoned"))?;
            if raft.role() != RaftRole::Leader {
                return Err(Status::unavailable("linearizable read requires the current Raft leader"));
            }
            raft.read_index(context)
                .map_err(|error| Status::unavailable(format!("ReadIndex unavailable: {error}")))?
        };
        if request.commit_index < minimum {
            if let Ok(mut raft) = self.raft.lock() {
                let _ = raft.cancel_read_index(context);
            }
            return Err(Status::out_of_range("committed revision is below the requested minimum"));
        }
        if self.peers.is_empty() {
            let raft = self.raft.lock()
                .map_err(|_| Status::internal("Raft mutex poisoned"))?;
            if raft.quorum_size() == 1 {
                return Ok(request.commit_index);
            }
            return Err(Status::unavailable("no remote voters are configured"));
        }

        let peers = self.peers.iter().map(|(peer, channel)| {
            (peer.clone(), channel.clone())
        }).collect::<Vec<_>>();
        let mut heartbeats = Vec::with_capacity(peers.len());
        let mut snapshot_required = false;
        for (peer, channel) in &peers {
            let heartbeat = {
                let raft = self.raft.lock()
                    .map_err(|_| Status::internal("Raft mutex poisoned"))?;
                raft.heartbeat_for(peer)
            };
            match heartbeat {
                Ok(heartbeat) => heartbeats.push((peer.clone(), channel.clone(), heartbeat)),
                Err(orbit_consensus::RaftError::InvalidSnapshot(_)) => snapshot_required = true,
                Err(_) => {}
            }
        }
        if snapshot_required {
            self.replicate_round().await;
            heartbeats.clear();
            for (peer, channel) in &peers {
                let heartbeat = {
                    let raft = self.raft.lock()
                        .map_err(|_| Status::internal("Raft mutex poisoned"))?;
                    raft.heartbeat_for(peer)
                };
                if let Ok(heartbeat) = heartbeat {
                    heartbeats.push((peer.clone(), channel.clone(), heartbeat));
                }
            }
        }

        let mut pending = FuturesUnordered::new();
        for (peer, channel, heartbeat) in heartbeats {
            let wire = proto::AppendEntriesRequest {
                term: heartbeat.term,
                leader_id: heartbeat.leader_id,
                previous_log_index: heartbeat.previous_log_index,
                previous_log_term: heartbeat.previous_log_term,
                entries: Vec::new(),
                leader_commit: heartbeat.leader_commit,
            };
            pending.push(async move {
                let mut client = proto::consensus_client::ConsensusClient::new(channel);
                let response = client.append_entries(Request::new(wire)).await;
                (peer, response)
            });
        }

        while let Some((peer, response)) = pending.next().await {
            let Ok(response) = response else { continue; };
            let response = response.into_inner();
            let confirmed = {
                let mut raft = self.raft.lock()
                    .map_err(|_| Status::internal("Raft mutex poisoned"))?;
                let append = orbit_consensus::AppendEntriesResponse {
                    term: response.term,
                    success: response.success,
                    match_index: response.match_index,
                    conflict_index: response.conflict_index,
                    conflict_term: response.conflict_term,
                };
                let _ = raft.record_append_response(&peer, &append);
                raft.confirm_read_index(&peer, context, response.term, response.success)
                    .map_err(|error| Status::unavailable(format!("ReadIndex quorum: {error}")))?
            };
            if let Some(index) = confirmed {
                return Ok(index);
            }
        }
        if let Ok(mut raft) = self.raft.lock() {
            let _ = raft.cancel_read_index(context);
        }
        Err(Status::unavailable("ReadIndex did not receive a same-term majority heartbeat acknowledgement"))
    }

    async fn persist(&self, mut command: StateCommand) -> Result<FencingToken, Status> {
        let mut payload;
        let expected_index;
        let expected_term;
        {
            let mut raft = self.raft.lock()
                .map_err(|_| Status::internal("Raft mutex poisoned"))?;
            if raft.role() != RaftRole::Leader {
                return Err(Status::unavailable(format!(
                    "this node is not the Raft leader (term {}, leader {:?})",
                    raft.current_term(),
                    raft.leader_id()
                )));
            }
            expected_index = raft.last_log_index().saturating_add(1);
            expected_term = raft.current_term();
            match &mut command {
                StateCommand::RegisterNode(node) => {
                    node.fencing = FencingToken { term: expected_term, index: expected_index };
                }
                StateCommand::UpsertDeployment(workload) => {
                    workload.fencing = FencingToken { term: expected_term, index: expected_index };
                }
                StateCommand::Heartbeat(node) => {
                    node.fencing = FencingToken { term: expected_term, index: expected_index };
                }
                StateCommand::Observe(event) => {
                    event.fencing_term = expected_term;
                    event.fencing_index = expected_index;
                }
                StateCommand::DeleteDeployment(_) => {}
            }
            payload = serde_json::to_vec(&command)
                .map_err(|error| Status::internal(format!("encode state command: {error}")))?;
            payload.push(b'\n');
            let appended = raft.append_client_command(payload)
                .map_err(|error| Status::unavailable(format!("Raft proposal failed: {error}")))?;
            if appended != expected_index {
                return Err(Status::internal("Raft returned an unexpected proposal index"));
            }
        }

        let mut committed = false;
        for _ in 0..25 {
            if self.peers.is_empty() {
                committed = self.raft.lock()
                    .map(|raft| raft.commit_index() >= expected_index)
                    .unwrap_or(false);
            } else {
                self.replicate_round().await;
                committed = self.raft.lock()
                    .map(|raft| raft.commit_index() >= expected_index)
                    .unwrap_or(false);
            }
            if committed { break; }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if !committed {
            return Err(Status::unavailable("Raft proposal did not reach a voting majority before the commit deadline"));
        }

        let (applied, revision, snapshot_state, snapshot_index, last_applied) = {
            let mut raft = self.raft.lock()
                .map_err(|_| Status::internal("Raft mutex poisoned"))?;
            let applied = raft.drain_applied();
            let revision = raft.commit_index();
            let snapshot_state = raft.state_machine().to_vec();
            let snapshot_index = raft.snapshot().last_included_index;
            let last_applied = raft.last_applied();
            if last_applied > snapshot_index {
                raft.create_snapshot(last_applied, snapshot_state.clone())
                    .map_err(|error| Status::internal(format!("persist committed state snapshot: {error}")))?;
            }
            (applied, revision, snapshot_state, snapshot_index, last_applied)
        };
        let _ = snapshot_state;
        let _ = snapshot_index;
        let _ = last_applied;
        let desired_state = {
            let mut store = self.store.lock()
                .map_err(|_| Status::internal("cluster store mutex poisoned"))?;
            for entry in &applied {
                for line in entry.payload.split(|byte| *byte == b'\n').filter(|line| !line.is_empty()) {
                    let mutation: StateCommand = serde_json::from_slice(line)
                        .map_err(|error| Status::data_loss(format!("decode applied command: {error}")))?;
                    store.apply(mutation, entry.index);
                }
            }
            store.revision = store.revision.max(revision);
            store.desired_state()
        };
        let _ = self.desired_updates.send(desired_state);
        Ok(FencingToken { term: expected_term, index: expected_index })
    }

    fn current_fence(&self) -> Result<FencingToken, Status> {
        let raft = self.raft.lock()
            .map_err(|_| Status::internal("Raft mutex poisoned"))?;
        let index = raft.commit_index();
        if index == 0 {
            return Err(Status::unavailable("no committed fencing epoch is available"));
        }
        raft.fencing_token(index)
            .map_err(|error| Status::unavailable(format!("committed fence unavailable: {error}")))
    }

    fn node(&self, id: &str) -> Result<Option<NodeRecord>, Status> {
        let store = self.store.lock()
            .map_err(|_| Status::internal("cluster store mutex poisoned"))?;
        Ok(store.nodes.get(id).cloned())
    }

    fn deployment(&self, id: &str) -> Result<Option<WorkloadRecord>, Status> {
        let store = self.store.lock()
            .map_err(|_| Status::internal("cluster store mutex poisoned"))?;
        Ok(store.deployments.get(id).cloned())
    }

    fn deployments(&self) -> Result<Vec<WorkloadRecord>, Status> {
        let store = self.store.lock()
            .map_err(|_| Status::internal("cluster store mutex poisoned"))?;
        Ok(store.deployments.values().cloned().collect())
    }

    fn nodes(&self) -> Result<Vec<NodeRecord>, Status> {
        let store = self.store.lock()
            .map_err(|_| Status::internal("cluster store mutex poisoned"))?;
        Ok(store.nodes.values().cloned().collect())
    }

    async fn stop_service_network(&self) {
        let mut runtime = self.network.lock().await;
        if let Some(task) = runtime.dns_udp.take() {
            task.abort();
        }
        if let Some(task) = runtime.dns_tcp.take() {
            task.abort();
        }
        runtime.dns = ServiceDns::default();
        runtime.dns_names.clear();
    }

    async fn sync_service_network(
        &self,
        deployments: &[WorkloadRecord],
        observations: &[proto::AgentEvent],
        live_nodes: &[NodeRecord],
    ) {
        let is_leader = self.raft.lock()
            .map(|raft| raft.role() == RaftRole::Leader)
            .unwrap_or(false);
        if !is_leader { return; }

        let bridge = match NetlinkRoute::open() {
            Ok(route) => route,
            Err(_) => return,
        };
        if bridge.ensure_bridge("orbit0", Ipv4Addr::new(10, 88, 0, 1), 24).is_err() {
            return;
        }

        let mut desired_dns = BTreeMap::<String, Ipv4Addr>::new();
        let live_node_ids = live_nodes.iter().map(|node| node.node_id.as_str()).collect::<std::collections::BTreeSet<_>>();
        for deployment in deployments {
            for event in observations.iter().filter(|event| {
                (event.deployment_id == deployment.id || event.workload_id == deployment.id)
                    && event.phase == "running"
                    && live_node_ids.contains(event.node_id.as_str())
            }) {
                let Ok(ip) = event.address.parse::<Ipv4Addr>() else { continue; };
                desired_dns.entry(deployment.service_name.clone()).or_insert(ip);
            }
        }

        let mut runtime = self.network.lock().await;
        let dns_address = SocketAddr::from((Ipv4Addr::new(10, 88, 0, 1), 53));
        if runtime.dns_udp.as_ref().is_none_or(tokio::task::JoinHandle::is_finished) {
            let dns = runtime.dns.clone();
            runtime.dns_udp = Some(tokio::spawn(async move {
                let _ = dns.serve_udp(dns_address).await;
            }));
        }
        if runtime.dns_tcp.as_ref().is_none_or(tokio::task::JoinHandle::is_finished) {
            let dns = runtime.dns.clone();
            runtime.dns_tcp = Some(tokio::spawn(async move {
                let _ = dns.serve_tcp(dns_address).await;
            }));
        }

        for (service, address) in &desired_dns {
            let _ = runtime.dns.register(&format!("{service}.orbit.internal"), *address);
        }
        let desired_names = desired_dns.keys().cloned().collect::<std::collections::BTreeSet<_>>();
        for stale in runtime.dns_names.difference(&desired_names) {
            let _ = runtime.dns.remove(&format!("{stale}.orbit.internal"));
        }
        runtime.dns_names = desired_names;

    }

    async fn reconcile_once(&self) {
        let _gate = self.reconcile_gate.lock().await;
        let is_leader = self.raft.lock()
            .map(|raft| raft.role() == RaftRole::Leader)
            .unwrap_or(false);
        if !is_leader {
            self.stop_service_network().await;
            return;
        }

        let (nodes, deployments, observations) = {
            let Ok(store) = self.store.lock() else { return; };
            (
                store.nodes.values().cloned().collect::<Vec<_>>(),
                store.deployments.values().cloned().collect::<Vec<_>>(),
                store.observations.values().cloned().collect::<Vec<_>>(),
            )
        };
        let now = unix_time_ms();
        let live_nodes = nodes.into_iter()
            .filter(|node| node.healthy && now.saturating_sub(node.last_seen_unix_ms) <= 15_000)
            .collect::<Vec<_>>();
        self.sync_service_network(&deployments, &observations, &live_nodes).await;
        if live_nodes.is_empty() { return; }

        // A node removed from the live set has exceeded its heartbeat lease.
        // Its Agent's lease monitor is the process fence; the control plane must
        // also stop advertising its old observations as running, otherwise reads
        // keep counting replicas on a dead node and recovery can never converge.
        let live_node_ids = live_nodes.iter()
            .map(|node| node.node_id.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        for event in observations.iter().filter(|event| {
            !live_node_ids.contains(event.node_id.as_str())
                && matches!(event.phase.as_str(), "starting" | "running" | "unhealthy" | "stopping")
        }) {
            let attempt = replica_attempt(&event.detail).saturating_add(1).max(1);
            let mut failed = event.clone();
            failed.phase = "failed".to_owned();
            failed.detail = format!(
                "retry:{now}:{attempt}:node {} heartbeat lease expired; old Agent is fenced",
                event.node_id
            );
            if let Err(error) = self.persist(StateCommand::Observe(ObservedRecord::from(failed))).await {
                eprintln!(
                    "orbit-api: could not fence stale observation {} on node {}: {}",
                    event.workload_id,
                    event.node_id,
                    error
                );
                return;
            }
        }

        let mut capacities = live_nodes.iter().map(|node| NodeCapacity {
            id: node.node_id.clone(),
            capacity: ResourceVector {
                cpu_millis: u64::from(node.cpu_count).saturating_mul(1000).max(1),
                memory_bytes: node.memory_bytes.max(1),
                disk_bytes: node.disk_bytes.max(1),
            },
            used: ResourceVector::default(),
            cpu_utilization_millis: node.cpu_used_millis,
            latency_micros: 0,
            healthy: true,
            priority: 0,
            anti_affinity_keys: std::collections::HashSet::new(),
        }).collect::<Vec<_>>();

        let deployment_by_id = deployments.iter()
            .map(|deployment| (deployment.id.as_str(), deployment))
            .collect::<BTreeMap<_, _>>();
        let node_by_id = live_nodes.iter()
            .map(|node| (node.node_id.as_str(), node))
            .collect::<BTreeMap<_, _>>();
        let mut existing = BTreeMap::<(String, u32), Vec<proto::AgentEvent>>::new();
        let mut used_ips = std::collections::HashSet::<Ipv4Addr>::new();

        for event in &observations {
            let deployment_id = if event.deployment_id.is_empty() {
                event.workload_id.split("-r").next().unwrap_or(&event.workload_id)
            } else {
                &event.deployment_id
            };
            existing.entry((deployment_id.to_owned(), event.replica_index))
                .or_default()
                .push(event.clone());
            if matches!(event.phase.as_str(), "starting" | "running" | "unhealthy" | "stopping" | "failed")
                && let Ok(address) = event.address.parse::<Ipv4Addr>()
            {
                used_ips.insert(address);
            }
            if matches!(event.phase.as_str(), "starting" | "running" | "unhealthy")
                && let Some(deployment) = deployment_by_id.get(deployment_id)
                && let Some(capacity) = capacities.iter_mut().find(|capacity| capacity.id == event.node_id)
            {
                capacity.used = capacity.used.saturating_add(ResourceVector {
                    cpu_millis: deployment.cpu_millis,
                    memory_bytes: deployment.memory_bytes,
                    disk_bytes: deployment.disk_bytes,
                });
            }
        }

        // Delete or scale down replicas that are no longer part of desired state.
        for event in existing.values().flatten() {
            let desired = deployment_by_id.get(event.deployment_id.as_str())
                .is_some_and(|deployment| event.replica_index < deployment.replicas);
            if desired || event.phase == "stopped" || event.phase == "stopping" {
                continue;
            }
            let Some(node) = live_nodes.iter().find(|node| node.node_id == event.node_id) else {
                continue; // The node's own expiring lease will kill its stale workloads.
            };
            let mut stopping = event.clone();
            stopping.phase = "stopping".to_owned();
            stopping.detail = format!("stopping:{now}");
            let token = match self.persist(StateCommand::Observe(ObservedRecord::from(stopping.clone()))).await {
                Ok(token) => token,
                Err(_) => return,
            };
            let stop = proto::ControlCommand {
                command_id: format!("stop-{}-{}-{}", event.workload_id, event.replica_index, token.index),
                workload_id: event.workload_id.clone(),
                action: "stop".to_owned(),
                fencing_term: token.term,
                fencing_index: token.index,
                payload: Vec::new(),
                deployment_id: event.deployment_id.clone(),
                replica_index: event.replica_index,
                service_name: String::new(),
                container_port: 0,
                host_port: 0,
            };
            let phase = match send_agent_command(&node.address, stop).await {
                Ok(result) if result.success => "stopped",
                _ => "failed",
            };
            stopping.phase = phase.to_owned();
            stopping.fencing_term = token.term;
            stopping.fencing_index = token.index;
            stopping.detail = if phase == "stopped" { "scaled down by desired state".to_owned() } else { "stop command failed; node lease remains the final fence".to_owned() };
            let _ = self.persist(StateCommand::Observe(ObservedRecord::from(stopping))).await;
        }

        for deployment in &deployments {
            for replica_index in 0..deployment.replicas {
                let replica_key = (deployment.id.clone(), replica_index);
                let fingerprint = format!(
                    "image={} command={} cpu={} memory={} disk={} port={}",
                    deployment.image,
                    deployment.command.join(" "),
                    deployment.cpu_millis,
                    deployment.memory_bytes,
                    deployment.disk_bytes,
                    deployment.container_port
                );
                let workload_id = replica_workload_id(deployment, replica_index, &fingerprint);
                let generations = existing.get(&replica_key).cloned().unwrap_or_default();

                let mut healthy_generation = None;
                for event in generations.iter().filter(|event| event.workload_id == workload_id && event.phase == "running") {
                    let Some(node) = node_by_id.get(event.node_id.as_str()) else { continue; };
                    let Ok(mut client) = connect_agent(&node.address).await else { continue; };
                    let Ok(inspection) = client.inspect_workload(Request::new(proto::InspectWorkloadRequest {
                        workload_id: workload_id.clone(),
                    })).await else { continue; };
                    if inspection.into_inner().state == "running"
                        && let Ok(ip) = event.address.parse::<Ipv4Addr>()
                        && probe_http(SocketAddr::from((ip, deployment.container_port as u16))).await
                    {
                        healthy_generation = Some(event.clone());
                        break;
                    }
                }

                if let Some(healthy) = healthy_generation {
                    // A replacement is now healthy. Retire old generations only
                    // after it passed process inspection and the HTTP probe.
                    let mut old_generations_stopped = true;
                    for old in generations.iter().filter(|event| {
                        event.workload_id != healthy.workload_id && is_active_replica_phase(&event.phase)
                    }) {
                        let mut stopping = old.clone();
                        stopping.phase = "stopping".to_owned();
                        stopping.detail = format!("rollout-stop:{now}");
                        let token = match self.persist(StateCommand::Observe(ObservedRecord::from(stopping.clone()))).await {
                            Ok(token) => token,
                            Err(_) => return,
                        };
                        let stopped = if let Some(old_node) = node_by_id.get(old.node_id.as_str()) {
                            let command = proto::ControlCommand {
                                command_id: format!("rollout-stop-{}-{}", old.workload_id, token.index),
                                workload_id: old.workload_id.clone(),
                                action: "stop".to_owned(),
                                fencing_term: token.term,
                                fencing_index: token.index,
                                payload: Vec::new(),
                                deployment_id: deployment.id.clone(),
                                replica_index,
                                service_name: String::new(),
                                container_port: 0,
                                host_port: 0,
                            };
                            send_agent_command(&old_node.address, command).await
                                .is_ok_and(|result| result.success)
                        } else {
                            // Node lease expiry is the final fencing boundary for
                            // a dead Agent; no stale process can survive its parent.
                            true
                        };
                        old_generations_stopped &= stopped;
                        stopping.phase = if stopped { "stopped" } else { "failed" }.to_owned();
                        stopping.fencing_term = token.term;
                        stopping.fencing_index = token.index;
                        stopping.detail = if stopped {
                            "retired after healthy surge replacement".to_owned()
                        } else {
                            format!("retry:{now}:old generation stop failed")
                        };
                        let _ = self.persist(StateCommand::Observe(ObservedRecord::from(stopping))).await;
                    }

                    // Transfer the requested host port after the old generation is
                    // stopped; this prevents bind conflicts during the surge phase.
                    if deployment.host_port != 0 && replica_index == 0 && old_generations_stopped {
                        let Some(node) = node_by_id.get(healthy.node_id.as_str()) else { continue; };
                        let payload = serde_json::to_vec(&StartWorkload {
                                image: deployment.image.clone(),
                                command: deployment.command.clone(),
                                cpu_millis: deployment.cpu_millis,
                                memory_bytes: deployment.memory_bytes,
                                pids_max: default_pids(),
                                network_ip: Some(healthy.address.clone()),
                            }).unwrap_or_default();
                        let token = self.current_fence().unwrap_or(FencingToken {
                            term: healthy.fencing_term,
                            index: healthy.fencing_index,
                        });
                        let command = proto::ControlCommand {
                            command_id: format!("forward-{}-{}", healthy.workload_id, token.index),
                            workload_id: healthy.workload_id.clone(),
                            action: "forward".to_owned(),
                            fencing_term: token.term,
                            fencing_index: token.index,
                            payload,
                            deployment_id: deployment.id.clone(),
                            replica_index,
                            service_name: deployment.service_name.clone(),
                            container_port: deployment.container_port,
                            host_port: deployment.host_port,
                        };
                        let _ = send_agent_command(&node.address, command).await;
                    }
                    continue;
                }

                let current_events = generations.iter()
                    .filter(|event| event.workload_id == workload_id)
                    .collect::<Vec<_>>();
                if current_events.iter().any(|event| {
                    event.phase == "starting"
                        && node_by_id.contains_key(event.node_id.as_str())
                        && event.detail.strip_prefix("starting:")
                            .and_then(|value| value.split(':').next())
                            .and_then(|value| value.parse::<u64>().ok())
                            .is_some_and(|stamp| now.saturating_sub(stamp) < REPLICA_STARTING_GRACE_MS)
                }) {
                    // Image pulls and unpacking run in the Agent's orbit CLI child.
                    // Keep this grace period longer than the readiness deadline so
                    // a new leader cannot duplicate a valid, still-starting pull.
                    // After the grace expires, it fences/stops the prior attempt
                    // and retries instead of freezing for several minutes.
                    return;
                }
                if current_events.iter().any(|event| {
                    matches!(event.phase.as_str(), "failed" | "unhealthy")
                        && event.detail.strip_prefix("retry:")
                            .and_then(|value| value.split(':').next())
                            .and_then(|value| value.parse::<u64>().ok())
                            .is_some_and(|stamp| now.saturating_sub(stamp) < retry_delay_ms(replica_attempt(&event.detail)))
                }) {
                    return;
                }

                let older_active = generations.iter().any(|event| {
                    is_active_replica_phase(&event.phase) && event.workload_id != workload_id
                });
                if older_active && deployment.max_surge == 0 {
                    if deployment.max_unavailable == 0 {
                        return;
                    }
                    let Some(old) = generations.iter().find(|event| {
                        is_active_replica_phase(&event.phase) && event.workload_id != workload_id
                    }) else { return; };
                    let mut stopping = old.clone();
                    stopping.phase = "stopping".to_owned();
                    stopping.detail = format!("rollout-unavailable:{now}");
                    let token = match self.persist(StateCommand::Observe(ObservedRecord::from(stopping.clone()))).await {
                        Ok(token) => token,
                        Err(_) => return,
                    };
                    let stopped = if let Some(old_node) = node_by_id.get(old.node_id.as_str()) {
                        let stop = proto::ControlCommand {
                            command_id: format!("unavailable-stop-{}-{}", old.workload_id, token.index),
                            workload_id: old.workload_id.clone(),
                            action: "stop".to_owned(),
                            fencing_term: token.term,
                            fencing_index: token.index,
                            payload: Vec::new(),
                            deployment_id: deployment.id.clone(),
                            replica_index,
                            service_name: String::new(),
                            container_port: 0,
                            host_port: 0,
                        };
                        send_agent_command(&old_node.address, stop).await.is_ok_and(|result| result.success)
                    } else { true };
                    stopping.phase = if stopped { "stopped" } else { "failed" }.to_owned();
                    stopping.fencing_term = token.term;
                    stopping.fencing_index = token.index;
                    stopping.detail = format!("retry:{now}:max_surge=0 rollout step");
                    let _ = self.persist(StateCommand::Observe(ObservedRecord::from(stopping))).await;
                    return;
                }

                let request = Workload {
                    resources: ResourceVector {
                        cpu_millis: deployment.cpu_millis,
                        memory_bytes: deployment.memory_bytes,
                        disk_bytes: deployment.disk_bytes,
                    },
                    anti_affinity_key: Some(format!("{}-r{}", deployment.id, replica_index)),
                    priority: 0,
                };
                let placement = match choose_node(&request, &capacities, Strategy::Spread) {
                    Ok(placement) => placement,
                    Err(_) if older_active && deployment.max_unavailable > 0 => {
                        let Some(old) = generations.iter().find(|event| {
                            is_active_replica_phase(&event.phase) && event.workload_id != workload_id
                        }) else { return; };
                        let mut stopping = old.clone();
                        stopping.phase = "stopping".to_owned();
                        stopping.detail = format!("rollout-capacity:{now}");
                        let token = match self.persist(StateCommand::Observe(ObservedRecord::from(stopping.clone()))).await {
                            Ok(token) => token,
                            Err(_) => return,
                        };
                        let stopped = if let Some(old_node) = node_by_id.get(old.node_id.as_str()) {
                            let stop = proto::ControlCommand {
                                command_id: format!("capacity-stop-{}-{}", old.workload_id, token.index),
                                workload_id: old.workload_id.clone(),
                                action: "stop".to_owned(),
                                fencing_term: token.term,
                                fencing_index: token.index,
                                payload: Vec::new(),
                                deployment_id: deployment.id.clone(),
                                replica_index,
                                service_name: String::new(),
                                container_port: 0,
                                host_port: 0,
                            };
                            send_agent_command(&old_node.address, stop).await.is_ok_and(|result| result.success)
                        } else { true };
                        stopping.phase = if stopped { "stopped" } else { "failed" }.to_owned();
                        stopping.fencing_term = token.term;
                        stopping.fencing_index = token.index;
                        stopping.detail = format!("retry:{now}:1:released capacity for rollout");
                        let _ = self.persist(StateCommand::Observe(ObservedRecord::from(stopping))).await;
                        return;
                    }
                    Err(_) => return,
                };
                let Some(node) = live_nodes.iter().find(|node| node.node_id == placement.node_id) else { continue; };
                if let Some(capacity) = capacities.iter_mut().find(|capacity| capacity.id == placement.node_id) {
                    capacity.used = capacity.used.saturating_add(request.resources);
                }
                let Some(ip) = allocate_replica_ip(&mut used_ips) else { return; };
                let initial_host_port = if older_active || replica_index != 0 { 0 } else { deployment.host_port };
                let attempt = current_events.iter()
                    .map(|event| replica_attempt(&event.detail))
                    .max()
                    .unwrap_or(0)
                    .saturating_add(1);

                // A failed or unhealthy attempt may still own a process or the
                // singleton host-port forwarder on a previous node. Stop that
                // placement before moving the retry to another Agent.
                for old in current_events.iter().filter(|event| {
                    event.node_id.as_str() != node.node_id.as_str()
                        && matches!(event.phase.as_str(), "starting" | "running" | "unhealthy" | "failed" | "stopping")
                }) {
                    let Some(old_node) = node_by_id.get(old.node_id.as_str()) else {
                        // A node absent from the live set has lost its Agent; its
                        // lease monitor / parent-death fence owns process cleanup.
                        continue;
                    };
                    let mut stopping = (*old).clone();
                    stopping.phase = "stopping".to_owned();
                    stopping.detail = format!("retry-cleanup:{now}");
                    let stop_token = match self.persist(StateCommand::Observe(ObservedRecord::from(stopping.clone()))).await {
                        Ok(token) => token,
                        Err(_) => return,
                    };
                    let stop = proto::ControlCommand {
                        command_id: format!("retry-stop-{}-{}", old.workload_id, stop_token.index),
                        workload_id: old.workload_id.clone(),
                        action: "stop".to_owned(),
                        fencing_term: stop_token.term,
                        fencing_index: stop_token.index,
                        payload: Vec::new(),
                        deployment_id: deployment.id.clone(),
                        replica_index,
                        service_name: String::new(),
                        container_port: 0,
                        host_port: 0,
                    };
                    let (stopped, cleanup_detail) = match send_agent_command(&old_node.address, stop).await {
                        Ok(result) if result.success => (true, "previous placement stopped before retry".to_owned()),
                        Ok(result) => (false, format!("previous placement stop rejected: {}", result.detail)),
                        Err(error) => (false, format!("previous placement stop failed: {error}")),
                    };
                    stopping.phase = if stopped { "stopped" } else { "failed" }.to_owned();
                    stopping.fencing_term = stop_token.term;
                    stopping.fencing_index = stop_token.index;
                    stopping.detail = if stopped {
                        format!("retry-cleanup:{now}:{cleanup_detail}")
                    } else {
                        format!("retry:{now}:{attempt}:{cleanup_detail}")
                    };
                    let _ = self.persist(StateCommand::Observe(ObservedRecord::from(stopping))).await;
                    if !stopped {
                        return;
                    }
                }

                let starting = proto::AgentEvent {
                    node_id: node.node_id.clone(),
                    workload_id: workload_id.clone(),
                    phase: "starting".to_owned(),
                    fencing_term: 0,
                    fencing_index: 0,
                    detail: format!("starting:{now}:{attempt}"),
                    deployment_id: deployment.id.clone(),
                    replica_index,
                    address: ip.to_string(),
                };
                let token = match self.persist(StateCommand::Observe(ObservedRecord::from(starting.clone()))).await {
                    Ok(token) => token,
                    Err(_) => return,
                };
                let payload = match serde_json::to_vec(&StartWorkload {
                    image: deployment.image.clone(),
                    command: deployment.command.clone(),
                    cpu_millis: deployment.cpu_millis,
                    memory_bytes: deployment.memory_bytes,
                    pids_max: default_pids(),
                    network_ip: Some(ip.to_string()),
                }) {
                    Ok(payload) => payload,
                    Err(_) => continue,
                };
                let command = proto::ControlCommand {
                    command_id: format!("start-{}-{}-{}", deployment.id, replica_index, token.index),
                    workload_id: workload_id.clone(),
                    action: "start".to_owned(),
                    fencing_term: token.term,
                    fencing_index: token.index,
                    payload,
                    deployment_id: deployment.id.clone(),
                    replica_index,
                    service_name: deployment.service_name.clone(),
                    container_port: deployment.container_port,
                    host_port: initial_host_port,
                };
                let (mut agent, result) = match tokio::time::timeout(
                    Duration::from_secs(3),
                    connect_agent(&node.address),
                ).await {
                    Ok(Ok(mut client)) => {
                        let result = tokio::time::timeout(
                            Duration::from_secs(10),
                            client.execute(Request::new(command)),
                        ).await
                            .map_err(|_| Status::deadline_exceeded("node Agent execute RPC exceeded 10 seconds"))
                            .and_then(|result| result);
                        (Some(client), result)
                    }
                    Ok(Err(error)) => (None, Err(error)),
                    Err(_) => (None, Err(Status::deadline_exceeded("connection to node Agent exceeded 3 seconds"))),
                };
                let mut completed = starting;
                completed.fencing_term = token.term;
                completed.fencing_index = token.index;
                match result {
                    Ok(response) if response.get_ref().success => {
                        // Image pulls and unpacking happen inside the Agent's orbit
                        // CLI child before the application starts. A 15-second window
                        // can repeatedly kill a valid cold start while registry layers
                        // are still downloading. One absolute deadline bounds the whole
                        // phase without multiplying the per-RPC timeout on every retry.
                        let readiness_deadline = tokio::time::Instant::now() + REPLICA_READINESS_TIMEOUT;
                        let mut healthy = false;
                        if let Some(client) = agent.as_mut() {
                            while tokio::time::Instant::now() < readiness_deadline {
                                let inspection = tokio::time::timeout_at(
                                    readiness_deadline,
                                    client.inspect_workload(Request::new(proto::InspectWorkloadRequest {
                                        workload_id: workload_id.clone(),
                                    })),
                                ).await;
                                if let Ok(Ok(inspection)) = inspection
                                    && inspection.into_inner().state == "running"
                                    && tokio::time::timeout_at(
                                        readiness_deadline,
                                        probe_http(SocketAddr::from((ip, deployment.container_port as u16))),
                                    ).await.is_ok_and(|healthy| healthy)
                                {
                                    healthy = true;
                                    break;
                                }
                                if tokio::time::Instant::now() < readiness_deadline {
                                    tokio::time::sleep(Duration::from_millis(250)).await;
                                }
                            }
                        }
                        completed.phase = if healthy { "running" } else { "unhealthy" }.to_owned();
                        completed.detail = if healthy {
                            fingerprint.clone()
                        } else {
                            format!("retry:{now}:{attempt}:HTTP health probe did not become healthy within {} seconds", REPLICA_READINESS_TIMEOUT.as_secs())
                        };
                    }
                    Ok(response) => {
                        completed.phase = "failed".to_owned();
                        completed.detail = format!("retry:{now}:{attempt}:{}", response.into_inner().detail);
                    }
                    Err(error) => {
                        completed.phase = "failed".to_owned();
                        completed.detail = format!("retry:{now}:{attempt}:{error}");
                    }
                }
                let healthy = completed.phase == "running";
                if let Err(error) = self.persist(StateCommand::Observe(ObservedRecord::from(completed))).await {
                    eprintln!(
                        "orbit-api: could not commit readiness result for deployment {} replica {}: {}",
                        deployment.id,
                        replica_index,
                        error
                    );
                    return;
                }
                if !healthy || older_active {
                    // Break after one surge replacement; the next reconcile will
                    // health-check it and retire its previous generation.
                    return;
                }
            }
        }
    }
}

async fn connect_agent(
    address: &str,
) -> Result<proto::agent_client::AgentClient<Channel>, Status> {
    let endpoint = Endpoint::from_shared(address.to_owned())
        .map_err(|error| Status::invalid_argument(format!("invalid node agent endpoint {address}: {error}")))?
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(10));
    let channel = endpoint.connect().await
        .map_err(|error| Status::unavailable(format!("connect to node agent {address}: {error}")))?;
    Ok(proto::agent_client::AgentClient::new(channel))
}

async fn send_agent_command(
    address: &str,
    command: proto::ControlCommand,
) -> Result<proto::CommandResult, Status> {
    let mut client = connect_agent(address).await?;
    Ok(client.execute(Request::new(command)).await?.into_inner())
}

async fn probe_http(address: SocketAddr) -> bool {
    let probe = async {
        let mut stream = TcpStream::connect(address).await?;
        stream.write_all(b"GET / HTTP/1.0\r\nHost: orbit.internal\r\nConnection: close\r\n\r\n").await?;
        let mut response = [0_u8; 128];
        let length = stream.read(&mut response).await?;
        Ok::<bool, std::io::Error>(
            response[..length].starts_with(b"HTTP/1.1 2")
                || response[..length].starts_with(b"HTTP/1.0 2")
                || response[..length].starts_with(b"HTTP/1.1 3")
                || response[..length].starts_with(b"HTTP/1.0 3")
        )
    };
    tokio::time::timeout(Duration::from_secs(2), probe)
        .await
        .is_ok_and(|result| result.unwrap_or(false))
}

fn allocate_replica_ip(used: &mut std::collections::HashSet<Ipv4Addr>) -> Option<Ipv4Addr> {
    (2_u8..=254)
        .map(|last| Ipv4Addr::new(10, 88, 0, last))
        .find(|address| used.insert(*address))
}

async fn renew_agent_lease(
    address: &str,
    node_id: &str,
    fencing: FencingToken,
) -> Result<(), Status> {
    let endpoint = Endpoint::from_shared(address.to_owned())
        .map_err(|error| Status::invalid_argument(format!("invalid node agent endpoint: {error}")))?
        .connect_timeout(Duration::from_millis(500))
        .timeout(Duration::from_secs(2));
    let channel = endpoint.connect().await
        .map_err(|error| Status::unavailable(format!("connect to node agent: {error}")))?;
    let mut client = proto::agent_client::AgentClient::new(channel);
    let reply = client.renew_lease(Request::new(proto::AgentLeaseRenewal {
        node_id: node_id.to_owned(),
        fencing_term: fencing.term,
        fencing_index: fencing.index,
        lease_duration_ms: 15_000,
    })).await
        .map_err(|error| Status::unavailable(format!("renew node agent lease: {error}")))?
        .into_inner();
    if !reply.accepted {
        return Err(Status::failed_precondition(format!("node agent rejected lease: {}", reply.reason)));
    }
    Ok(())
}

fn validate_name(value: &str, description: &str) -> Result<(), Status> {
    if value.is_empty()
        || value.len() > 253
        || !value.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'/' | b':'))
    {
        return Err(Status::invalid_argument(format!("invalid {description}")));
    }
    Ok(())
}

fn unix_time_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis().min(u64::MAX as u128) as u64)
}

fn to_raft_append(request: proto::AppendEntriesRequest) -> Result<RaftAppendEntriesRequest, Status> {
    let mut entries = Vec::with_capacity(request.entries.len());
    for entry in request.entries {
        if crc32fast::hash(&entry.command) != entry.crc32 {
            return Err(Status::data_loss(format!("WAL entry {} CRC32 mismatch", entry.index)));
        }
        entries.push(orbit_consensus::WalRecord {
            term: entry.term,
            index: entry.index,
            payload: entry.command,
        });
    }
    Ok(RaftAppendEntriesRequest {
        term: request.term,
        leader_id: request.leader_id,
        previous_log_index: request.previous_log_index,
        previous_log_term: request.previous_log_term,
        entries,
        leader_commit: request.leader_commit,
    })
}

fn from_raft_append_response(response: orbit_consensus::AppendEntriesResponse) -> proto::AppendEntriesReply {
    proto::AppendEntriesReply {
        term: response.term,
        success: response.success,
        match_index: response.match_index,
        conflict_index: response.conflict_index,
        conflict_term: response.conflict_term,
    }
}

#[derive(Clone)]
pub struct ConsensusRpc {
    state: ApiState,
}

impl ConsensusRpc {
    pub fn new(state: ApiState) -> Self { Self { state } }
}

#[tonic::async_trait]
impl proto::consensus_server::Consensus for ConsensusRpc {
    async fn request_vote(
        &self,
        request: Request<proto::VoteRequest>,
    ) -> Result<Response<proto::VoteReply>, Status> {
        let request = request.into_inner();
        let mut raft = self.state.raft.lock()
            .map_err(|_| Status::internal("Raft mutex poisoned"))?;
        if request.pre_vote {
            let response = raft.handle_pre_vote_request(
                &PreVoteRequest {
                    prospective_term: request.term,
                    candidate_id: request.candidate_id,
                    last_log_index: request.last_log_index,
                    last_log_term: request.last_log_term,
                },
                unix_time_ms(),
            );
            return Ok(Response::new(proto::VoteReply {
                term: response.term,
                vote_granted: response.vote_granted,
            }));
        }
        let response = raft.handle_request_vote(
            &RequestVoteRequest {
                term: request.term,
                candidate_id: request.candidate_id,
                last_log_index: request.last_log_index,
                last_log_term: request.last_log_term,
            },
            unix_time_ms(),
        ).map_err(|error| Status::internal(format!("RequestVote: {error}")))?;
        Ok(Response::new(proto::VoteReply {
            term: response.term,
            vote_granted: response.vote_granted,
        }))
    }

    async fn append_entries(
        &self,
        request: Request<proto::AppendEntriesRequest>,
    ) -> Result<Response<proto::AppendEntriesReply>, Status> {
        let request = to_raft_append(request.into_inner())?;
        let response = {
            let mut raft = self.state.raft.lock()
                .map_err(|_| Status::internal("Raft mutex poisoned"))?;
            raft.handle_append_entries(&request, unix_time_ms())
                .map_err(|error| Status::internal(format!("AppendEntries: {error}")))?
        };
        self.state.refresh_applied_state()?;
        Ok(Response::new(from_raft_append_response(response)))
    }

    async fn install_snapshot(
        &self,
        request: Request<tonic::Streaming<proto::SnapshotChunk>>,
    ) -> Result<Response<proto::SnapshotReply>, Status> {
        let mut stream = request.into_inner();
        let mut accepted = false;
        let mut term = 0;
        let mut next_offset = 0;
        while let Some(chunk) = stream.message().await? {
            let mut raft = self.state.raft.lock()
                .map_err(|_| Status::internal("Raft mutex poisoned"))?;
            let response = raft.install_snapshot_chunk(
                &RaftInstallSnapshotRequest {
                    term: chunk.term,
                    leader_id: chunk.leader_id,
                    last_included_index: chunk.last_included_index,
                    last_included_term: chunk.last_included_term,
                    offset: chunk.offset,
                    total_length: chunk.total_length,
                    checksum: chunk.checksum,
                    data: chunk.data,
                    done: chunk.done,
                },
                unix_time_ms(),
            ).map_err(|error| Status::data_loss(format!("InstallSnapshot: {error}")))?;
            term = response.term;
            accepted = response.accepted;
            next_offset = response.next_offset;
            if !accepted { break; }
        }
        self.state.refresh_applied_state()?;
        Ok(Response::new(proto::SnapshotReply { term, accepted, next_offset }))
    }

    async fn read_index(
        &self,
        request: Request<proto::ReadIndexRequest>,
    ) -> Result<Response<proto::ReadIndexReply>, Status> {
        let request = request.into_inner();
        let index = self.state.read_index(request.minimum_index).await?;
        let raft = self.state.raft.lock()
            .map_err(|_| Status::internal("Raft mutex poisoned"))?;
        Ok(Response::new(proto::ReadIndexReply {
            term: raft.current_term(),
            read_index: index,
            linearizable: true,
        }))
    }
}

#[derive(Clone)]
pub struct ControlPlaneRpc {
    state: ApiState,
}

impl ControlPlaneRpc {
    pub fn new(state: ApiState) -> Self { Self { state } }
}

#[tonic::async_trait]
impl proto::control_plane_server::ControlPlane for ControlPlaneRpc {
    type WatchDesiredStateStream = BoxStream<proto::DesiredState>;
    type ReportObservedStateStream = BoxStream<proto::ControlCommand>;

    async fn register_node(
        &self,
        request: Request<proto::NodeRegistration>,
    ) -> Result<Response<proto::RegistrationReply>, Status> {
        let request = request.into_inner();
        validate_name(&request.node_id, "node ID")?;
        validate_name(&request.address, "node address")?;
        validate_name(&request.architecture, "architecture")?;
        if request.cpu_count == 0 || request.memory_bytes == 0 {
            return Err(Status::invalid_argument("node CPU and memory capacity must be positive"));
        }
        let fence = self.state.current_fence()?;
        let node_id = request.node_id;
        let agent_address = request.address;
        let node = NodeRecord {
            node_id: node_id.clone(),
            address: agent_address.clone(),
            architecture: request.architecture,
            cpu_count: request.cpu_count,
            memory_bytes: request.memory_bytes,
            disk_bytes: request.disk_bytes,
            sequence: 0,
            cpu_used_millis: 0,
            memory_used_bytes: 0,
            disk_used_bytes: 0,
            healthy: true,
            fencing: fence,
            last_seen_unix_ms: unix_time_ms(),
        };
        let committed = self.state.persist(StateCommand::RegisterNode(node)).await?;
        renew_agent_lease(&agent_address, &node_id, committed).await?;
        Ok(Response::new(proto::RegistrationReply {
            accepted: true,
            fencing_term: committed.term,
            reason: String::new(),
            fencing_index: committed.index,
        }))
    }

    async fn heartbeat(
        &self,
        request: Request<proto::NodeHeartbeat>,
    ) -> Result<Response<proto::HeartbeatReply>, Status> {
        let request = request.into_inner();
        let current = self.state.node(&request.node_id)?
            .ok_or_else(|| Status::not_found("node is not registered"))?;
        if request.sequence <= current.sequence {
            return Err(Status::failed_precondition("heartbeat sequence is not strictly increasing"));
        }
        let received = FencingToken { term: request.fencing_term, index: request.fencing_index };
        if received < current.fencing {
            return Err(Status::failed_precondition("heartbeat carries a stale fencing epoch"));
        }
        let node_id = request.node_id;
        let agent_address = current.address.clone();
        let node = NodeRecord {
            sequence: request.sequence,
            cpu_used_millis: request.cpu_used_millis,
            memory_used_bytes: request.memory_used_bytes,
            disk_used_bytes: request.disk_used_bytes,
            healthy: request.healthy,
            fencing: received,
            last_seen_unix_ms: unix_time_ms(),
            ..current
        };
        let committed = self.state.persist(StateCommand::Heartbeat(node)).await?;
        let revision = self.state.read_index(0).await?;
        renew_agent_lease(&agent_address, &node_id, committed).await?;
        Ok(Response::new(proto::HeartbeatReply {
            accepted: true,
            control_plane_revision: revision,
            fencing_term: committed.term,
            fencing_index: committed.index,
            reason: String::new(),
        }))
    }

    async fn list_replicas(
        &self,
        request: Request<proto::ListReplicasRequest>,
    ) -> Result<Response<proto::ReplicaList>, Status> {
        let request = request.into_inner();
        if !request.deployment_id.is_empty() {
            validate_name(&request.deployment_id, "deployment ID")?;
        }
        let revision = self.state.read_index(0).await?;
        let store = self.state.store.lock()
            .map_err(|_| Status::internal("cluster store mutex poisoned"))?;
        let replicas = if request.deployment_id.is_empty() {
            store.observations.keys()
                .filter_map(|key| key.split_once(':').map(|(deployment, _)| deployment.to_owned()))
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .flat_map(|deployment| store.replica_statuses(&deployment))
                .collect()
        } else {
            store.replica_statuses(&request.deployment_id)
        };
        Ok(Response::new(proto::ReplicaList { revision, replicas }))
    }

    async fn watch_desired_state(
        &self,
        request: Request<proto::AgentStreamRequest>,
    ) -> Result<Response<Self::WatchDesiredStateStream>, Status> {
        let request = request.into_inner();
        validate_name(&request.node_id, "node ID")?;
        let _ = self.state.read_index(request.last_seen_revision).await?;
        if self.state.node(&request.node_id)?.is_none() {
            return Err(Status::not_found("node is not registered"));
        }
        let mut updates = self.state.desired_updates.subscribe();
        let initial = {
            let store = self.state.store.lock()
                .map_err(|_| Status::internal("cluster store mutex poisoned"))?;
            store.desired_state()
        };
        let (sender, receiver) = mpsc::channel(16);
        sender.send(Ok(initial)).await
            .map_err(|_| Status::unavailable("desired-state subscriber closed"))?;
        tokio::spawn(async move {
            loop {
                match updates.recv().await {
                    Ok(snapshot) => {
                        if sender.send(Ok(snapshot)).await.is_err() { break; }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }

    async fn report_observed_state(
        &self,
        request: Request<tonic::Streaming<proto::AgentEvent>>,
    ) -> Result<Response<Self::ReportObservedStateStream>, Status> {
        let mut incoming = request.into_inner();
        let (sender, receiver) = mpsc::channel(16);
        let state = self.state.clone();
        tokio::spawn(async move {
            while let Ok(Some(event)) = incoming.message().await {
                if validate_name(&event.node_id, "node ID").is_err()
                    || validate_name(&event.workload_id, "workload ID").is_err()
                {
                    continue;
                }
                let received = FencingToken {
                    term: event.fencing_term,
                    index: event.fencing_index,
                };
                if received.term == 0 || received.index == 0 {
                    continue;
                }
                let workload = match state.deployment(&event.workload_id) {
                    Ok(Some(workload)) => workload,
                    _ => continue,
                };
                if received < workload.fencing {
                    continue;
                }
                let failed = event.phase.eq_ignore_ascii_case("failed");
                let committed = match state.persist(StateCommand::Observe(ObservedRecord::from(event.clone()))).await {
                    Ok(token) => token,
                    Err(_) => continue,
                };
                if failed {
                    let payload = match serde_json::to_vec(&StartWorkload {
                        image: workload.image,
                        command: default_command(),
                        cpu_millis: workload.cpu_millis,
                        memory_bytes: workload.memory_bytes,
                        pids_max: default_pids(),
                        network_ip: None,
                    }) {
                        Ok(payload) => payload,
                        Err(_) => continue,
                    };
                    let command = proto::ControlCommand {
                        command_id: format!("restart-{}-{}", event.workload_id, committed.index),
                        workload_id: event.workload_id,
                        action: "restart".to_owned(),
                        fencing_term: committed.term,
                        fencing_index: committed.index,
                        payload,
                        deployment_id: event.deployment_id,
                        replica_index: event.replica_index,
                        service_name: String::new(),
                        container_port: 0,
                        host_port: 0,
                    };
                    if sender.send(Ok(command)).await.is_err() { break; }
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}

#[derive(Clone)]
pub struct DeploymentRpc {
    state: ApiState,
}

impl DeploymentRpc {
    pub fn new(state: ApiState) -> Self { Self { state } }

    fn reply(revision: u64, workload: Option<WorkloadRecord>, reason: String) -> proto::DeploymentReply {
        proto::DeploymentReply {
            found: workload.is_some(),
            revision,
            workload: workload.map(|value| value.to_proto()),
            reason,
        }
    }
}

#[tonic::async_trait]
impl proto::deployment_service_server::DeploymentService for DeploymentRpc {
    async fn create_deployment(
        &self,
        request: Request<proto::CreateDeploymentRequest>,
    ) -> Result<Response<proto::DeploymentReply>, Status> {
        let workload = WorkloadRecord::from_proto(
            request.into_inner().workload.ok_or_else(|| Status::invalid_argument("workload is required"))?
        )?;
        if self.state.deployment(&workload.id)?.is_some() {
            return Err(Status::already_exists("deployment already exists"));
        }
        let token = self.state.persist(StateCommand::UpsertDeployment(workload.clone())).await?;
        let revision = self.state.read_index(0).await?;
        let mut value = workload;
        value.fencing = token;
        Ok(Response::new(Self::reply(revision, Some(value), String::new())))
    }

    async fn update_deployment(
        &self,
        request: Request<proto::UpdateDeploymentRequest>,
    ) -> Result<Response<proto::DeploymentReply>, Status> {
        let workload = WorkloadRecord::from_proto(
            request.into_inner().workload.ok_or_else(|| Status::invalid_argument("workload is required"))?
        )?;
        if self.state.deployment(&workload.id)?.is_none() {
            return Err(Status::not_found("deployment does not exist"));
        }
        let token = self.state.persist(StateCommand::UpsertDeployment(workload.clone())).await?;
        let revision = self.state.read_index(0).await?;
        let mut value = workload;
        value.fencing = token;
        Ok(Response::new(Self::reply(revision, Some(value), String::new())))
    }

    async fn delete_deployment(
        &self,
        request: Request<proto::DeleteDeploymentRequest>,
    ) -> Result<Response<proto::DeleteDeploymentReply>, Status> {
        let request = request.into_inner();
        validate_name(&request.workload_id, "workload ID")?;
        let _ = self.state.read_index(request.expected_revision).await?;
        if self.state.deployment(&request.workload_id)?.is_none() {
            return Err(Status::not_found("deployment does not exist"));
        }
        self.state.persist(StateCommand::DeleteDeployment(request.workload_id)).await?;
        let revision = self.state.read_index(0).await?;
        Ok(Response::new(proto::DeleteDeploymentReply {
            deleted: true,
            revision,
            reason: String::new(),
        }))
    }

    async fn get_deployment(
        &self,
        request: Request<proto::GetDeploymentRequest>,
    ) -> Result<Response<proto::DeploymentReply>, Status> {
        let request = request.into_inner();
        validate_name(&request.workload_id, "workload ID")?;
        let revision = if request.linearizable {
            self.state.read_index(0).await?
        } else {
            self.state.store.lock()
                .map_err(|_| Status::internal("cluster store mutex poisoned"))?
                .revision
        };
        Ok(Response::new(Self::reply(
            revision,
            self.state.deployment(&request.workload_id)?,
            String::new(),
        )))
    }

    async fn list_deployments(
        &self,
        request: Request<proto::ListDeploymentsRequest>,
    ) -> Result<Response<proto::DeploymentList>, Status> {
        let minimum = request.into_inner().minimum_revision;
        let revision = self.state.read_index(minimum).await?;
        Ok(Response::new(proto::DeploymentList {
            revision,
            workloads: self.state.deployments()?.iter().map(WorkloadRecord::to_proto).collect(),
        }))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StartWorkload {
    image: String,
    #[serde(default = "default_command")]
    command: Vec<String>,
    #[serde(default = "default_cpu")]
    cpu_millis: u64,
    #[serde(default = "default_memory")]
    memory_bytes: u64,
    #[serde(default = "default_pids")]
    pids_max: u64,
    #[serde(default)]
    network_ip: Option<String>,
}

fn default_command() -> Vec<String> { vec!["/bin/sh".to_owned()] }
fn default_cpu() -> u64 { 1000 }
fn default_memory() -> u64 { 256 * 1024 * 1024 }
fn default_pids() -> u64 { 128 }

#[derive(Default)]
struct AgentLeaseState {
    fencing: Option<FencingToken>,
    expires_at: Option<Instant>,
    fenced: bool,
}

#[derive(Clone)]
pub struct AgentRpc {
    node_id: String,
    store: Arc<Mutex<NodeStore>>,
    children: Arc<AsyncMutex<BTreeMap<String, Child>>>,
    tcp_forwarders: Arc<AsyncMutex<BTreeMap<String, tokio::task::JoinHandle<()>>>>,
    command_gate: Arc<AsyncMutex<()>>,
    lease: Arc<AsyncMutex<AgentLeaseState>>,
    logs: broadcast::Sender<proto::LogEntry>,
    orbit_binary: String,
}

impl AgentRpc {
    pub fn open(path: &Path) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let store = NodeStore::open(path)?;
        let (logs, _) = broadcast::channel(512);
        Ok(Self {
            node_id: std::env::var("ORBIT_NODE_ID").unwrap_or_else(|_| "orbit-agent".to_owned()),
            store: Arc::new(Mutex::new(store)),
            children: Arc::new(AsyncMutex::new(BTreeMap::new())),
            tcp_forwarders: Arc::new(AsyncMutex::new(BTreeMap::new())),
            command_gate: Arc::new(AsyncMutex::new(())),
            lease: Arc::new(AsyncMutex::new(AgentLeaseState::default())),
            logs,
            orbit_binary: std::env::var("ORBIT_CLI_BIN").unwrap_or_else(|_| "orbit".to_owned()),
        })
    }

    async fn terminate_all(&self) {
        let mut children = self.children.lock().await;
        for child in children.values_mut() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        children.clear();
        let mut forwarders = self.tcp_forwarders.lock().await;
        for (_, task) in std::mem::take(&mut *forwarders) {
            task.abort();
        }
    }

    pub fn start_lease_monitor(&self) {
        let children = self.children.clone();
        let tcp_forwarders = self.tcp_forwarders.clone();
        let lease = self.lease.clone();
        let command_gate = self.command_gate.clone();
        tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_millis(250));
            loop {
                timer.tick().await;
                let _command_guard = command_gate.lock().await;
                let expired = {
                    let mut state = lease.lock().await;
                    let expired = !state.fenced
                        && state.expires_at.is_some_and(|deadline| deadline <= Instant::now());
                    if expired {
                        state.fenced = true;
                        state.expires_at = None;
                    }
                    expired
                };
                if expired {
                    let mut active = children.lock().await;
                    for child in active.values_mut() {
                        let _ = child.kill().await;
                        let _ = child.wait().await;
                    }
                    active.clear();
                    let mut forwarders = tcp_forwarders.lock().await;
                    for (_, task) in std::mem::take(&mut *forwarders) {
                        task.abort();
                    }
                }
            }
        });
    }

    async fn apply_lease_renewal(
        &self,
        renewal: proto::AgentLeaseRenewal,
    ) -> Result<proto::AgentLeaseReply, Status> {
        let _command_guard = self.command_gate.lock().await;
        validate_name(&renewal.node_id, "node ID")?;
        if renewal.node_id != self.node_id {
            return Err(Status::failed_precondition("lease renewal targets a different node"));
        }
        let received = FencingToken {
            term: renewal.fencing_term,
            index: renewal.fencing_index,
        };
        if received.term == 0 || received.index == 0 {
            return Err(Status::invalid_argument("lease requires a committed non-zero fencing epoch"));
        }
        let duration = Duration::from_millis(u64::from(renewal.lease_duration_ms).clamp(1_000, 60_000));
        let now = Instant::now();
        let mut lease = self.lease.lock().await;
        let current = lease.fencing;
        let expired = lease.fenced || lease.expires_at.is_some_and(|deadline| deadline <= now);
        if current.is_some_and(|value| received < value) {
            return Err(Status::failed_precondition("lease renewal carries a stale fencing epoch"));
        }
        if expired && current.is_some_and(|value| received <= value) {
            return Err(Status::failed_precondition("expired lease requires a newer fencing epoch"));
        }
        let term_changed = current.is_some_and(|value| received.term > value.term);
        if expired || term_changed {
            lease.fenced = true;
            lease.expires_at = None;
            drop(lease);
            // Keep the child map locked while all stale processes are killed and
            // reaped. No new command can start before the new term is installed.
            self.terminate_all().await;
            lease = self.lease.lock().await;
        }
        lease.fencing = Some(received);
        lease.expires_at = Some(Instant::now() + duration);
        lease.fenced = false;
        Ok(proto::AgentLeaseReply {
            accepted: true,
            fencing_term: received.term,
            fencing_index: received.index,
            lease_expires_unix_ms: unix_time_ms().saturating_add(duration.as_millis().min(u64::MAX as u128) as u64),
            reason: String::new(),
        })
    }

    async fn terminate(&self, workload_id: &str) -> Result<(), Status> {
        if let Some(mut child) = self.children.lock().await.remove(workload_id) {
            child.kill().await.map_err(|error| Status::internal(format!("kill workload: {error}")))?;
            let _ = child.wait().await;
        }
        if let Some(task) = self.tcp_forwarders.lock().await.remove(workload_id) {
            task.abort();
        }
        Ok(())
    }

    async fn start_tcp_forwarder(
        &self,
        workload_id: &str,
        host_port: u16,
        target: SocketAddr,
    ) -> Result<(), Status> {
        if self.tcp_forwarders.lock().await.contains_key(workload_id) {
            return Ok(());
        }
        let listener = tokio::net::TcpListener::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, host_port))).await
            .map_err(|error| Status::unavailable(format!("bind host port {host_port}: {error}")))?;
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut incoming, _)) = listener.accept().await else { break; };
                tokio::spawn(async move {
                    if let Ok(mut outgoing) = TcpStream::connect(target).await {
                        let _ = tokio::io::copy_bidirectional(&mut incoming, &mut outgoing).await;
                    }
                });
            }
        });
        if let Some(previous) = self.tcp_forwarders.lock().await.insert(workload_id.to_owned(), task) {
            previous.abort();
        }
        Ok(())
    }

    async fn start(&self, workload_id: &str, specification: StartWorkload) -> Result<(), Status> {
        validate_name(&specification.image, "image reference")?;
        if specification.command.is_empty() || specification.cpu_millis == 0 || specification.memory_bytes == 0 || specification.pids_max == 0 {
            return Err(Status::invalid_argument("command and resource limits must be positive"));
        }
        self.terminate(workload_id).await?;
        let mut command = TokioCommand::new(&self.orbit_binary);
        command
            .arg("run")
            .arg("--cpu")
            .arg(format!("{}.{:03}", specification.cpu_millis / 1000, specification.cpu_millis % 1000))
            .arg("--memory")
            .arg(specification.memory_bytes.to_string())
            .arg("--pids")
            .arg(specification.pids_max.to_string());
        if let Some(address) = &specification.network_ip {
            address.parse::<Ipv4Addr>()
                .map_err(|error| Status::invalid_argument(format!("invalid replica IPv4 address: {error}")))?;
            command
                .arg("--network-ip").arg(address)
                .arg("--network-bridge").arg("orbit0")
                .arg("--network-gateway").arg("10.88.0.1")
                .arg("--network-prefix").arg("24");
        }
        // The Agent is the workload supervisor. If it dies abruptly, kill its
        // direct orbit-run child; runtime applies parent-death signalling to PID 1.
        use std::os::unix::process::CommandExt;
        // SAFETY: pre_exec performs only async-signal-safe libc calls before exec.
        unsafe {
            command.as_std_mut().pre_exec(|| {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::getppid() == 1 {
                    return Err(std::io::Error::from_raw_os_error(libc::ECHILD));
                }
                Ok(())
            });
        }
        let mut child = command
            .arg(&specification.image)
            .arg("--")
            .args(&specification.command)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| Status::unavailable(format!("launch orbit runtime: {error}")))?;

        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        self.children.lock().await.insert(workload_id.to_owned(), child);
        if let Some(stdout) = stdout {
            spawn_log_reader(workload_id.to_owned(), "stdout".to_owned(), stdout, self.logs.clone());
        }
        if let Some(stderr) = stderr {
            spawn_log_reader(workload_id.to_owned(), "stderr".to_owned(), stderr, self.logs.clone());
        }
        Ok(())
    }
}

fn spawn_log_reader<R>(
    workload_id: String,
    stream_name: String,
    reader: R,
    logs: broadcast::Sender<proto::LogEntry>,
)
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(reader).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let timestamp = unix_time_ms();
            if stream_name == "stderr" {
                eprintln!("orbit-agent: workload {workload_id}: {line}");
            }
            let line = format!("[{stream_name}] {line}").into_bytes();
            let _ = logs.send(proto::LogEntry {
                term: 0,
                index: timestamp,
                command: line.clone(),
                crc32: crc32fast::hash(&line),
                workload_id: workload_id.clone(),
                timestamp_unix_ms: timestamp,
            });
        }
    });
}

#[tonic::async_trait]
impl proto::agent_server::Agent for AgentRpc {
    type StreamLogsStream = BoxStream<proto::LogEntry>;

    async fn renew_lease(
        &self,
        request: Request<proto::AgentLeaseRenewal>,
    ) -> Result<Response<proto::AgentLeaseReply>, Status> {
        let reply = self.apply_lease_renewal(request.into_inner()).await?;
        Ok(Response::new(reply))
    }

    async fn execute(
        &self,
        request: Request<proto::ControlCommand>,
    ) -> Result<Response<proto::CommandResult>, Status> {
        let _command_guard = self.command_gate.lock().await;
        let command = request.into_inner();
        validate_name(&command.command_id, "command ID")?;
        validate_name(&command.workload_id, "workload ID")?;
        if command.fencing_term == 0 || command.fencing_index == 0 {
            return Err(Status::invalid_argument("a non-zero committed fencing epoch is required"));
        }
        let token = FencingToken {
            term: command.fencing_term,
            index: command.fencing_index,
        };
        let start_specification = match command.action.as_str() {
            "start" | "run" | "restart" => Some(
                serde_json::from_slice::<StartWorkload>(&command.payload)
                    .map_err(|error| Status::invalid_argument(format!("invalid workload payload: {error}")))?,
            ),
            "stop" | "kill" => None,
            "forward" => Some(
                serde_json::from_slice::<StartWorkload>(&command.payload)
                    .map_err(|error| Status::invalid_argument(format!("invalid forward payload: {error}")))?,
            ),
            action => return Err(Status::invalid_argument(format!("unsupported container action: {action}"))),
        };

        let (lease_fence, lease_expired) = {
            let mut lease = self.lease.lock().await;
            let expired = lease.fenced
                || lease.expires_at.is_none_or(|deadline| deadline <= Instant::now());
            if expired {
                lease.fenced = true;
                lease.expires_at = None;
            }
            (lease.fencing, expired)
        };
        if lease_expired {
            self.terminate_all().await;
            return Err(Status::failed_precondition("agent heartbeat lease expired; workloads were fenced"));
        }
        let current_lease = lease_fence
            .ok_or_else(|| Status::failed_precondition("agent has no active control-plane lease"))?;
        // The lease fences controller terms, not every same-term log index.
        // A heartbeat can commit after a valid workload command but reach this
        // Agent first. Same-term command ordering is enforced by the per-workload
        // durable fence below; rejecting a lower index here would drop a command
        // that was already committed by the current leader.
        if token.term < current_lease.term {
            return Err(Status::failed_precondition("command carries a stale control-plane term"));
        }

        if token.term > current_lease.term {
            let expiry = {
                let mut lease = self.lease.lock().await;
                let expiry = lease.expires_at;
                lease.fenced = true;
                lease.expires_at = None;
                expiry
            };
            // A higher Raft term means the old controller has been superseded.
            // Kill every local workload before adopting the new controller term.
            self.terminate_all().await;
            let mut lease = self.lease.lock().await;
            if expiry.is_none_or(|deadline| deadline <= Instant::now()) {
                lease.fenced = true;
                return Err(Status::failed_precondition("agent lease expired during term transition"));
            }
            lease.fencing = Some(token);
            lease.expires_at = expiry;
            lease.fenced = false;
        } else if token.index > current_lease.index {
            self.lease.lock().await.fencing = Some(token);
        }

        let existing = self.store.lock()
            .map_err(|_| Status::internal("agent store mutex poisoned"))?
            .current_fence(&command.workload_id)
            .map_err(|error| Status::internal(format!("read workload fence: {error}")))?;
        if existing.is_some_and(|current| token <= current) {
            return Err(Status::failed_precondition("workload command carries a stale or duplicate fence"));
        }
        if existing.is_some() && command.action != "forward" {
            // Terminate the previous generation before persisting the replacement
            // token, so no stale process can outlive its fencing lock. A forward
            // command advances the fence without replacing the healthy process.
            self.terminate(&command.workload_id).await?;
        }
        self.store.lock()
            .map_err(|_| Status::internal("agent store mutex poisoned"))?
            .apply_fence(&command.workload_id, token)
            .map_err(|error| Status::failed_precondition(format!("fencing rejected command: {error}")))?;

        let result = match command.action.as_str() {
            "start" | "run" | "restart" => {
                self.start(&command.workload_id, start_specification.clone().expect("validated start payload")).await
            }
            "stop" | "kill" => self.terminate(&command.workload_id).await,
            "forward" => {
                let specification = start_specification.as_ref().expect("validated forward payload");
                let address = specification.network_ip.as_deref()
                    .ok_or_else(|| Status::failed_precondition("forwarding requires a container IP"))?
                    .parse::<Ipv4Addr>()
                    .map_err(|error| Status::invalid_argument(format!("invalid container IP: {error}")))?;
                let port = u16::try_from(command.host_port)
                    .map_err(|_| Status::invalid_argument("host port is outside 1..65535"))?;
                let target_port = u16::try_from(command.container_port)
                    .map_err(|_| Status::invalid_argument("container port is outside 1..65535"))?;
                self.start_tcp_forwarder(
                    &command.workload_id,
                    port,
                    SocketAddr::from((address, target_port)),
                ).await
            }
            _ => unreachable!("action was validated above"),
        };
        if result.is_ok()
            && matches!(command.action.as_str(), "start" | "run" | "restart")
            && command.host_port != 0
        {
            let Some(specification) = start_specification.as_ref() else {
                return Err(Status::invalid_argument("host forwarding requires a start workload payload"));
            };
            let address = specification.network_ip.as_deref()
                .ok_or_else(|| Status::failed_precondition("host forwarding requires a configured container IP"))?
                .parse::<Ipv4Addr>()
                .map_err(|error| Status::invalid_argument(format!("invalid container IP: {error}")))?;
            let port = u16::try_from(command.host_port)
                .map_err(|_| Status::invalid_argument("host port is outside 1..65535"))?;
            let target_port = u16::try_from(command.container_port)
                .map_err(|_| Status::invalid_argument("container port is outside 1..65535"))?;
            self.start_tcp_forwarder(
                &command.workload_id,
                port,
                SocketAddr::from((address, target_port)),
            ).await?;
        }
        match result {
            Ok(()) => Ok(Response::new(proto::CommandResult {
                command_id: command.command_id,
                success: true,
                detail: "active lease and committed fencing epoch accepted; runtime action completed".to_owned(),
            })),
            Err(error) => Ok(Response::new(proto::CommandResult {
                command_id: command.command_id,
                success: false,
                detail: error.to_string(),
            })),
        }
    }

    async fn inspect_workload(
        &self,
        request: Request<proto::InspectWorkloadRequest>,
    ) -> Result<Response<proto::WorkloadInspection>, Status> {
        let workload_id = request.into_inner().workload_id;
        validate_name(&workload_id, "workload ID")?;
        let mut children = self.children.lock().await;
        let Some(child) = children.get_mut(&workload_id) else {
            return Ok(Response::new(proto::WorkloadInspection {
                workload_id,
                state: "stopped".to_owned(),
                pid: 0,
                exit_code: 0,
            }));
        };
        let pid = child.id().and_then(|value| i32::try_from(value).ok()).unwrap_or(0);
        match child.try_wait() {
            Ok(None) => Ok(Response::new(proto::WorkloadInspection {
                workload_id,
                state: "running".to_owned(),
                pid,
                exit_code: 0,
            })),
            Ok(Some(status)) => {
                let exit_code = status.code().unwrap_or(-1);
                children.remove(&workload_id);
                Ok(Response::new(proto::WorkloadInspection {
                    workload_id,
                    state: "exited".to_owned(),
                    pid,
                    exit_code,
                }))
            }
            Err(error) => Err(Status::internal(format!("inspect workload process: {error}"))),
        }
    }

    async fn stream_logs(
        &self,
        request: Request<proto::LogRequest>,
    ) -> Result<Response<Self::StreamLogsStream>, Status> {
        let request = request.into_inner();
        validate_name(&request.workload_id, "workload ID")?;
        let mut logs = self.logs.subscribe();
        let workload_id = request.workload_id;
        let since_unix_ms = request.since_unix_ms;
        let (sender, receiver) = mpsc::channel(32);
        tokio::spawn(async move {
            loop {
                match logs.recv().await {
                    Ok(entry) if entry.workload_id == workload_id && entry.timestamp_unix_ms >= since_unix_ms => {
                        if sender.send(Ok(entry)).await.is_err() { break; }
                    }
                    Ok(_) => continue,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}

#[derive(Clone)]
pub struct TelemetryRpc {
    state: ApiState,
}

impl TelemetryRpc {
    pub fn new(state: ApiState) -> Self { Self { state } }
}

#[tonic::async_trait]
impl proto::telemetry_server::Telemetry for TelemetryRpc {
    type StreamTelemetryStream = BoxStream<proto::NodeTelemetry>;

    async fn stream_telemetry(
        &self,
        request: Request<proto::TelemetryRequest>,
    ) -> Result<Response<Self::StreamTelemetryStream>, Status> {
        let request = request.into_inner();
        if !request.node_id.is_empty() {
            validate_name(&request.node_id, "node ID")?;
        }
        let interval = request.interval_ms.clamp(100, 30_000);
        let state = self.state.clone();
        let (sender, receiver) = mpsc::channel(32);
        tokio::spawn(async move {
            let mut timer = tokio::time::interval(std::time::Duration::from_millis(u64::from(interval)));
            loop {
                timer.tick().await;
                let nodes = match state.nodes() {
                    Ok(nodes) => nodes,
                    Err(_) => break,
                };
                for node in nodes {
                    if !request.node_id.is_empty() && node.node_id != request.node_id { continue; }
                    let telemetry = proto::NodeTelemetry {
                        node_id: node.node_id,
                        timestamp_unix_ms: node.last_seen_unix_ms,
                        cpu_used_millis: node.cpu_used_millis,
                        memory_used_bytes: node.memory_used_bytes,
                        disk_used_bytes: node.disk_used_bytes,
                        network_rtt_micros: 0,
                        healthy: node.healthy,
                    };
                    if sender.send(Ok(telemetry)).await.is_err() { return; }
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}

pub async fn serve_agent_grpc(
    address: std::net::SocketAddr,
    state_path: &Path,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let agent = AgentRpc::open(state_path)?;
    agent.start_lease_monitor();
    tonic::transport::Server::builder()
        .add_service(proto::agent_server::AgentServer::new(agent))
        .serve(address)
        .await?;
    Ok(())
}

pub async fn serve_grpc(
    address: std::net::SocketAddr,
    state: ApiState,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    state.start_driver();
    tonic::transport::Server::builder()
        .add_service(proto::consensus_server::ConsensusServer::new(ConsensusRpc::new(state.clone())))
        .add_service(proto::control_plane_server::ControlPlaneServer::new(ControlPlaneRpc::new(state.clone())))
        .add_service(proto::deployment_service_server::DeploymentServiceServer::new(DeploymentRpc::new(state.clone())))
        .add_service(proto::telemetry_server::TelemetryServer::new(TelemetryRpc::new(state)))
        .serve(address)
        .await?;
    Ok(())
}

#[cfg(test)]
mod agent_lease_tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::UNIX_EPOCH;

    fn temporary_state(name: &str) -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "orbit-agent-{name}-{}-{nonce:x}",
            std::process::id()
        ));
        fs::create_dir_all(&root).expect("create agent state directory");
        root.join("agent.sqlite")
    }

    async fn add_sleep_child(agent: &AgentRpc, workload_id: &str) {
        let child = TokioCommand::new("sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .expect("spawn managed test workload");
        agent.children.lock().await.insert(workload_id.to_owned(), child);
    }

    #[tokio::test]
    async fn expired_lease_kills_all_managed_workloads_and_rejects_same_epoch() {
        let database = temporary_state("lease-expiry");
        let agent = AgentRpc::open(&database).expect("open agent");
        agent.start_lease_monitor();
        add_sleep_child(&agent, "workload-a").await;
        add_sleep_child(&agent, "workload-b").await;

        let token = FencingToken { term: 4, index: 12 };
        let renewal = proto::AgentLeaseRenewal {
            node_id: agent.node_id.clone(),
            fencing_term: token.term,
            fencing_index: token.index,
            lease_duration_ms: 1_000,
        };
        let accepted = agent.apply_lease_renewal(renewal.clone()).await.expect("initial lease");
        assert!(accepted.accepted);
        assert_eq!(agent.children.lock().await.len(), 2);

        tokio::time::sleep(Duration::from_millis(1_600)).await;
        assert!(agent.children.lock().await.is_empty(), "lease expiry must kill and reap every child");

        let renewed = agent.apply_lease_renewal(renewal).await;
        assert!(renewed.is_err(), "an expired lease must require a newer committed epoch");
        let lease = agent.lease.lock().await;
        assert!(lease.fenced);
        assert!(lease.expires_at.is_none());
        drop(lease);
        drop(agent);
        let _ = fs::remove_file(&database);
        if let Some(parent) = database.parent() {
            let _ = fs::remove_dir_all(parent);
        }
    }

    #[tokio::test]
    async fn higher_workload_fence_reaps_old_process_before_accepting_command() {
        let database = temporary_state("workload-fence");
        let agent = AgentRpc::open(&database).expect("open agent");
        // The latest heartbeat can have a higher log index than a command
        // already committed by the same Raft term. The lease protects the term;
        // the per-workload fence protects command order.
        let lease = FencingToken { term: 3, index: 30 };
        let initial = FencingToken { term: 3, index: 20 };
        agent.apply_lease_renewal(proto::AgentLeaseRenewal {
            node_id: agent.node_id.clone(),
            fencing_term: lease.term,
            fencing_index: lease.index,
            lease_duration_ms: 15_000,
        }).await.expect("initial lease");
        agent.store.lock().expect("agent store lock")
            .apply_fence("api", initial)
            .expect("persist original workload fence");
        add_sleep_child(&agent, "api").await;

        let command = proto::ControlCommand {
            command_id: "stop-api-generation-21".to_owned(),
            workload_id: "api".to_owned(),
            action: "stop".to_owned(),
            fencing_term: 3,
            fencing_index: 21,
            payload: Vec::new(),
            deployment_id: "api".to_owned(),
            replica_index: 0,
            service_name: String::new(),
            container_port: 0,
            host_port: 0,
        };
        let result = <AgentRpc as proto::agent_server::Agent>::execute(
            &agent,
            Request::new(command),
        ).await.expect("execute newer-fenced stop").into_inner();
        assert!(result.success, "new generation command must succeed: {}", result.detail);
        assert!(agent.children.lock().await.is_empty(), "old process must be gone before newer fence takes effect");
        assert_eq!(
            agent.store.lock().expect("agent store lock").current_fence("api").expect("read fence"),
            Some(FencingToken { term: 3, index: 21 })
        );

        let stale = proto::ControlCommand {
            command_id: "stale-api-generation-20".to_owned(),
            workload_id: "api".to_owned(),
            action: "stop".to_owned(),
            fencing_term: 3,
            fencing_index: 20,
            payload: Vec::new(),
            deployment_id: "api".to_owned(),
            replica_index: 0,
            service_name: String::new(),
            container_port: 0,
            host_port: 0,
        };
        let rejected = <AgentRpc as proto::agent_server::Agent>::execute(
            &agent,
            Request::new(stale),
        ).await.expect_err("stale workload command must be rejected");
        assert_eq!(rejected.code(), tonic::Code::FailedPrecondition);
        drop(agent);
        let _ = fs::remove_file(&database);
        if let Some(parent) = database.parent() {
            let _ = fs::remove_dir_all(parent);
        }
    }
}
