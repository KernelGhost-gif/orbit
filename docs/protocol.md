# ORBIT protocol notes

## Node identity and revisions

Every node registration supplies a stable node ID, network endpoint, architecture, CPU count, RAM and disk capacity. Production identity must be cryptographically authenticated; the current schema does not define a PKI or credential rotation protocol.

Desired state is revisioned by committed Raft log index and monotonically increases. Agents register their node ID, advertised Agent gRPC endpoint, architecture and resource capacity. The control plane records registration, heartbeats, desired workload specifications and observed events as Raft-proposed state commands before returning success. Agents can open a WatchDesiredState stream from a last-seen revision; observed state is sent as a client stream and restart commands are returned on the server stream.

The control-plane process serves generated tonic Consensus, ControlPlane, DeploymentService and Telemetry APIs. A separate orbit-agent process serves Agent RPCs (lease renewal, command execution and log streaming). The CLI uses these generated clients for node registration, cluster status, deployment CRUD, service listing and log tailing.

## Fencing

A resource mutation carries a lexicographically ordered pair: Raft term, then log index. Agents persist the highest accepted pair before applying a command. Lower or equal pairs are rejected. A higher Raft term kills and reaps all locally managed workloads before the new term is adopted; an advancing per-workload token stops the previous process before its local SQLite fence is persisted. Each agent renews a bounded lease after control-plane registration and on every heartbeat. Lease expiry fences the agent and kills/reaps all managed children; an expired lease requires a newer committed epoch. A local database check is necessary but not sufficient: volume backends must enforce fencing at the storage boundary to protect against a dead or partitioned process retaining an open file descriptor.

## WAL frame

All integer fields are little-endian. A record consists of a 4-byte ORBW magic, 8-byte term, 8-byte index, 4-byte payload length, 4-byte CRC32 of payload, followed by the payload. Current implementation caps records at 16 MiB. A short final header or payload is treated as a torn tail and truncated; a complete checksum mismatch is a hard corruption error.

## RPC contract

proto/orbit.proto is compiled at build time using vendored protoc and tonic-prost. The generated service clients/servers cover:
- Consensus: PreVote/RequestVote, AppendEntries, streaming InstallSnapshot and ReadIndex.
- ControlPlane: RegisterNode, Heartbeat, WatchDesiredState and bidirectional ReportObservedState.
- DeploymentService: Create, Update, Delete, Get and List.
- Agent: RenewLease, Execute and workload-scoped StreamLogs.
- Telemetry: streaming node resource metrics.

Raft membership is currently fixed to an odd set of node IDs and gRPC endpoints supplied through ORBIT_RAFT_PEERS before process startup. The three-process test verifies committed desired-state replication and leader failover after SIGKILL; it does not test dynamic membership changes or actual replica rescheduling.

The current transport is gRPC without a completed bearer-token/mTLS identity layer. HTTP/WebSocket authentication and live dashboard integration are separate remaining work.
