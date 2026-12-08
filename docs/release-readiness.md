# Release readiness

## Verified by automated CI gates

- Core identifier, resource and container state validation.
- Namespace flag composition and uid/gid map formatting against a temporary proc-like tree.
- Overlay path preconditions and host-root rejection.
- OCI path traversal rejection and whiteout classification.
- Seccomp architecture gate construction (filter installation is not invoked by tests).
- Raw NETLINK_ROUTE bridge/veth/address/route operations, interface movement/configuration, IPv4 IPAM and idempotent link cleanup.
- Privileged two-namespace packet exchange, UDP/TCP service DNS, cross-namespace TCP/UDP, and host TCP/UDP forwarding.
- Privileged real Alpine launch with PID/proc isolation, pivot-root host-path exclusion, cgroup CPU/memory/swap/PID enforcement, read-only sysfs/proc probes, and seccomp-denied mount.
- WAL durable append, atomic suffix truncation/prefix compaction, torn-tail recovery and crash-safe snapshots.
- Three-node Raft PreVote/election, AppendEntries replication, conflict backtracking, commit/apply queue, ReadIndex quorum and fencing epochs.
- 50 seeded deterministic Raft chaos runs, interrupted WAL replacement SIGKILL, single-node durable-log SIGKILL recovery, and real three-node leader SIGKILL followed by B/C quorum re-election and state convergence.
- Generated tonic clients and servers for Consensus, ControlPlane, DeploymentService, Agent and Telemetry.
- Three independent API control-plane processes with separate state directories: committed deployment via gRPC, leader SIGKILL, surviving-quorum re-election and leader/follower state verification.
- Node registration and resource-sampled heartbeats, standalone Agent gRPC server, bounded lease renewal, lease-expiry child reaping and per-workload stale-fence rejection.
- Real gRPC CLI paths for cluster status, node registration, deployment create/list and workload log streaming.
- SQLite fencing token persistence and stale-token rejection.
- Scheduler spread placement and anti-affinity selection.
- Cross-crate integration of persistence, image policy, IPAM and scheduling.

## Not verified

- Full malicious-workload escape certification, seccomp allow-list isolation, signal-forwarding stress under sustained process storms, and descriptor-leak stress.
- Cross-node VXLAN tunnel traffic and a production cluster-wide DNS/IPAM registry.
- Dynamic Raft membership changes; voter IDs and peer addresses are fixed by the operator through ORBIT_RAFT_PEERS at process startup.
- A control-plane-aware scheduler/reconciler that places and executes replicas on agents, automatic rescheduling, restart backoff, active HTTP/TCP/exec probes, rolling deployment budgets, persistent volume attachment and live migration.
- The six-replica/three-node workload failover scenario with six actually running containers, two replicas rescheduled after a node SIGKILL, and DNS/HTTP health recovery. The current three-process gate verifies replicated desired-state persistence and leader re-election, not actual replica execution.
- Bearer-token/mTLS authentication, node identity credentials, TLS certificate rotation, and authenticated live dashboard telemetry/deployment operations.
- Cross-node VXLAN traffic, multi-node DNS/IPAM consistency and storage-level fencing for persistent volumes.
- Full malicious-workload escape certification, seccomp allow-list isolation, sustained process-storm/signal tests and descriptor-leak stress.
- ARM64 musl target builds and hardware ARM64 runtime behavior under adversarial workloads. Current architecture CI builds x86_64-musl and native AArch64 GNU.

## Release policy

A green workspace build is a code-quality gate only. It is not evidence that an untrusted workload is safely isolated or that a cluster remains linearizable under partition. Do not publish binaries as production-ready until every unverified gate has a reproducible test and independent review.
