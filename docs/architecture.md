# ORBIT architecture

## Current implementation boundary

ORBIT is an experimental Linux-native runtime and orchestration research project, not a production replacement for Docker or Kubernetes. CI verifies the OCI container launch path, bridge/veth networking, service DNS and port forwarding, persistent Raft replication/read/snapshot recovery, generated tonic services, fixed-membership remote peer transport, agent lease/fencing, and three-process leader failover. This does not establish dynamic Raft membership, workload scheduling/failover, multi-host VXLAN traffic, persistent-volume fencing, or a complete malicious-workload escape boundary.

## Process and trust boundaries

The verified process split has four roles:

1. The unprivileged API/control-plane process exposes HTTP and generated tonic Consensus, ControlPlane, DeploymentService and Telemetry services. Configured Raft peers communicate through the tonic Consensus client.
2. A standalone node-agent process exposes the Agent gRPC service, registers its advertised endpoint, and renews a bounded lease using resource-sampled heartbeats.
3. Agent command handling owns child processes, persists fencing epochs in SQLite, and kills/reaps workloads when the lease expires or the control-plane term advances.
4. A single-threaded re-exec helper starts as a fresh executable image and performs namespace, mount, cgroup, minimal-capability and seccomp setup before execve of the workload.

The re-exec design is required because allocator, libc and runtime locks may be held by other threads at fork time. The CLI uses safe process spawning to re-exec its own executable into the hidden `__orbit-init` entry point. That fresh single-threaded helper calls `clone(2)` with the required namespaces, receives a child READY notification, installs UID/GID maps, applies the `setgroups` policy, attaches the stopped child to a cgroup v2 leaf, and sends GO over a separate pipe. A privileged rootful parent maps IDs 0–65,535 and leaves supplementary groups enabled; an unprivileged parent currently maps only its own UID/GID and writes `setgroups=deny`. The latter is a constrained fallback, not full rootless OCI compatibility; subordinate-ID allocation and `newuidmap`/`newgidmap` integration remain open work. The child does not continue until the parent has completed those operations. The helper owns signal forwarding and waitpid reaping; the namespace init process reaps workload descendants.

## Kernel isolation primitives

- orbit-namespaces provides the namespace flag set and uid/gid map writer.
- orbit-cgroups writes cpu.max, memory.max, memory.swap.max and pids.max and exposes process attachment.
- orbit-filesystem provides private mount propagation, OverlayFS mount validation, proc/sys mount helpers, and pivot-root detachment.
- orbit-runtime builds an architecture-gated seccomp-BPF deny filter, retains only namespace-scoped `CAP_CHOWN`, `CAP_SETGID`, and `CAP_SETUID`, drops all other capability bounding-set entries, closes inherited descriptors, forwards signals, and reaps exited children. It sets `ip_unprivileged_port_start=0` only inside the container network namespace so non-root services can bind port 80 without `CAP_NET_BIND_SERVICE`.

These functions require Linux and the corresponding kernel configuration/privileges. The `orbit run` CLI calls them through the re-exec helper. The three retained capabilities apply only inside the container's user namespace and allow image-owned files to be corrected and worker IDs to be adopted; workload processes that switch to a non-root UID lose their effective capabilities. The network sysctl is private to each container network namespace. The sysfs tree is recursively made read-only with `mount_setattr(AT_RECURSIVE)`; the seccomp filter is a deny-list baseline, not a complete allow-list, and must not be treated as sufficient hostile-workload isolation by itself.

## Image layers and filesystem safety

orbit-image pulls Docker Hub OCI/Docker manifests and compressed layer blobs over authenticated HTTPS, verifies SHA-256 digests, applies OCI whiteouts, and extracts files while checking every parent component and symlink target remains beneath the private rootfs. This implementation canonicalizes paths while extracting into a user-owned private staging directory; it is not a substitute for a kernel-enforced openat2-based extractor against a concurrent local attacker. The image cache is atomically renamed into place only after all layers have been applied.

## Networking

orbit-network issues raw NETLINK_ROUTE operations for bridge, veth, link state/master/namespace move, IPv4 address, default route, link deletion and VXLAN device creation. The runtime attaches a veth to the container namespace before releasing the init child and removes the host peer on teardown. The service DNS registry serves UDP/TCP A records with correct NODATA behavior for unsupported RR types, while async TCP/UDP forwarders expose host ports. Privileged CI exchanges real packets between two network namespaces and two Alpine containers. Cross-node VXLAN routing, remote IPAM consistency, and a production live service registry/transport remain unverified.

## Consensus and durability

The WAL frame is magic[4] | term[u64 LE] | index[u64 LE] | length[u32 LE] | crc32[u32 LE] | payload. Each append writes the frame and calls sync_data. Recovery truncates incomplete tail headers/payloads and rejects a complete record with a bad CRC or non-monotonic sequence.

orbit-consensus provides persistent PreVote and RequestVote transitions, AppendEntries replication, conflict-term/first-index backtracking, current-term majority commit, a drainable committed-entry apply queue, ReadIndex after same-term heartbeat quorum, checksummed hard state, chunked InstallSnapshot, atomic snapshots, WAL compaction, and committed `(term,index)` fencing epochs. orbit-api runs the generated tonic Consensus service and drives configured peer channels for elections, replication, snapshots and ReadIndex. Membership is fixed to an odd voter set supplied through `ORBIT_RAFT_PEERS`; there is no dynamic joint-consensus membership change. State-changing node and deployment RPCs are acknowledged only after a majority commit. CI runs the 50-seed deterministic fault harness, WAL and leader SIGKILL recovery, and a real three-process API test that kills the leader and verifies B/C re-election and committed-state convergence.

## Scheduling and reconciliation

The scheduler filters unhealthy or infeasible nodes, applies anti-affinity keys, and scores bin-pack or spread placements with CPU, memory, disk, latency, and priority. The control-plane reconciler consumes committed desired state, selects healthy nodes, dispatches start/stop commands to standalone Agents, records observed generations, applies HTTP readiness checks, and handles retry and rolling-replacement state. The privileged three-node/six-replica test exercises initial readiness, max-surge/max-unavailable rollout and recovery after node SIGKILL; CI is being used to validate the full sequence. Leader changes are expected, so clients and test probes must follow the current leader for linearizable reads.

## API and dashboard

The API crate exposes health/metrics HTTP endpoints and generated tonic servers for consensus, node registration/heartbeats, desired/observed state streams, deployment CRUD, telemetry, Agent commands, lease renewal and workload logs. The standalone `orbit-agent` binary sends resource-sampled heartbeats and renews its bounded lease; the server fences local processes on lease expiry and enforces per-workload stale-token rejection. The CLI uses generated gRPC clients for cluster status, node registration, deployment CRUD, service listing and log tailing. The dashboard still displays demonstration topology data; bearer/mTLS authentication and live authenticated telemetry/UI deployment operations are Gap 6 work.

## Durability and concurrency requirements

Persisted fencing comparisons use (term,index) lexicographic ordering. Raft-derived epochs are assigned to committed node/deployment mutations; the agent renews a bounded lease and persists the latest accepted workload token in SQLite WAL mode with synchronous=FULL. A new workload generation kills and reaps the previous process before advancing its local fence. The RPC transport is not yet mutually authenticated, static voter membership requires operator-managed bootstrap, and volume backends do not yet enforce fencing at the storage boundary.
