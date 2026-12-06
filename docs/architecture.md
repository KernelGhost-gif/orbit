# ORBIT architecture

## Current implementation boundary

ORBIT is an experimental Linux-native runtime and orchestration research project, not a production replacement for Docker or Kubernetes. CI now verifies the OCI container launch path, bridge/veth networking, service DNS and port forwarding, and the persistent Raft replication/read/snapshot engine. This does not establish multi-host VXLAN routing, remote Raft transport, production orchestration, or persistent-volume failover.

## Process and trust boundaries

The intended runtime has three process roles:

1. The unprivileged API/control plane accepts declarative workload state and emits versioned commands.
2. A privileged node supervisor performs kernel operations. Tokio worker threads must never call fork and then run Rust code in the child.
3. A single-threaded re-exec helper starts as a fresh executable image and performs namespace, mount, cgroup, capability and seccomp setup before execve of the workload.

The re-exec design is required because allocator, libc and runtime locks may be held by other threads at fork time. The CLI uses safe process spawning to re-exec its own executable into the hidden `__orbit-init` entry point. That fresh single-threaded helper calls `clone(2)` with the required namespaces, receives a child READY notification, writes setgroups/uid_map/gid_map, attaches the stopped child to a cgroup v2 leaf, and sends GO over a separate pipe. The child does not continue until the parent has completed those operations. The helper owns signal forwarding and waitpid reaping; the namespace init process reaps workload descendants.

## Kernel isolation primitives

- orbit-namespaces provides the namespace flag set and uid/gid map writer.
- orbit-cgroups writes cpu.max, memory.max, memory.swap.max and pids.max and exposes process attachment.
- orbit-filesystem provides private mount propagation, OverlayFS mount validation, proc/sys mount helpers, and pivot-root detachment.
- orbit-runtime builds an architecture-gated seccomp-BPF deny filter, drops capabilities, closes inherited descriptors, forwards signals, and reaps exited children.

These functions require Linux and the corresponding kernel configuration/privileges. The `orbit run` CLI calls them through the re-exec helper. The sysfs tree is recursively made read-only with `mount_setattr(AT_RECURSIVE)`; the seccomp filter is a deny-list baseline, not a complete allow-list, and must not be treated as sufficient hostile-workload isolation by itself.

## Image layers and filesystem safety

orbit-image pulls Docker Hub OCI/Docker manifests and compressed layer blobs over authenticated HTTPS, verifies SHA-256 digests, applies OCI whiteouts, and extracts files while checking every parent component and symlink target remains beneath the private rootfs. This implementation canonicalizes paths while extracting into a user-owned private staging directory; it is not a substitute for a kernel-enforced openat2-based extractor against a concurrent local attacker. The image cache is atomically renamed into place only after all layers have been applied.

## Networking

orbit-network issues raw NETLINK_ROUTE operations for bridge, veth, link state/master/namespace move, IPv4 address, default route, link deletion and VXLAN device creation. The runtime attaches a veth to the container namespace before releasing the init child and removes the host peer on teardown. The service DNS registry serves UDP/TCP A records with correct NODATA behavior for unsupported RR types, while async TCP/UDP forwarders expose host ports. Privileged CI exchanges real packets between two network namespaces and two Alpine containers. Cross-node VXLAN routing, remote IPAM consistency, and a production live service registry/transport remain unverified.

## Consensus and durability

The WAL frame is magic[4] | term[u64 LE] | index[u64 LE] | length[u32 LE] | crc32[u32 LE] | payload. Each append writes the frame and calls sync_data. Recovery truncates incomplete tail headers/payloads and rejects a complete record with a bad CRC or non-monotonic sequence.

orbit-consensus now provides persistent PreVote and RequestVote transitions, AppendEntries replication, conflict-term/first-index backtracking, current-term majority commit, an exactly-once drainable committed-entry apply queue, linearizable ReadIndex after current-term commit and heartbeat quorum, checksummed atomic hard state, chunked InstallSnapshot, atomic snapshots, WAL suffix truncation/prefix compaction, and committed `(term,index)` fencing epochs. Membership is fixed to an odd voter set; dynamic membership and a remote transport are not implemented. CI runs 50 deterministic three-node fault seeds, interrupted WAL replacement, single-node SIGKILL recovery, and a real three-node leader-process SIGKILL followed by B/C re-election. The protobuf contract is still not generated into a running gRPC server.

## Scheduling and reconciliation

The scheduler filters unhealthy or infeasible nodes, applies anti-affinity keys, and scores bin-pack or spread placements with CPU, memory, disk, latency, and priority. The control-plane reconciler produces start/stop/restart actions; it does not execute them or maintain durable desired-state revisions.

## API and dashboard

The API crate exposes health, metrics, and a WebSocket heartbeat endpoint. The dashboard is a UI scaffold displaying demonstration topology data; it is not connected to an authenticated telemetry stream.

## Durability and concurrency requirements

Persisted fencing comparisons use (term,index) lexicographic ordering. SQLite uses WAL mode and synchronous=FULL; stale tokens are rejected inside a write transaction. Production still requires durable Raft commit before issuing fences, authenticated node identity, clock-independent liveness policy, lease expiry rules, and idempotent command execution.
