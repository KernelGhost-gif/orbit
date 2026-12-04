# Release readiness

## Verified by source-level tests

- Core identifier, resource and container state validation.
- Namespace flag composition and uid/gid map formatting against a temporary proc-like tree.
- Overlay path preconditions and host-root rejection.
- OCI path traversal rejection and whiteout classification.
- Seccomp architecture gate construction (filter installation is not invoked by tests).
- Netlink ACK frame validation and IPAM allocate/release behavior.
- WAL durable append, reopen and torn-tail truncation.
- Single-node election majority transition.
- SQLite fencing token persistence and stale-token rejection.
- Scheduler spread placement and anti-affinity selection.
- Cross-crate integration of persistence, image policy, IPAM and scheduling.

## Not verified

- The privileged Alpine container gate is implemented in `crates/orbit-cli/tests/container_gate.rs` and runs only when `ORBIT_PRIVILEGED_TESTS=1`; its latest CI result is the authority for whether the gate passes.
- Actual kernel seccomp enforcement, PID 1 behavior, signal forwarding under workload exit storms, or descriptor leak stress.
- Namespace/user-map/cgroup/mount setup in a privileged test VM.
- Veth/bridge/VXLAN setup, cluster DNS, or port forwarding.
- Raft replication, linearizability, partitions, snapshots, or ReadIndex.
- Three-agent registration and workload recovery.
- An authenticated production dashboard.
- ARM64 runtime behavior in hardware or QEMU.

## Release policy

A green workspace build is a code-quality gate only. It is not evidence that an untrusted workload is safely isolated or that a cluster remains linearizable under partition. Do not publish binaries as production-ready until every unverified gate has a reproducible test and independent review.
