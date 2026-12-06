# Release readiness

## Verified by source-level tests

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
- SQLite fencing token persistence and stale-token rejection.
- Scheduler spread placement and anti-affinity selection.
- Cross-crate integration of persistence, image policy, IPAM and scheduling.

## Not verified

- Full malicious-workload escape certification, seccomp allow-list isolation, signal-forwarding stress under sustained process storms, and descriptor-leak stress.
- Cross-node VXLAN tunnel traffic and a production cluster-wide DNS/IPAM registry.
- Remote Raft RPC transport and multi-process network partition testing; the 50-seed Raft fault harness models message loss/duplication/reordering deterministically.
- Dynamic Raft membership changes and lease/fencing enforcement across every control-plane mutation.
- Full production gRPC control-plane/agent deployment and hardware ARM64 runtime behavior under adversarial workloads.

## Release policy

A green workspace build is a code-quality gate only. It is not evidence that an untrusted workload is safely isolated or that a cluster remains linearizable under partition. Do not publish binaries as production-ready until every unverified gate has a reproducible test and independent review.
