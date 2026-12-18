# ORBIT threat model

## Assets

Host kernel integrity, host filesystems, node credentials, workload data, persistent-volume ownership, cluster membership, committed control-plane state, and fencing-token correctness.

## Adversaries

A workload may attempt namespace escape, mount or procfs abuse, capability escalation, syscall abuse, resource exhaustion, symlink traversal during image unpack, PID 1 zombie exhaustion, or exploitation of inherited descriptors. A network peer may delay, reorder, duplicate, replay, or selectively drop messages. A stale supervisor may continue running after leadership changes. Storage may be torn by process termination or power loss.

## Security invariants

1. Never execute workload code in a post-fork child of a multithreaded Tokio process. Use a single-threaded re-exec helper.
2. Install uid/gid maps and attach the stopped child to its cgroup before allowing it to execute.
3. Make mount propagation private before constructing the root filesystem.
4. Never accept the host root as a container root.
5. Untrusted layer extraction must remain beneath a directory FD and reject symlinks/magic links; lexical path checks alone do not prevent TOCTOU races.
6. Before workload exec, retain only user-namespace-scoped `CAP_CHOWN`, `CAP_SETGID`, and `CAP_SETUID`, remove every other capability from the bounding set, and close inherited descriptors. Do not grant `CAP_NET_BIND_SERVICE`; low service ports are enabled by a sysctl confined to the private network namespace.
7. Validate the seccomp audit architecture before interpreting syscall numbers.
8. Reject a command from an older Raft term; within the current term, enforce monotonic (term,index) order independently for each workload so a later heartbeat cannot invalidate an already-committed command.
9. A WAL record becomes visible to consensus only after its durability barrier succeeds.
10. A node must not be considered healthy merely because its local clock has not expired.

## Implemented controls

Identifier validation, rootful 65,536-ID namespace maps, constrained non-root single-ID fallback, cgroup controller writes, private mount and pivot-root helpers, bridge/veth setup and service DNS/forwarding, path normalization and OCI whiteout classification, seccomp architecture discrimination, a user-namespace-scoped CHOWN/SETGID/SETUID capability baseline, descriptor closing, WAL CRC/torn-tail recovery, per-workload fencing checks in SQLite, and resource-aware scheduling/reconciliation.

## Known gaps and residual risks

- The parent/child handshake uses two pipes and a direct child PID rather than pidfds; startup races are bounded by the parent-death signal and synchronous wait/cleanup.
- Non-root execution currently maps only the invoking UID/GID and denies supplementary groups; subordinate-ID provisioning is required for general rootless OCI images that use additional numeric users or groups.
- The seccomp filter is a short deny-list and is not a default-deny profile.
- OCI layer symlink/hardlink extraction is not implemented.
- Cross-host overlay networking (for example VXLAN), routed multi-host service traffic, and network-policy enforcement are not implemented.
- Raft replication, quorum commit, snapshot install and ReadIndex are implemented and covered by deterministic/real-process CI. Membership is still fixed to a statically configured odd voter set; joint-consensus membership changes are absent.
- API endpoints have no mutual TLS, authentication, authorization, rate limits, or audit log.
- Telemetry and dashboard sample state are not authenticated live cluster data.
- Volume fencing is a local SQLite check, not a distributed storage fencing mechanism.

## Release stance

Do not run untrusted production workloads or store irreplaceable data on ORBIT. Run privileged tests only in disposable VMs. A green build does not prove kernel isolation or distributed safety.
