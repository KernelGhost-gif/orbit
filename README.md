# ORBIT

**ORBIT** is a Linux-native container-runtime and distributed-orchestration research project written in Rust 2024. This repository is an active engineering prototype; API compatibility and on-disk formats are not yet stable. It is designed around direct Linux kernel interfaces, explicit durability, monotonic fencing, and a clear process boundary between the control plane and privileged node operations.

> **Status: experimental foundation. Not a Docker or Kubernetes replacement yet.**
>
> The repository contains 13 Rust crates and a React + TypeScript dashboard scaffold. The implemented pieces are independently testable kernel and distributed-systems primitives. The full runtime, complete Raft protocol, network overlay, and multi-node reconciler are not yet integrated. Do not run untrusted production workloads on this build.

## Design goals

- Linux namespaces, cgroup v2, OverlayFS, pivot_root, capability reduction, and seccomp-BPF.
- A single-threaded re-exec boundary; never run Rust child setup code after forking a multithreaded Tokio process.
- OCI path and whiteout policy that rejects lexical archive traversal.
- Raw Netlink framing and cluster address-allocation primitives without networking shell commands.
- A checksummed, fsync-backed WAL and monotonic (term, index) fencing.
- Resource-aware bin-pack/spread placement and a level-triggered reconciliation model.
- Explicit threat model, reproducible CI, and tests that distinguish source-level correctness from privileged kernel/cluster verification.

## Workspace

| Crate | Current responsibility |
|---|---|
| orbit-core | Domain types, errors, identifiers, resource vectors, fencing tokens and lifecycle transitions |
| orbit-namespaces | Linux namespace flag composition and uid/gid mapping |
| orbit-cgroups | cgroup v2 CPU, memory, swap and PID limit writer |
| orbit-filesystem | private mount propagation, OverlayFS mount preconditions, proc/sys helpers and pivot_root |
| orbit-image | safe archive path normalization and OCI whiteout classification |
| orbit-runtime | architecture-gated seccomp filter, capability reduction, FD closure and child reaping |
| orbit-network | Netlink frame/ACK primitives and IPv4 IPAM |
| orbit-consensus | CRC32 WAL with fsync and torn-tail recovery; election-state foundation |
| orbit-scheduler | resource-feasibility checks, weighted placement and anti-affinity |
| orbit-agent | SQLite WAL metadata and persistent stale-fence rejection |
| orbit-control-plane | deterministic desired/observed reconciliation actions |
| orbit-api | health/metrics endpoints and WebSocket heartbeat transport |
| orbit-cli | orbit validate, orbit wal-check, and orbit doctor |

Supporting directories contain the protobuf service contract, React dashboard, integration tests, fault-injection harness, benchmark programs, architecture records, threat model, and CI workflow.

## Quick start

Requirements: Linux with user/PID/mount/network/UTS/IPC namespaces, OverlayFS, cgroup v2 with delegated `cpu`, `memory`, and `pids` controllers, and a kernel supporting recursive `mount_setattr`. Rust stable with the 2024 edition is required for development; Node.js 22 or later is required for the dashboard.

Run an OCI image using the integrated runtime:

    sudo ORBIT_CGROUP_ROOT=/sys/fs/cgroup cargo run -p orbit-cli -- run --cpu 1 --memory 256M --pids 128 alpine:latest -- /bin/sh

The command pulls the platform-matched Alpine manifest from Docker Hub, validates layer digests and archive paths, installs the rootfs cache, starts a fresh `orbit` re-exec helper, creates the namespace child, installs UID/GID maps and cgroup limits before release, and launches the command under the container PID 1 supervisor. Hosts using systemd delegation should set `ORBIT_CGROUP_ROOT` to a delegated cgroup v2 subtree with the requested controllers enabled. The privileged integration gate is required before treating this launch path as certified.

    cargo fmt --all
    cargo clippy --workspace --all-targets -- -D warnings
    cargo test --workspace
    cargo run -p orbit-cli -- doctor
    cargo run -p orbit-cli -- validate --id api-01 --cpu-millis 500 --memory-bytes 268435456

Start the API heartbeat endpoint:

    ORBIT_API_ADDR=127.0.0.1:8080 cargo run -p orbit-api

The dashboard in dashboard/ connects to ws://localhost:8080/ws by default. Its node cards are explicitly demonstration data until a real authenticated telemetry service is connected.

Build the dashboard:

    cd dashboard
    npm install
    npm run build

Run the torn-tail fault test:

    python3 fault-injection/wal-torn-tail.py

## Architecture and safety

Read docs/architecture.md, docs/threat-model.md, docs/protocol.md, and docs/release-readiness.md before running privileged code.

The seccomp filter is a deny-list baseline, not a complete allow-list. The image crate does not yet extract untrusted OCI layers; lexical normalization alone is not symlink-safe extraction. The networking crate does not configure veth, bridge, VXLAN, DNS, or forwarding. The Raft component is not a complete Raft implementation and provides no quorum replication or linearizable read guarantee.

## Verification

GitHub Actions checks formatting, Clippy with warnings denied, workspace tests, dashboard TypeScript, source-level safety invariants, and architecture builds for x86_64-musl and native AArch64 GNU/Linux. The active CI run is the authority for a given commit; a source edit after a run requires a new run.

The CI matrix is not a privileged integration environment. No claim is made that the Alpine container gate, three-node failure recovery, container escape probes, or Jepsen-style partition suite currently pass. Benchmarks report local primitive latency only and must be accompanied by host metadata before being used as performance claims.

## License

GPL-3.0-only. See LICENSE.
