# ORBIT

**ORBIT** is a Linux-native container-runtime and distributed-orchestration research project written in Rust 2024. This repository is an active engineering prototype; API compatibility and on-disk formats are not yet stable. It is designed around direct Linux kernel interfaces, explicit durability, monotonic fencing, and a clear process boundary between the control plane and privileged node operations.

> **Status: experimental foundation. Not a Docker or Kubernetes replacement yet.**
>
> The repository contains 13 Rust crates and a React + TypeScript dashboard scaffold. Integrated paths include OCI container launch, Linux bridge/veth networking, service DNS/port forwarding, persistent Raft consensus, generated tonic gRPC services, fixed-membership peer transport, standalone node Agents with expiring leases, and a Raft-backed scheduler/reconciler. CI has passed the three-node/six-replica HTTP-readiness, rolling-update and leader-SIGKILL recovery gate on the current integration line. Dynamic membership, volumes, live migration, authenticated telemetry and container-escape certification remain outstanding. Do not run untrusted production workloads on this build.

## Design goals

- Linux namespaces, cgroup v2, OverlayFS, pivot_root, a minimal user-namespace capability set, and seccomp-BPF.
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
| orbit-image | Docker Hub OCI manifest/layer pull, digest checks, whiteouts, staged extraction and symlink-escape rejection |
| orbit-runtime | single-threaded re-exec supervisor, namespace/cgroup handshake, OverlayFS/pivot_root, seccomp, minimal user-namespace capabilities and PID 1 reaping |
| orbit-network | raw NETLINK_ROUTE bridge/veth/address/route/VXLAN operations, IPAM, service DNS and TCP/UDP forwarding |
| orbit-consensus | PreVote/election, AppendEntries replication, conflict backtracking, majority commit/apply, ReadIndex, atomic snapshots, WAL compaction and fencing epochs |
| orbit-scheduler | resource-feasibility checks, weighted placement and anti-affinity |
| orbit-agent | SQLite WAL metadata and persistent stale-fence rejection, consumed by the standalone gRPC agent service |
| orbit-control-plane | deterministic desired/observed reconciliation actions |
| orbit-api | generated tonic consensus/control-plane/deployment/agent/telemetry services, fixed-peer Raft transport, committed state, node leases and runtime log streaming |
| orbit-cli | orbit run, cluster init/status, node join, deploy, service list, logs, validate, wal-check, and doctor |

Supporting directories contain the protobuf service contract, React dashboard, integration tests, fault-injection harness, benchmark programs, architecture records, threat model, and CI workflow.

## Quick start

Requirements: Linux with user/PID/mount/network/UTS/IPC namespaces, OverlayFS, cgroup v2 with delegated `cpu`, `memory`, and `pids` controllers, and a kernel supporting recursive `mount_setattr`. Rust stable with the 2024 edition is required for development; Node.js 22 or later is required for the dashboard.

Run an OCI image using the integrated runtime:

    sudo ORBIT_CGROUP_ROOT=/sys/fs/cgroup cargo run -p orbit-cli -- run --cpu 1 --memory 256M --pids 128 alpine:latest -- /bin/sh

The command pulls the platform-matched Alpine manifest from Docker Hub, validates layer digests and archive paths, installs the rootfs cache, starts a fresh `orbit` re-exec helper, creates the namespace child, installs UID/GID maps and cgroup limits before release, and launches the command under the container PID 1 supervisor. In the rootful path, the user namespace maps container IDs 0–65,535 and leaves supplementary-group changes enabled; the current non-root fallback maps only the invoking UID/GID and denies `setgroups`, so images that require additional numeric users need subordinate-ID/newuidmap support that is not implemented yet. Before workload exec, ORBIT retains only namespace-scoped `CAP_CHOWN`, `CAP_SETGID`, and `CAP_SETUID`; `CAP_NET_BIND_SERVICE` and all other capabilities are removed from the bounding set. The private network namespace sets `ip_unprivileged_port_start=0`, allowing a non-root worker to bind service port 80 without that capability or changing the host setting. Hosts using systemd delegation should set `ORBIT_CGROUP_ROOT` to a delegated cgroup v2 subtree with the requested controllers enabled. The privileged Alpine kernel gate is part of CI and must be green for the exact commit; that gate is not a production security certification.

    cargo fmt --all
    cargo clippy --workspace --all-targets -- -D warnings
    cargo test --workspace
    cargo run -p orbit-cli -- doctor
    cargo run -p orbit-cli -- validate --id api-01 --cpu-millis 500 --memory-bytes 268435456

Start a control-plane process with an explicit fixed odd voter set. All members must have the same voter IDs and reachable peer addresses configured before startup:

    ORBIT_NODE_ID=cp-a ORBIT_RAFT_PEERS=cp-b=http://127.0.0.1:9190,cp-c=http://127.0.0.1:9290 ORBIT_GRPC_ADDR=127.0.0.1:9090 cargo run -p orbit-api

Start the node agent separately. It serves Agent RPC on port 9091, registers with the control plane, and renews its fencing lease using resource-sampled heartbeats:

    ORBIT_NODE_ID=node-a ORBIT_CONTROL_PLANE_ADDR=http://127.0.0.1:9090 ORBIT_AGENT_BIND=0.0.0.0:9091 ORBIT_AGENT_ADVERTISE_ADDR=127.0.0.1:9091 cargo run -p orbit-api --bin orbit-agent

Use the generated gRPC clients from the CLI:

    orbit cluster status --server http://127.0.0.1:9090
    orbit cluster init --node-id node-a --address http://127.0.0.1:9091
    orbit deploy web --image alpine:latest --replicas 1 --cpu 1 --memory 256M
    orbit service list
    orbit logs web --server http://127.0.0.1:9091

The node join command registers an Agent and its heartbeat lease; it does not mutate the Raft voting configuration. `ORBIT_RAFT_PEERS` remains a static odd-member bootstrap list. The deployment API commits desired state, and the scheduler/reconciler now places replicas, dispatches to Agents, records observed generations, applies HTTP readiness checks, performs max-surge/max-unavailable rollouts, and reschedules workloads after a node lease expires. Dynamic Raft membership is still not implemented.

The dashboard in dashboard/ connects to ws://localhost:8080/ws by default. Its node cards remain demonstration data until authenticated live telemetry and deployment UI contracts are completed.

Build the dashboard:

    cd dashboard
    npm install
    npm run build

Run the torn-tail fault test:

    python3 fault-injection/wal-torn-tail.py

## Architecture and safety

Read docs/architecture.md, docs/threat-model.md, docs/protocol.md, and docs/release-readiness.md before running privileged code.

The seccomp filter is a deny-list baseline, not a complete allow-list. The retained CHOWN/SETGID/SETUID capabilities are scoped to the workload user namespace; they are required for ordinary OCI image ownership and identity transitions, but are not a substitute for a complete hostile-workload sandbox. OCI extraction is staged and path/symlink checked, but is not an openat2-based defense against a concurrent local attacker. Gate 2 verifies bridge/veth networking, DNS A/AAAA behavior and TCP/UDP forwarding; cross-node VXLAN routing has not been validated. Gap 5 connects committed desired state to scheduling and Agent dispatch; the real three-node/six-replica rollout, readiness and node-SIGKILL acceptance gate remains under verification. Dynamic Raft membership, persistent volumes, and API authentication remain incomplete.

## Verification

GitHub Actions checks formatting, Clippy with warnings denied, workspace tests, dashboard TypeScript, source-level safety invariants, and architecture builds for x86_64-musl and native AArch64 GNU/Linux. The active CI run is the authority for a given commit; a source edit after a run requires a new run.

The CI matrix includes privileged Linux jobs for the Alpine runtime and two-container networking gates, deterministic Raft fault simulation, two Agent lease/fencing tests, and a real three-process gRPC cluster test that SIGKILLs the leader and verifies re-election and state convergence. These are subsystem gates, not a complete container-escape certification or a Jepsen test of a remote deployed cluster. Benchmarks report local primitive latency only and must be accompanied by host metadata before being used as performance claims.

## License

GPL-3.0-only. See LICENSE.
