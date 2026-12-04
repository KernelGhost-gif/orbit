# Fault-injection test surface

The current automated fault test exercises a real file-backed WAL: it persists a record, appends an incomplete tail, reopens the WAL, and verifies that recovery truncates only the torn tail. Run it with:

    python3 fault-injection/wal-torn-tail.py

The unit and integration suite also exercises stale-fence rejection, IPAM lease reuse, invalid archive paths, and scheduler feasibility.

Not implemented: a multi-process Raft cluster, network partition nemesis, asymmetric packet filters, process kill/restart orchestration, clone namespace escape harness, PID exhaustion workload, or persistent-volume fencing tests. No passing status is claimed for those scenarios. Privileged tests must run in a disposable VM with an explicit resource budget; this repository does not attempt to modify host firewall rules or host networking.

## Raft chaos gate

Run the deterministic 50-seed consensus simulator and its process-kill recovery test with:

    fault-injection/raft-chaos.sh

The simulator checks a three-member A↔B↔C connectivity chain with no A↔C route, bounded per-node clock offsets of ±500 ms, dropped/retried and duplicated messages, deliberate out-of-order AppendEntries, leader loss, surviving B/C PreVote and election, majority commit, ReadIndex heartbeat quorum, snapshot chunk transfer, interrupted WAL rewrite cleanup, packed fencing epochs, and byte-for-byte state-machine convergence. The process-kill test starts a separate single-node Raft process, waits for its fsync-backed entry, sends SIGKILL, then reopens its directory and verifies that the durable entry remains in the recovered log.
