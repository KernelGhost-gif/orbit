# Fault-injection test surface

The current automated fault test exercises a real file-backed WAL: it persists a record, appends an incomplete tail, reopens the WAL, and verifies that recovery truncates only the torn tail. Run it with:

    python3 fault-injection/wal-torn-tail.py

The unit and integration suite also exercises stale-fence rejection, IPAM lease reuse, invalid archive paths, and scheduler feasibility.

The Raft simulator executes 50 deterministic seeds with an asymmetric A↔B↔C chain (no A↔C path), ±500 ms clock offsets, dropped/retried, duplicated and reordered messages, quorum re-election, ReadIndex, snapshot transfer and convergence. Separate process tests perform SIGKILL during WAL replacement, recover a durable single-node log, and kill a real three-node leader process before the surviving B/C quorum re-elects and converges. The simulator models message faults in-process; a remote Raft transport/proxy-based partition nemesis is not yet implemented. Container escape certification, persistent-volume fencing under a live multi-node control plane, and the full malicious-layer/kernel escape suite remain outstanding. Privileged tests must run in a disposable VM with an explicit resource budget.

## Raft chaos gate

Run the deterministic 50-seed consensus simulator and its process-kill recovery test with:

    fault-injection/raft-chaos.sh

The simulator checks a three-member A↔B↔C connectivity chain with no A↔C route, bounded per-node clock offsets of ±500 ms, dropped/retried and duplicated messages, deliberate out-of-order AppendEntries, leader loss, surviving B/C PreVote and election, majority commit, ReadIndex heartbeat quorum, snapshot chunk transfer, interrupted WAL rewrite cleanup, packed fencing epochs, and byte-for-byte state-machine convergence. Process-level checks kill a durable single-node process, interrupt a WAL replacement, and kill a three-node leader after A/B commit a command. B/C then re-elect B, repair C's suffix, advance the new-term commit index, and verify byte-for-byte state convergence.
