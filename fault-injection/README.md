# Fault-injection test surface

The current automated fault test exercises a real file-backed WAL: it persists a record, appends an incomplete tail, reopens the WAL, and verifies that recovery truncates only the torn tail. Run it with:

    python3 fault-injection/wal-torn-tail.py

The unit and integration suite also exercises stale-fence rejection, IPAM lease reuse, invalid archive paths, and scheduler feasibility.

Not implemented: a multi-process Raft cluster, network partition nemesis, asymmetric packet filters, process kill/restart orchestration, clone namespace escape harness, PID exhaustion workload, or persistent-volume fencing tests. No passing status is claimed for those scenarios. Privileged tests must run in a disposable VM with an explicit resource budget; this repository does not attempt to modify host firewall rules or host networking.
