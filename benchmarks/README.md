# Benchmarks

Run the scheduler microbenchmark with:

    cargo bench -p orbit-scheduler --bench scheduler

Run the WAL append microbenchmark with:

    cargo bench -p orbit-consensus --bench wal_append

The scheduler benchmark measures in-process placement decision latency. The WAL benchmark includes a sync_data durability barrier and therefore measures the local filesystem/device combination. Results are not portable across machines and are not a substitute for multi-node throughput, cold-container startup, or network-failure benchmarks. No benchmark result is published as a release claim until it has been captured on a named host with kernel, CPU, storage and compiler metadata.
