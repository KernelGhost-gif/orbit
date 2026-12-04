use orbit_core::ResourceVector;
use orbit_scheduler::{choose_node, NodeCapacity, Strategy, Workload};
use std::collections::HashSet;
use std::hint::black_box;
use std::time::Instant;

fn main() {
    let nodes: Vec<NodeCapacity> = (0..64).map(|index| NodeCapacity {
        id: format!("node-{index:02}"),
        capacity: ResourceVector { cpu_millis: 16_000, memory_bytes: 64 * 1024 * 1024 * 1024, disk_bytes: 500 * 1024 * 1024 * 1024 },
        used: ResourceVector { cpu_millis: index * 100, memory_bytes: u64::from(index) * 1024 * 1024 * 128, disk_bytes: u64::from(index) * 1024 * 1024 * 512 },
        cpu_utilization_millis: index * 100,
        latency_micros: u64::from(index) * 75,
        healthy: true,
        priority: 0,
        anti_affinity_keys: HashSet::new(),
    }).collect();
    let workload = Workload {
        resources: ResourceVector { cpu_millis: 500, memory_bytes: 512 * 1024 * 1024, disk_bytes: 1024 * 1024 * 1024 },
        anti_affinity_key: None,
        priority: 0,
    };
    let iterations = 100_000_u32;
    let started = Instant::now();
    for _ in 0..iterations {
        black_box(choose_node(black_box(&workload), black_box(&nodes), Strategy::Spread).expect("feasible placement"));
    }
    let elapsed = started.elapsed();
    println!("scheduler placements: {iterations}; total_ns: {}; ns_per_placement: {:.2}", elapsed.as_nanos(), elapsed.as_nanos() as f64 / f64::from(iterations));
}
