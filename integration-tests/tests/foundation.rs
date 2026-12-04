#![deny(warnings)]
use orbit_agent::NodeStore;
use orbit_consensus::Wal;
use orbit_core::{FencingToken, ResourceVector};
use orbit_image::{normalize_layer_path, Whiteout};
use orbit_network::Ipv4Pool;
use orbit_scheduler::{choose_node, NodeCapacity, Strategy, Workload};
use std::collections::HashSet;
use std::net::Ipv4Addr;
use std::path::Path;

#[test]
fn persistent_fence_and_wal_primitives_survive_reopen() {
    let dir = std::env::temp_dir().join(format!("orbit-e2e-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("create test dir");
    let wal_path = dir.join("raft.wal");
    {
        let mut wal = Wal::open(&wal_path).expect("open WAL");
        wal.append(2, 9, b"schedule workload").expect("append");
    }
    assert_eq!(Wal::open(&wal_path).expect("reopen WAL").records()[0].index, 9);
    let mut store = NodeStore::open(&dir.join("agent.db")).expect("open node store");
    store.apply_fence("volume-1", FencingToken { term: 2, index: 9 }).expect("apply current token");
    assert_eq!(store.current_fence("volume-1").expect("read fence"), Some(FencingToken { term: 2, index: 9 }));
    drop(store);
    std::fs::remove_dir_all(dir).expect("remove test dir");
}

#[test]
fn scheduler_ipam_and_image_guards_compose() {
    let mut pool = Ipv4Pool::new(Ipv4Addr::new(10, 80, 0, 0), 29).expect("IP pool");
    let lease = pool.allocate().expect("first lease");
    assert!(pool.release(lease));
    assert_eq!(normalize_layer_path(Path::new("../../etc/shadow")), Err(orbit_image::LayerError::UnsafePath));
    assert_eq!(orbit_image::classify_whiteout(Path::new("etc/.wh.hosts")).expect("whiteout").1, Whiteout::Remove("etc/hosts".into()));

    let node = NodeCapacity {
        id: "node-a".to_owned(),
        capacity: ResourceVector { cpu_millis: 4000, memory_bytes: 8_000_000_000, disk_bytes: 100_000_000_000 },
        used: ResourceVector::default(), cpu_utilization_millis: 0, latency_micros: 120,
        healthy: true, priority: 0, anti_affinity_keys: HashSet::new(),
    };
    let workload = Workload { resources: ResourceVector { cpu_millis: 250, memory_bytes: 256_000_000, disk_bytes: 1 }, anti_affinity_key: None, priority: 0 };
    assert_eq!(choose_node(&workload, &[node], Strategy::Spread).expect("placement").node_id, "node-a");
}
