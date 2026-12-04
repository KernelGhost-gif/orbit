#![deny(warnings)]
use orbit_core::{OrbitError, ResourceVector};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeCapacity {
    pub id: String,
    pub capacity: ResourceVector,
    pub used: ResourceVector,
    pub cpu_utilization_millis: u64,
    pub latency_micros: u64,
    pub healthy: bool,
    pub priority: i32,
    pub anti_affinity_keys: HashSet<String>,
}
#[derive(Clone, Debug)]
pub struct Workload { pub resources: ResourceVector, pub anti_affinity_key: Option<String>, pub priority: i32 }
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Strategy { BinPack, Spread }
#[derive(Clone, Debug, PartialEq)]
pub struct Placement { pub node_id: String, pub score: f64 }

pub fn choose_node(workload: &Workload, nodes: &[NodeCapacity], strategy: Strategy) -> Result<Placement, OrbitError> {
    let resources = workload.resources.validate()?;
    let mut candidates: Vec<Placement> = nodes.iter().filter(|node| {
        if !node.healthy { return false; }
        node.used.saturating_add(resources).fits_within(node.capacity)
            && workload.anti_affinity_key.as_ref().is_none_or(|key| !node.anti_affinity_keys.contains(key))
    }).map(|node| {
        let requested_cpu = node.used.cpu_millis.saturating_add(resources.cpu_millis) as f64 / node.capacity.cpu_millis.max(1) as f64;
        let observed_cpu = node.cpu_utilization_millis as f64 / node.capacity.cpu_millis.max(1) as f64;
        let cpu_after = requested_cpu.max(observed_cpu).min(1.0);
        let memory_after = node.used.memory_bytes.saturating_add(resources.memory_bytes) as f64 / node.capacity.memory_bytes.max(1) as f64;
        let disk_after = node.used.disk_bytes.saturating_add(resources.disk_bytes) as f64 / node.capacity.disk_bytes.max(1) as f64;
        let pressure = (cpu_after + memory_after + disk_after) / 3.0;
        let latency_penalty = node.latency_micros as f64 / 1_000_000.0;
        let priority_score = (node.priority + workload.priority).clamp(-100, 100) as f64 / 100.0;
        let score = match strategy {
            Strategy::BinPack => pressure * 0.75 + 0.15 + priority_score * 0.1 - latency_penalty,
            Strategy::Spread => (1.0 - pressure) * 0.65 + 0.2 + priority_score * 0.1 - latency_penalty,
        };
        Placement { node_id: node.id.clone(), score }
    }).collect();
    candidates.sort_by(|left, right| right.score.total_cmp(&left.score));
    candidates.into_iter().next().ok_or_else(|| OrbitError::InvalidResources("no healthy node satisfies resource and anti-affinity constraints".to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn node(id: &str, used_cpu: u64) -> NodeCapacity {
        NodeCapacity {
            id: id.to_owned(),
            capacity: ResourceVector { cpu_millis: 4000, memory_bytes: 8_000_000_000, disk_bytes: 100_000_000_000 },
            used: ResourceVector { cpu_millis: used_cpu, memory_bytes: 1_000_000_000, disk_bytes: 1_000_000_000 },
            cpu_utilization_millis: 0, latency_micros: 100, healthy: true, priority: 0, anti_affinity_keys: HashSet::new(),
        }
    }
    #[test] fn spread_prefers_less_loaded_node() {
        let nodes = vec![node("busy", 3000), node("idle", 500)];
        let workload = Workload { resources: ResourceVector { cpu_millis: 500, memory_bytes: 512_000_000, disk_bytes: 1 }, anti_affinity_key: None, priority: 0 };
        assert_eq!(choose_node(&workload, &nodes, Strategy::Spread).expect("placement").node_id, "idle");
    }
    #[test] fn anti_affinity_excludes_matching_node() {
        let mut blocked = node("blocked", 0);
        blocked.anti_affinity_keys.insert("frontend".to_owned());
        let workload = Workload { resources: ResourceVector { cpu_millis: 100, memory_bytes: 1, disk_bytes: 1 }, anti_affinity_key: Some("frontend".to_owned()), priority: 0 };
        assert_eq!(choose_node(&workload, &[blocked, node("available", 0)], Strategy::BinPack).expect("placement").node_id, "available");
    }
}
