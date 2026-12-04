#![deny(warnings)]
use orbit_core::{ContainerPhase, Identifier, ResourceVector};
use orbit_scheduler::{choose_node, NodeCapacity, Strategy, Workload};
use std::collections::BTreeMap;
use thiserror::Error;

#[derive(Clone, Debug)]
pub struct DesiredWorkload { pub id: Identifier, pub replicas: u16, pub resources: ResourceVector, pub priority: i32 }

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReconcileAction {
    Start { workload: String, node: String },
    Stop { workload: String },
    Restart { workload: String },
}

#[derive(Debug, Error)]
pub enum ReconcileError {
    #[error("replica count must be greater than zero")] ZeroReplicas,
    #[error(transparent)] Core(#[from] orbit_core::OrbitError),
}

pub fn reconcile(
    desired: &[DesiredWorkload],
    observed: &BTreeMap<String, Vec<(ContainerPhase, Option<String>)>>,
    nodes: &[NodeCapacity],
    strategy: Strategy,
) -> Result<Vec<ReconcileAction>, ReconcileError> {
    let mut actions = Vec::new();
    let mut planned_nodes = nodes.to_vec();

    for workload in desired {
        if workload.replicas == 0 { return Err(ReconcileError::ZeroReplicas); }
        let workload_name = workload.id.as_str().to_owned();
        let instances = observed.get(&workload_name).map(Vec::as_slice).unwrap_or(&[]);
        let present = instances.iter()
            .filter(|(phase, _)| *phase != ContainerPhase::Stopped)
            .count();

        for (phase, _) in instances {
            if *phase == ContainerPhase::Failed {
                actions.push(ReconcileAction::Restart { workload: workload_name.clone() });
            }
        }

        for _ in present..usize::from(workload.replicas) {
            let request = Workload {
                resources: workload.resources,
                anti_affinity_key: None,
                priority: workload.priority,
            };
            let placement = choose_node(&request, &planned_nodes, strategy)?;
            let node = planned_nodes.iter_mut().find(|node| node.id == placement.node_id)
                .ok_or_else(|| orbit_core::OrbitError::InvalidResources("scheduler returned an unknown node".to_owned()))?;
            node.used = node.used.saturating_add(workload.resources);
            actions.push(ReconcileAction::Start {
                workload: workload_name.clone(),
                node: placement.node_id,
            });
        }

        for _ in usize::from(workload.replicas)..present {
            actions.push(ReconcileAction::Stop { workload: workload_name.clone() });
        }
    }
    Ok(actions)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn node() -> NodeCapacity {
        NodeCapacity {
            id: "node-a".to_owned(),
            capacity: ResourceVector { cpu_millis: 1000, memory_bytes: 1024, disk_bytes: 4096 },
            used: ResourceVector::default(),
            cpu_utilization_millis: 0,
            latency_micros: 10,
            healthy: true,
            priority: 0,
            anti_affinity_keys: HashSet::new(),
        }
    }

    #[test]
    fn reconciliation_does_not_overbook_a_node_for_missing_replicas() {
        let desired = DesiredWorkload {
            id: Identifier::new("api").expect("valid ID"),
            replicas: 2,
            resources: ResourceVector { cpu_millis: 600, memory_bytes: 100, disk_bytes: 1 },
            priority: 0,
        };
        let result = reconcile(&[desired], &BTreeMap::new(), &[node()], Strategy::BinPack);
        assert!(matches!(result, Err(ReconcileError::Core(orbit_core::OrbitError::InvalidResources(_)))));
    }

    #[test]
    fn failed_instances_generate_restart_actions_without_duplicate_starts() {
        let desired = DesiredWorkload {
            id: Identifier::new("api").expect("valid ID"),
            replicas: 1,
            resources: ResourceVector { cpu_millis: 100, memory_bytes: 100, disk_bytes: 1 },
            priority: 0,
        };
        let mut observed = BTreeMap::new();
        observed.insert("api".to_owned(), vec![(ContainerPhase::Failed, Some("node-a".to_owned()))]);
        let actions = reconcile(&[desired], &observed, &[node()], Strategy::Spread).expect("reconcile");
        assert_eq!(actions, vec![ReconcileAction::Restart { workload: "api".to_owned() }]);
    }
}
