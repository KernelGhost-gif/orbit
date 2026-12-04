#![deny(warnings)]
use orbit_core::{ContainerPhase, Identifier, ResourceVector};
use orbit_scheduler::{choose_node, NodeCapacity, Strategy, Workload};
use std::collections::BTreeMap;
use thiserror::Error;

#[derive(Clone, Debug)]
pub struct DesiredWorkload { pub id: Identifier, pub replicas: u16, pub resources: ResourceVector, pub priority: i32 }
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReconcileAction { Start { workload: String, node: String }, Stop { workload: String }, Restart { workload: String } }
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
    for workload in desired {
        if workload.replicas == 0 { return Err(ReconcileError::ZeroReplicas); }
        let instances = observed.get(workload.id.as_str()).map(Vec::as_slice).unwrap_or(&[]);
        let running = instances.iter().filter(|(phase, _)| *phase == ContainerPhase::Running).count();
        for _ in running..usize::from(workload.replicas) {
            let request = Workload { resources: workload.resources, anti_affinity_key: None, priority: workload.priority };
            let placement = choose_node(&request, nodes, strategy)?;
            actions.push(ReconcileAction::Start { workload: workload.id.as_str().to_owned(), node: placement.node_id });
        }
        for _ in usize::from(workload.replicas)..running {
            actions.push(ReconcileAction::Stop { workload: workload.id.as_str().to_owned() });
        }
        for (phase, _) in instances {
            if *phase == ContainerPhase::Failed {
                actions.push(ReconcileAction::Restart { workload: workload.id.as_str().to_owned() });
            }
        }
    }
    Ok(actions)
}
