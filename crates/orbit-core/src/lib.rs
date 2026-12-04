#![deny(warnings)]
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum OrbitError {
    #[error("invalid identifier: {0}")]
    InvalidIdentifier(String),
    #[error("invalid resource request: {0}")]
    InvalidResources(String),
    #[error("stale fencing token for {resource}: received {received:?}, current {current:?}")]
    StaleFence { resource: String, received: FencingToken, current: FencingToken },
    #[error("invalid state transition from {from:?} to {to:?}")]
    InvalidTransition { from: ContainerPhase, to: ContainerPhase },
    #[error("operation is not supported on this platform")]
    UnsupportedPlatform,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct Identifier(String);

impl Identifier {
    pub fn new(value: impl Into<String>) -> Result<Self, OrbitError> {
        let value = value.into();
        let valid = !value.is_empty() && value.len() <= 63
            && value.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
        if valid { Ok(Self(value)) } else { Err(OrbitError::InvalidIdentifier(value)) }
    }
    pub fn as_str(&self) -> &str { &self.0 }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ResourceVector {
    pub cpu_millis: u64,
    pub memory_bytes: u64,
    pub disk_bytes: u64,
}
impl ResourceVector {
    pub fn validate(self) -> Result<Self, OrbitError> {
        if self.cpu_millis == 0 || self.memory_bytes == 0 {
            return Err(OrbitError::InvalidResources("CPU and memory requests must be non-zero".to_owned()));
        }
        Ok(self)
    }
    pub fn fits_within(self, capacity: Self) -> bool {
        self.cpu_millis <= capacity.cpu_millis && self.memory_bytes <= capacity.memory_bytes && self.disk_bytes <= capacity.disk_bytes
    }
    pub fn saturating_add(self, other: Self) -> Self {
        Self {
            cpu_millis: self.cpu_millis.saturating_add(other.cpu_millis),
            memory_bytes: self.memory_bytes.saturating_add(other.memory_bytes),
            disk_bytes: self.disk_bytes.saturating_add(other.disk_bytes),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FencingToken { pub term: u64, pub index: u64 }
impl Ord for FencingToken {
    fn cmp(&self, other: &Self) -> Ordering { (self.term, self.index).cmp(&(other.term, other.index)) }
}
impl PartialOrd for FencingToken {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ContainerPhase { Pending, Starting, Running, Stopping, Stopped, Failed }

pub fn validate_transition(from: ContainerPhase, to: ContainerPhase) -> Result<(), OrbitError> {
    let allowed = matches!((from, to),
        (ContainerPhase::Pending, ContainerPhase::Starting)
        | (ContainerPhase::Pending, ContainerPhase::Failed)
        | (ContainerPhase::Starting, ContainerPhase::Running)
        | (ContainerPhase::Starting, ContainerPhase::Failed)
        | (ContainerPhase::Running, ContainerPhase::Stopping)
        | (ContainerPhase::Running, ContainerPhase::Failed)
        | (ContainerPhase::Stopping, ContainerPhase::Stopped)
        | (ContainerPhase::Stopping, ContainerPhase::Failed)
        | (ContainerPhase::Failed, ContainerPhase::Pending)
        | (ContainerPhase::Stopped, ContainerPhase::Pending));
    if allowed { Ok(()) } else { Err(OrbitError::InvalidTransition { from, to }) }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn identifier_rejects_path_separators() {
        assert!(Identifier::new("web-01").is_ok());
        assert!(Identifier::new("../host").is_err());
    }
    #[test] fn fencing_tokens_order_by_term_then_index() {
        assert!(FencingToken { term: 3, index: 1 } > FencingToken { term: 2, index: 99 });
        assert!(FencingToken { term: 3, index: 2 } > FencingToken { term: 3, index: 1 });
    }
    #[test] fn state_machine_rejects_running_to_pending() {
        assert!(validate_transition(ContainerPhase::Running, ContainerPhase::Pending).is_err());
    }
}
