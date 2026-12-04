#![deny(warnings)]
use orbit_core::{FencingToken, OrbitError};
use rusqlite::{params, Connection, OptionalExtension};
use std::path::Path;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AgentStoreError {
    #[error("SQLite error: {0}")] Sql(#[from] rusqlite::Error),
    #[error(transparent)] Orbit(#[from] OrbitError),
    #[error("fencing token exceeds SQLite integer range")] TokenRange,
}

pub struct NodeStore { connection: Connection }
impl NodeStore {
    pub fn open(path: &Path) -> Result<Self, AgentStoreError> {
        let connection = Connection::open(path)?;
        connection.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=FULL;
             PRAGMA foreign_keys=ON;
             CREATE TABLE IF NOT EXISTS fencing (
                 resource TEXT PRIMARY KEY NOT NULL,
                 term INTEGER NOT NULL,
                 log_index INTEGER NOT NULL
             );"
        )?;
        Ok(Self { connection })
    }

    pub fn apply_fence(&mut self, resource: &str, received: FencingToken) -> Result<(), AgentStoreError> {
        let term = i64::try_from(received.term).map_err(|_| AgentStoreError::TokenRange)?;
        let index = i64::try_from(received.index).map_err(|_| AgentStoreError::TokenRange)?;
        let transaction = self.connection.transaction()?;
        let current: Option<(i64, i64)> = transaction.query_row(
            "SELECT term, log_index FROM fencing WHERE resource = ?1",
            params![resource],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?;
        if let Some((current_term, current_index)) = current {
            let current_token = FencingToken { term: current_term as u64, index: current_index as u64 };
            if received <= current_token {
                return Err(OrbitError::StaleFence { resource: resource.to_owned(), received, current: current_token }.into());
            }
            transaction.execute("UPDATE fencing SET term=?1, log_index=?2 WHERE resource=?3", params![term, index, resource])?;
        } else {
            transaction.execute("INSERT INTO fencing(resource, term, log_index) VALUES (?1, ?2, ?3)", params![resource, term, index])?;
        }
        transaction.commit()?;
        Ok(())
    }

    pub fn current_fence(&self, resource: &str) -> Result<Option<FencingToken>, AgentStoreError> {
        let current: Option<(i64, i64)> = self.connection.query_row(
            "SELECT term, log_index FROM fencing WHERE resource=?1",
            params![resource],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?;
        Ok(current.map(|(term, index)| FencingToken { term: term as u64, index: index as u64 }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn persistent_fencing_rejects_old_leader_tokens() {
        let mut store = NodeStore::open(Path::new(":memory:")).expect("store");
        store.apply_fence("volume-a", FencingToken { term: 4, index: 7 }).expect("first token");
        let stale = store.apply_fence("volume-a", FencingToken { term: 4, index: 6 });
        assert!(matches!(stale, Err(AgentStoreError::Orbit(OrbitError::StaleFence { .. }))));
    }
}
