#![deny(warnings)]

pub mod raft;
pub use raft::*;
use orbit_core::FencingToken;
use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use thiserror::Error;

const MAGIC: [u8; 4] = *b"ORBW";
const HEADER_LEN: usize = 28;
const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum WalError {
    #[error("WAL I/O error: {0}")] Io(#[from] io::Error),
    #[error("WAL record checksum mismatch at byte offset {0}")] Checksum(u64),
    #[error("WAL record sequence is not strictly increasing")] Sequence,
    #[error("WAL record exceeds configured maximum")] TooLarge,
    #[error("append is only permitted on a leader")] NotLeader,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalRecord { pub term: u64, pub index: u64, pub payload: Vec<u8> }
#[derive(Debug)]
pub struct Wal { path: PathBuf, file: File, records: Vec<WalRecord> }

impl Wal {
    pub fn open(path: &Path) -> Result<Self, WalError> {
        let mut file = OpenOptions::new().create(true).truncate(false).read(true).write(true).open(path)?;
        let records = recover(&mut file)?;
        file.seek(SeekFrom::End(0))?;
        Ok(Self { path: path.to_path_buf(), file, records })
    }
    pub fn records(&self) -> &[WalRecord] { &self.records }
    pub fn append(&mut self, term: u64, index: u64, payload: &[u8]) -> Result<(), WalError> {
        if payload.len() > MAX_RECORD_BYTES || payload.len() > u32::MAX as usize { return Err(WalError::TooLarge); }
        if let Some(last) = self.records.last()
            && (index <= last.index || term < last.term)
        {
            return Err(WalError::Sequence);
        }
        let mut header = Vec::with_capacity(HEADER_LEN);
        header.extend_from_slice(&MAGIC);
        header.extend_from_slice(&term.to_le_bytes());
        header.extend_from_slice(&index.to_le_bytes());
        header.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        header.extend_from_slice(&crc32fast::hash(payload).to_le_bytes());
        let start = self.file.seek(SeekFrom::End(0))?;
        let write_result = self.file.write_all(&header)
            .and_then(|()| self.file.write_all(payload))
            .and_then(|()| self.file.sync_data());
        if let Err(error) = write_result {
            self.file.set_len(start)?;
            self.file.seek(SeekFrom::End(0))?;
            let _ = self.file.sync_data();
            return Err(WalError::Io(error));
        }
        self.records.push(WalRecord { term, index, payload: payload.to_vec() });
        Ok(())
    }
    /// Atomically truncate an uncommitted suffix, preserving the last complete frame.
    pub fn truncate_suffix(&mut self, first_removed_index: u64) -> Result<(), WalError> {
        let retained = self.records
            .iter()
            .filter(|record| record.index < first_removed_index)
            .cloned()
            .collect::<Vec<_>>();
        self.rewrite_atomically(retained)
    }

    /// Atomically remove records covered by a durable snapshot.
    pub fn compact_prefix(&mut self, through_index: u64) -> Result<(), WalError> {
        let retained = self.records
            .iter()
            .filter(|record| record.index > through_index)
            .cloned()
            .collect::<Vec<_>>();
        self.rewrite_atomically(retained)
    }

    fn rewrite_atomically(&mut self, retained: Vec<WalRecord>) -> Result<(), WalError> {
        let parent = self.path.parent().unwrap_or_else(|| Path::new("."));
        let file_name = self.path.file_name()
            .ok_or_else(|| WalError::Io(io::Error::new(io::ErrorKind::InvalidInput, "WAL path has no filename")))?;
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        let temporary = parent.join(format!(".{}.rewrite.{}.{nonce:x}", file_name.to_string_lossy(), std::process::id()));
        let mut replacement = OpenOptions::new().write(true).create_new(true).open(&temporary)?;
        let write_result = (|| {
            for record in &retained {
                if record.payload.len() > MAX_RECORD_BYTES || record.payload.len() > u32::MAX as usize {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, "WAL record exceeds configured maximum"));
                }
                let mut header = Vec::with_capacity(HEADER_LEN);
                header.extend_from_slice(&MAGIC);
                header.extend_from_slice(&record.term.to_le_bytes());
                header.extend_from_slice(&record.index.to_le_bytes());
                header.extend_from_slice(&(record.payload.len() as u32).to_le_bytes());
                header.extend_from_slice(&crc32fast::hash(&record.payload).to_le_bytes());
                replacement.write_all(&header)?;
                replacement.write_all(&record.payload)?;
            }
            replacement.sync_all()?;
            std::fs::rename(&temporary, &self.path)?;
            File::open(parent)?.sync_all()?;
            Ok::<(), io::Error>(())
        })();
        if let Err(error) = write_result {
            let _ = std::fs::remove_file(&temporary);
            return Err(WalError::Io(error));
        }
        self.file = OpenOptions::new().read(true).write(true).open(&self.path)?;
        self.file.seek(SeekFrom::End(0))?;
        self.records = retained;
        Ok(())
    }

}

fn read_until_eof(reader: &mut File, buffer: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buffer.len() {
        match reader.read(&mut buffer[filled..]) {
            Ok(0) => break,
            Ok(count) => filled += count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(filled)
}

fn recover(file: &mut File) -> Result<Vec<WalRecord>, WalError> {
    file.seek(SeekFrom::Start(0))?;
    let mut records: Vec<WalRecord> = Vec::new();
    loop {
        let offset = file.stream_position()?;
        let mut header = [0_u8; HEADER_LEN];
        let header_bytes = read_until_eof(file, &mut header)?;
        if header_bytes == 0 { break; }
        if header_bytes != HEADER_LEN {
            file.set_len(offset)?;
            file.sync_data()?;
            break;
        }
        if header[0..4] != MAGIC { return Err(WalError::Io(io::Error::new(io::ErrorKind::InvalidData, "invalid WAL magic"))); }
        let term = u64::from_le_bytes(header[4..12].try_into().map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?);
        let index = u64::from_le_bytes(header[12..20].try_into().map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?);
        let length = u32::from_le_bytes(header[20..24].try_into().map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?) as usize;
        let checksum = u32::from_le_bytes(header[24..28].try_into().map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?);
        if length > MAX_RECORD_BYTES { return Err(WalError::TooLarge); }
        let mut payload = vec![0_u8; length];
        let payload_bytes = read_until_eof(file, &mut payload)?;
        if payload_bytes != length {
            file.set_len(offset)?;
            file.sync_data()?;
            break;
        }
        if crc32fast::hash(&payload) != checksum { return Err(WalError::Checksum(offset)); }
        if let Some(last) = records.last()
            && (index <= last.index || term < last.term)
        {
            return Err(WalError::Sequence);
        }
        records.push(WalRecord { term, index, payload });
    }
    file.seek(SeekFrom::End(0))?;
    Ok(records)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role { Follower, Candidate, Leader }

#[derive(Clone, Debug)]
pub struct RaftNode {
    id: String,
    members: usize,
    term: u64,
    voted_for: Option<String>,
    role: Role,
    votes: HashSet<String>,
    committed_index: u64,
}

impl RaftNode {
    pub fn new(id: impl Into<String>, members: usize) -> io::Result<Self> {
        let id = id.into();
        if id.is_empty() || members == 0 || members & 1 == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "node ID and odd non-zero membership are required"));
        }
        Ok(Self {
            id, members, term: 0, voted_for: None, role: Role::Follower,
            votes: HashSet::new(), committed_index: 0,
        })
    }

    pub fn start_pre_vote(&self) -> u64 { self.term.saturating_add(1) }

    pub fn start_election(&mut self) -> u64 {
        self.term = self.term.saturating_add(1);
        self.role = Role::Candidate;
        self.voted_for = Some(self.id.clone());
        self.votes.clear();
        self.votes.insert(self.id.clone());
        self.term
    }

    /// Record a granted vote once per voter and term. The transport must authenticate voter IDs.
    pub fn record_vote(&mut self, voter_id: &str, term: u64, granted: bool) -> bool {
        if self.role != Role::Candidate || term != self.term || !granted { return false; }
        if !self.votes.insert(voter_id.to_owned()) { return false; }
        if self.votes.len() > self.members / 2 {
            self.role = Role::Leader;
            return true;
        }
        false
    }

    pub fn grant_vote(
        &mut self,
        term: u64,
        candidate_id: &str,
        candidate_last_log_term: u64,
        candidate_last_log_index: u64,
        local_last_log_term: u64,
        local_last_log_index: u64,
    ) -> bool {
        if term < self.term { return false; }
        if term > self.term { self.observe_higher_term(term); }
        let candidate_up_to_date = candidate_last_log_term > local_last_log_term
            || (candidate_last_log_term == local_last_log_term && candidate_last_log_index >= local_last_log_index);
        let vote_available = self.voted_for.as_deref().is_none_or(|voted| voted == candidate_id);
        if candidate_up_to_date && vote_available {
            self.voted_for = Some(candidate_id.to_owned());
            self.role = Role::Follower;
            true
        } else {
            false
        }
    }

    pub fn observe_higher_term(&mut self, term: u64) {
        if term > self.term {
            self.term = term;
            self.voted_for = None;
            self.role = Role::Follower;
            self.votes.clear();
        }
    }

    pub fn role(&self) -> Role { self.role }
    pub fn term(&self) -> u64 { self.term }
    pub fn committed_index(&self) -> u64 { self.committed_index }
    pub fn fencing_token(&self, index: u64) -> FencingToken { FencingToken { term: self.term, index } }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn temp_path() -> std::path::PathBuf {
        std::env::temp_dir().join(format!("orbit-wal-{}-{}.wal", std::process::id(), std::thread::current().name().unwrap_or("test")))
    }
    #[test]
    fn wal_recovers_records_and_truncates_torn_tail() {
        let path = temp_path();
        let _ = std::fs::remove_file(&path);
        {
            let mut wal = Wal::open(&path).expect("open WAL");
            wal.append(1, 1, b"create workload").expect("append");
        }
        OpenOptions::new().append(true).open(&path).expect("open tail").write_all(b"OR").expect("write torn tail");
        let wal = Wal::open(&path).expect("recover WAL");
        assert_eq!(wal.records().len(), 1);
        assert_eq!(wal.records()[0].payload, b"create workload");
        std::fs::remove_file(path).expect("remove WAL");
    }
    #[test]
    fn election_requires_quorum_and_ignores_duplicate_vote_messages() {
        let mut node = RaftNode::new("node-a", 5).expect("node");
        let term = node.start_election();
        assert!(!node.record_vote("node-b", term, true));
        assert!(!node.record_vote("node-b", term, true));
        assert!(!node.record_vote("node-b", term, true));
        assert!(node.record_vote("node-c", term, true));
        assert_eq!(node.role(), Role::Leader);
    }
    #[test]
    fn a_voter_never_grants_two_candidates_in_one_term() {
        let mut voter = RaftNode::new("node-voter", 3).expect("node");
        assert!(voter.grant_vote(1, "candidate-a", 2, 4, 1, 7));
        assert!(!voter.grant_vote(1, "candidate-b", 3, 8, 1, 7));
        assert!(voter.grant_vote(2, "candidate-b", 3, 8, 1, 7));
    }
}
