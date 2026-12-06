#![deny(warnings)]

use crate::{Wal, WalError, WalRecord};
use orbit_core::FencingToken;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use thiserror::Error;

const HARD_STATE_MAGIC: [u8; 4] = *b"ORBH";
const SNAPSHOT_MAGIC: [u8; 8] = *b"ORBSNP01";
const MAX_SNAPSHOT_BYTES: usize = 128 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum RaftError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("WAL error: {0}")]
    Wal(#[from] WalError),
    #[error("invalid Raft configuration: {0}")]
    InvalidConfig(String),
    #[error("operation requires leader role")]
    NotLeader,
    #[error("peer is not a member: {0}")]
    UnknownPeer(String),
    #[error("log index is not committed")]
    NotCommitted,
    #[error("fencing token exceeds packed 32-bit term/index range")]
    FencingRange,
    #[error("snapshot is invalid: {0}")]
    InvalidSnapshot(String),
    #[error("snapshot transfer metadata changed during streaming")]
    SnapshotMetadataChanged,
    #[error("snapshot chunks are not contiguous")]
    SnapshotOffset,
    #[error("snapshot transfer exceeds configured maximum")]
    SnapshotTooLarge,
    #[error("log invariant violated: {0}")]
    LogInvariant(String),
}

#[derive(Clone, Debug)]
pub struct RaftConfig {
    pub id: String,
    /// All voting members except this node.
    pub peers: Vec<String>,
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub heartbeat_interval_ms: u64,
    pub random_seed: u64,
}

impl RaftConfig {
    pub fn validate(&self) -> Result<(), RaftError> {
        if self.id.is_empty() {
            return Err(RaftError::InvalidConfig("node ID is empty".to_owned()));
        }
        if self.peers.iter().any(|peer| peer.is_empty() || peer == &self.id) {
            return Err(RaftError::InvalidConfig("peer IDs must be non-empty and exclude self".to_owned()));
        }
        let members: HashSet<&str> = self.peers.iter().map(String::as_str).collect();
        if members.len() != self.peers.len() {
            return Err(RaftError::InvalidConfig("duplicate peer ID".to_owned()));
        }
        if (self.peers.len() + 1).is_multiple_of(2) {
            return Err(RaftError::InvalidConfig("voting membership must be odd".to_owned()));
        }
        if self.election_timeout_min_ms == 0
            || self.election_timeout_max_ms < self.election_timeout_min_ms
            || self.heartbeat_interval_ms == 0
            || self.heartbeat_interval_ms >= self.election_timeout_min_ms
        {
            return Err(RaftError::InvalidConfig("invalid election/heartbeat timing bounds".to_owned()));
        }
        Ok(())
    }

    pub fn members(&self) -> usize {
        self.peers.len() + 1
    }

    pub fn quorum(&self) -> usize {
        self.members() / 2 + 1
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RaftRole {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreVoteRequest {
    pub prospective_term: u64,
    pub candidate_id: String,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreVoteResponse {
    pub term: u64,
    pub vote_granted: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RequestVoteRequest {
    pub term: u64,
    pub candidate_id: String,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RequestVoteResponse {
    pub term: u64,
    pub vote_granted: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AppendEntriesRequest {
    pub term: u64,
    pub leader_id: String,
    pub previous_log_index: u64,
    pub previous_log_term: u64,
    pub entries: Vec<WalRecord>,
    pub leader_commit: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AppendEntriesResponse {
    pub term: u64,
    pub success: bool,
    pub match_index: u64,
    pub conflict_index: u64,
    pub conflict_term: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadIndexRequest {
    pub term: u64,
    pub context: u64,
    pub commit_index: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Snapshot {
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub state: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstallSnapshotRequest {
    pub term: u64,
    pub leader_id: String,
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub offset: u64,
    pub total_length: u64,
    pub checksum: u32,
    pub data: Vec<u8>,
    pub done: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstallSnapshotResponse {
    pub term: u64,
    pub accepted: bool,
    pub next_offset: u64,
}

#[derive(Clone, Debug)]
struct SnapshotAssembly {
    term: u64,
    leader_id: String,
    last_included_index: u64,
    last_included_term: u64,
    total_length: u64,
    checksum: u32,
    data: Vec<u8>,
}

#[derive(Clone, Debug)]
struct ReadContext {
    term: u64,
    index: u64,
    acknowledgements: HashSet<String>,
}

#[derive(Debug)]
pub struct RaftEngine {
    config: RaftConfig,
    directory: PathBuf,
    wal: Wal,
    role: RaftRole,
    current_term: u64,
    voted_for: Option<String>,
    leader_id: Option<String>,
    snapshot: Snapshot,
    log: Vec<WalRecord>,
    commit_index: u64,
    last_applied: u64,
    pre_votes: HashSet<String>,
    votes: HashSet<String>,
    next_index: HashMap<String, u64>,
    match_index: HashMap<String, u64>,
    read_contexts: HashMap<u64, ReadContext>,
    pending_snapshot: Option<SnapshotAssembly>,
    state_machine: Vec<u8>,
    applied_entries: Vec<WalRecord>,
    random_state: u64,
    election_deadline_ms: u64,
    last_heartbeat_ms: Option<u64>,
    last_append_sent_ms: u64,
    election_round_term: u64,
}

impl RaftEngine {
    pub fn open(config: RaftConfig, directory: &Path, now_ms: u64) -> Result<Self, RaftError> {
        config.validate()?;
        fs::create_dir_all(directory)?;
        let snapshot_path = directory.join("snapshot.bin");
        let snapshot = read_snapshot(&snapshot_path)?.unwrap_or(Snapshot {
            last_included_index: 0,
            last_included_term: 0,
            state: Vec::new(),
        });
        let mut wal = Wal::open(&directory.join("raft.wal"))?;
        if snapshot.last_included_index > 0 {
            wal.compact_prefix(snapshot.last_included_index)?;
        }
        let log = wal
            .records()
            .iter()
            .filter(|entry| entry.index > snapshot.last_included_index)
            .cloned()
            .collect::<Vec<_>>();
        validate_log(snapshot.last_included_index, &log)?;

        let (persisted_term, persisted_vote) = read_hard_state(&directory.join("hard-state.bin"))?
            .unwrap_or((snapshot.last_included_term, None));
        let current_term = persisted_term.max(snapshot.last_included_term);
        let voted_for = if current_term == persisted_term { persisted_vote } else { None };
        let mut random_state = config.random_seed;
        if random_state == 0 {
            random_state = 0x9e37_79b9_7f4a_7c15;
        }
        let mut engine = Self {
            config,
            directory: directory.to_path_buf(),
            wal,
            role: RaftRole::Follower,
            current_term,
            voted_for,
            leader_id: None,
            snapshot: snapshot.clone(),
            log,
            commit_index: snapshot.last_included_index,
            last_applied: snapshot.last_included_index,
            pre_votes: HashSet::new(),
            votes: HashSet::new(),
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            read_contexts: HashMap::new(),
            pending_snapshot: None,
            state_machine: snapshot.state,
            applied_entries: Vec::new(),
            random_state,
            election_deadline_ms: now_ms,
            last_heartbeat_ms: None,
            last_append_sent_ms: 0,
            election_round_term: 0,
        };
        engine.reset_election_deadline(now_ms);
        Ok(engine)
    }

    pub fn id(&self) -> &str {
        &self.config.id
    }

    pub fn role(&self) -> RaftRole {
        self.role
    }

    pub fn current_term(&self) -> u64 {
        self.current_term
    }

    pub fn leader_id(&self) -> Option<&str> {
        self.leader_id.as_deref()
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    pub fn quorum_size(&self) -> usize {
        self.config.quorum()
    }

    pub fn member_count(&self) -> usize {
        self.config.members()
    }

    pub fn last_applied(&self) -> u64 {
        self.last_applied
    }

    pub fn last_log_index(&self) -> u64 {
        self.log.last().map_or(self.snapshot.last_included_index, |entry| entry.index)
    }

    pub fn last_log_term(&self) -> u64 {
        self.log.last().map_or(self.snapshot.last_included_term, |entry| entry.term)
    }

    pub fn log(&self) -> &[WalRecord] {
        &self.log
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    pub fn state_machine(&self) -> &[u8] {
        &self.state_machine
    }

    /// Drain newly committed entries for the application state-machine worker.
    pub fn drain_applied(&mut self) -> Vec<WalRecord> {
        std::mem::take(&mut self.applied_entries)
    }

    fn majority(&self, count: usize) -> bool {
        count >= self.config.quorum()
    }

    fn next_random(&mut self) -> u64 {
        let mut value = self.random_state;
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        self.random_state = value;
        value
    }

    fn reset_election_deadline(&mut self, now_ms: u64) {
        let width = self.config.election_timeout_max_ms - self.config.election_timeout_min_ms + 1;
        let timeout = self.config.election_timeout_min_ms + self.next_random() % width;
        self.election_deadline_ms = now_ms.saturating_add(timeout);
    }

    pub fn election_deadline_ms(&self) -> u64 {
        self.election_deadline_ms
    }

    pub fn tick(&mut self, now_ms: u64) -> Result<Option<PreVoteRequest>, RaftError> {
        if self.role == RaftRole::Leader {
            return Ok(None);
        }
        if now_ms < self.election_deadline_ms {
            return Ok(None);
        }
        Ok(Some(self.begin_pre_vote(now_ms)?))
    }

    pub fn begin_pre_vote(&mut self, now_ms: u64) -> Result<PreVoteRequest, RaftError> {
        self.role = RaftRole::PreCandidate;
        self.election_round_term = self.current_term.saturating_add(1);
        self.pre_votes.clear();
        self.pre_votes.insert(self.config.id.clone());
        self.reset_election_deadline(now_ms);
        let request = PreVoteRequest {
            prospective_term: self.election_round_term,
            candidate_id: self.config.id.clone(),
            last_log_index: self.last_log_index(),
            last_log_term: self.last_log_term(),
        };
        if self.majority(self.pre_votes.len()) {
            self.start_election(now_ms)?;
        }
        Ok(request)
    }

    pub fn handle_pre_vote_request(&self, request: &PreVoteRequest, now_ms: u64) -> PreVoteResponse {
        let heard_leader_recently = self.last_heartbeat_ms.is_some_and(|last| {
            now_ms.saturating_sub(last) < self.config.election_timeout_min_ms
        });
        let log_is_current = request.last_log_term > self.last_log_term()
            || (request.last_log_term == self.last_log_term()
                && request.last_log_index >= self.last_log_index());
        PreVoteResponse {
            term: self.current_term,
            vote_granted: request.prospective_term >= self.current_term.saturating_add(1)
                && log_is_current
                && !heard_leader_recently,
        }
    }

    pub fn record_pre_vote_response(
        &mut self,
        peer: &str,
        prospective_term: u64,
        response: &PreVoteResponse,
        now_ms: u64,
    ) -> Result<Option<RequestVoteRequest>, RaftError> {
        self.ensure_peer(peer)?;
        if response.term > self.current_term {
            self.become_follower(response.term, None)?;
            return Ok(None);
        }
        if self.role != RaftRole::PreCandidate
            || prospective_term != self.election_round_term
            || !response.vote_granted
        {
            return Ok(None);
        }
        if !self.pre_votes.insert(peer.to_owned()) {
            return Ok(None);
        }
        if self.majority(self.pre_votes.len()) {
            return self.start_election(now_ms).map(Some);
        }
        Ok(None)
    }

    pub fn start_election(&mut self, now_ms: u64) -> Result<RequestVoteRequest, RaftError> {
        self.current_term = self.current_term.saturating_add(1);
        self.role = RaftRole::Candidate;
        self.leader_id = None;
        self.voted_for = Some(self.config.id.clone());
        self.votes.clear();
        self.votes.insert(self.config.id.clone());
        self.persist_hard_state()?;
        self.reset_election_deadline(now_ms);
        let request = RequestVoteRequest {
            term: self.current_term,
            candidate_id: self.config.id.clone(),
            last_log_index: self.last_log_index(),
            last_log_term: self.last_log_term(),
        };
        if self.majority(self.votes.len()) {
            self.become_leader(now_ms)?;
        }
        Ok(request)
    }

    pub fn handle_request_vote(&mut self, request: &RequestVoteRequest, now_ms: u64) -> Result<RequestVoteResponse, RaftError> {
        if request.term < self.current_term {
            return Ok(RequestVoteResponse { term: self.current_term, vote_granted: false });
        }
        if request.term > self.current_term {
            self.become_follower(request.term, None)?;
        }
        let log_is_current = request.last_log_term > self.last_log_term()
            || (request.last_log_term == self.last_log_term()
                && request.last_log_index >= self.last_log_index());
        let can_vote = self.voted_for.as_deref().is_none_or(|candidate| candidate == request.candidate_id);
        let vote_granted = log_is_current && can_vote;
        if vote_granted {
            self.voted_for = Some(request.candidate_id.clone());
            self.leader_id = None;
            self.role = RaftRole::Follower;
            self.persist_hard_state()?;
            self.reset_election_deadline(now_ms);
        }
        Ok(RequestVoteResponse { term: self.current_term, vote_granted })
    }

    pub fn record_vote_response(
        &mut self,
        peer: &str,
        response: &RequestVoteResponse,
        now_ms: u64,
    ) -> Result<bool, RaftError> {
        self.ensure_peer(peer)?;
        if response.term > self.current_term {
            self.become_follower(response.term, None)?;
            return Ok(false);
        }
        if self.role != RaftRole::Candidate || response.term != self.current_term || !response.vote_granted {
            return Ok(false);
        }
        self.votes.insert(peer.to_owned());
        if self.majority(self.votes.len()) {
            self.become_leader(now_ms)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn become_leader(&mut self, now_ms: u64) -> Result<(), RaftError> {
        self.role = RaftRole::Leader;
        self.leader_id = Some(self.config.id.clone());
        self.pre_votes.clear();
        self.votes.clear();
        self.read_contexts.clear();
        let next = self.last_log_index().saturating_add(1);
        self.next_index.clear();
        self.match_index.clear();
        for peer in &self.config.peers {
            self.next_index.insert(peer.clone(), next);
            self.match_index.insert(peer.clone(), self.snapshot.last_included_index);
        }
        self.match_index.insert(self.config.id.clone(), next.saturating_sub(1));
        self.last_append_sent_ms = now_ms;
        // A current-term no-op permits a newly elected leader to commit prior-term entries.
        self.append_local_entry(Vec::new())?;
        self.advance_commit_index()?;
        Ok(())
    }

    fn become_follower(&mut self, term: u64, leader: Option<String>) -> Result<(), RaftError> {
        if term > self.current_term {
            self.current_term = term;
            self.voted_for = None;
            self.persist_hard_state()?;
        }
        self.role = RaftRole::Follower;
        self.leader_id = leader;
        self.votes.clear();
        self.pre_votes.clear();
        self.next_index.clear();
        self.match_index.clear();
        self.read_contexts.clear();
        Ok(())
    }

    pub fn append_client_command(&mut self, command: Vec<u8>) -> Result<u64, RaftError> {
        if self.role != RaftRole::Leader {
            return Err(RaftError::NotLeader);
        }
        let entry = self.append_local_entry(command)?;
        self.advance_commit_index()?;
        Ok(entry.index)
    }

    fn append_local_entry(&mut self, command: Vec<u8>) -> Result<WalRecord, RaftError> {
        let index = self.last_log_index().saturating_add(1);
        let record = WalRecord { term: self.current_term, index, payload: command };
        self.wal.append(record.term, record.index, &record.payload)?;
        self.log.push(record.clone());
        self.match_index.insert(self.config.id.clone(), index);
        Ok(record)
    }

    pub fn append_entries_for(&self, peer: &str, maximum_entries: usize) -> Result<AppendEntriesRequest, RaftError> {
        self.ensure_peer(peer)?;
        if self.role != RaftRole::Leader {
            return Err(RaftError::NotLeader);
        }
        let next = self.next_index.get(peer).copied().unwrap_or_else(|| self.last_log_index().saturating_add(1));
        if next <= self.snapshot.last_included_index {
            return Err(RaftError::InvalidSnapshot("peer requires snapshot transfer".to_owned()));
        }
        let previous_log_index = next.saturating_sub(1);
        let previous_log_term = self.term_at(previous_log_index).ok_or_else(|| {
            RaftError::LogInvariant(format!("missing previous term at index {previous_log_index}"))
        })?;
        let start = next.saturating_sub(self.snapshot.last_included_index + 1) as usize;
        let entries = self.log.iter().skip(start).take(maximum_entries).cloned().collect();
        Ok(AppendEntriesRequest {
            term: self.current_term,
            leader_id: self.config.id.clone(),
            previous_log_index,
            previous_log_term,
            entries,
            leader_commit: self.commit_index,
        })
    }

    pub fn heartbeat_for(&self, peer: &str) -> Result<AppendEntriesRequest, RaftError> {
        self.append_entries_for(peer, 0)
    }

    pub fn handle_append_entries(
        &mut self,
        request: &AppendEntriesRequest,
        now_ms: u64,
    ) -> Result<AppendEntriesResponse, RaftError> {
        if request.term < self.current_term {
            return Ok(AppendEntriesResponse {
                term: self.current_term,
                success: false,
                match_index: self.last_log_index(),
                conflict_index: self.last_log_index().saturating_add(1),
                conflict_term: None,
            });
        }
        if request.term > self.current_term || self.role != RaftRole::Follower {
            self.become_follower(request.term, Some(request.leader_id.clone()))?;
        } else {
            self.leader_id = Some(request.leader_id.clone());
        }
        self.last_heartbeat_ms = Some(now_ms);
        self.reset_election_deadline(now_ms);

        if request.previous_log_index < self.snapshot.last_included_index {
            return Ok(AppendEntriesResponse {
                term: self.current_term,
                success: false,
                match_index: self.snapshot.last_included_index,
                conflict_index: self.snapshot.last_included_index.saturating_add(1),
                conflict_term: None,
            });
        }
        let local_previous_term = self.term_at(request.previous_log_index);
        if local_previous_term != Some(request.previous_log_term) {
            let conflict_term = local_previous_term;
            let conflict_index = conflict_term.map_or_else(
                || self.last_log_index().saturating_add(1),
                |term| self.first_index_of_term(term),
            );
            return Ok(AppendEntriesResponse {
                term: self.current_term,
                success: false,
                match_index: self.last_log_index(),
                conflict_index,
                conflict_term,
            });
        }

        let mut expected_index = request.previous_log_index.saturating_add(1);
        for entry in &request.entries {
            if entry.index != expected_index || entry.term > request.term {
                return Err(RaftError::LogInvariant("AppendEntries entries are not contiguous or exceed leader term".to_owned()));
            }
            expected_index = expected_index.saturating_add(1);
        }

        for incoming in &request.entries {
            if incoming.index <= self.last_log_index() {
                let existing_term = self.term_at(incoming.index);
                if existing_term == Some(incoming.term) {
                    continue;
                }
                if incoming.index <= self.commit_index {
                    return Err(RaftError::LogInvariant("leader attempted to overwrite a committed entry".to_owned()));
                }
                self.truncate_suffix(incoming.index)?;
            }
            let expected = self.last_log_index().saturating_add(1);
            if incoming.index != expected {
                return Err(RaftError::LogInvariant(format!("expected log index {expected}, received {}", incoming.index)));
            }
            self.wal.append(incoming.term, incoming.index, &incoming.payload)?;
            self.log.push(incoming.clone());
        }

        let matched = request.entries.last().map_or(request.previous_log_index, |entry| entry.index);
        if request.leader_commit > self.commit_index {
            self.commit_index = request.leader_commit.min(self.last_log_index());
            self.apply_committed();
        }
        Ok(AppendEntriesResponse {
            term: self.current_term,
            success: true,
            match_index: matched,
            conflict_index: 0,
            conflict_term: None,
        })
    }

    pub fn record_snapshot_response(&mut self, peer: &str, match_index: u64) -> Result<bool, RaftError> {
        self.ensure_peer(peer)?;
        if self.role != RaftRole::Leader {
            return Ok(false);
        }
        let matched = match_index.min(self.snapshot.last_included_index);
        let previous = self.match_index.get(peer).copied().unwrap_or(0);
        if matched > previous {
            self.match_index.insert(peer.to_owned(), matched);
            self.next_index.insert(peer.to_owned(), matched.saturating_add(1));
        }
        self.advance_commit_index()
    }

    pub fn record_append_response(
        &mut self,
        peer: &str,
        response: &AppendEntriesResponse,
    ) -> Result<bool, RaftError> {
        self.ensure_peer(peer)?;
        if response.term > self.current_term {
            self.become_follower(response.term, None)?;
            return Ok(false);
        }
        if self.role != RaftRole::Leader || response.term != self.current_term {
            return Ok(false);
        }
        if response.success {
            let current = self.match_index.get(peer).copied().unwrap_or(0);
            let matched = current.max(response.match_index.min(self.last_log_index()));
            self.match_index.insert(peer.to_owned(), matched);
            self.next_index.insert(peer.to_owned(), matched.saturating_add(1));
            self.advance_commit_index()
        } else {
            let next = if let Some(conflict_term) = response.conflict_term {
                self.last_index_of_term(conflict_term)
                    .map_or(response.conflict_index, |index| index.saturating_add(1))
            } else {
                response.conflict_index
            };
            let old = self.next_index.get(peer).copied().unwrap_or_else(|| self.last_log_index().saturating_add(1));
            self.next_index.insert(peer.to_owned(), next.max(1).min(old.saturating_sub(1).max(1)));
            Ok(false)
        }
    }

    fn advance_commit_index(&mut self) -> Result<bool, RaftError> {
        if self.role != RaftRole::Leader {
            return Ok(false);
        }
        let mut replicated = Vec::with_capacity(self.config.members());
        replicated.push(self.last_log_index());
        for peer in &self.config.peers {
            replicated.push(self.match_index.get(peer).copied().unwrap_or(self.snapshot.last_included_index));
        }
        replicated.sort_unstable_by(|left, right| right.cmp(left));
        let candidate = replicated[self.config.quorum() - 1];
        if candidate > self.commit_index && self.term_at(candidate) == Some(self.current_term) {
            self.commit_index = candidate;
            self.apply_committed();
            return Ok(true);
        }
        Ok(false)
    }

    fn apply_committed(&mut self) -> Vec<WalRecord> {
        let mut applied = Vec::new();
        while self.last_applied < self.commit_index {
            let next = self.last_applied.saturating_add(1);
            let Some(entry) = self.entry_at(next).cloned() else {
                break;
            };
            // The core state machine is a deterministic byte log. Higher layers may decode
            // each command into domain transitions; the applied byte stream is snapshottable.
            self.state_machine.extend_from_slice(&entry.payload);
            self.last_applied = next;
            self.applied_entries.push(entry.clone());
            applied.push(entry);
        }
        applied
    }

    pub fn read_index(&mut self, context: u64) -> Result<ReadIndexRequest, RaftError> {
        if self.role != RaftRole::Leader {
            return Err(RaftError::NotLeader);
        }
        // Raft requires a leader to commit an entry from its own term before
        // using quorum heartbeats to serve linearizable reads.
        if self.term_at(self.commit_index) != Some(self.current_term) {
            return Err(RaftError::NotCommitted);
        }
        let mut acknowledgements = HashSet::new();
        acknowledgements.insert(self.config.id.clone());
        let index = self.commit_index;
        if self.majority(acknowledgements.len()) {
            return Ok(ReadIndexRequest { term: self.current_term, context, commit_index: index });
        }
        self.read_contexts.insert(context, ReadContext {
            term: self.current_term,
            index,
            acknowledgements,
        });
        Ok(ReadIndexRequest { term: self.current_term, context, commit_index: index })
    }

    pub fn cancel_read_index(&mut self, context: u64) -> bool {
        self.read_contexts.remove(&context).is_some()
    }

    /// Call only after a same-term heartbeat/AppendEntries response from this peer succeeds.
    pub fn confirm_read_index(
        &mut self,
        peer: &str,
        context: u64,
        response_term: u64,
        heartbeat_success: bool,
    ) -> Result<Option<u64>, RaftError> {
        self.ensure_peer(peer)?;
        let quorum = self.config.quorum();
        let current_term = self.current_term;
        if response_term > self.current_term {
            self.become_follower(response_term, None)?;
            return Ok(None);
        }
        if self.role != RaftRole::Leader || response_term != self.current_term || !heartbeat_success {
            return Ok(None);
        }
        let Some(read) = self.read_contexts.get_mut(&context) else {
            return Ok(None);
        };
        if read.term != current_term {
            self.read_contexts.remove(&context);
            return Ok(None);
        }
        read.acknowledgements.insert(peer.to_owned());
        let ready_index = if read.acknowledgements.len() >= quorum {
            Some(read.index)
        } else {
            None
        };
        if ready_index.is_some() {
            self.read_contexts.remove(&context);
        }
        Ok(ready_index)
    }

    pub fn fencing_token(&self, index: u64) -> Result<FencingToken, RaftError> {
        if index == 0 || index > self.commit_index {
            return Err(RaftError::NotCommitted);
        }
        let term = self.term_at(index).ok_or(RaftError::NotCommitted)?;
        Ok(FencingToken { term, index })
    }

    /// Packed epoch format: high 32 bits are term, low 32 bits are committed log index.
    pub fn fencing_epoch(&self, index: u64) -> Result<u64, RaftError> {
        let token = self.fencing_token(index)?;
        let term = u32::try_from(token.term).map_err(|_| RaftError::FencingRange)?;
        let index = u32::try_from(token.index).map_err(|_| RaftError::FencingRange)?;
        Ok((u64::from(term) << 32) | u64::from(index))
    }

    pub fn create_snapshot(&mut self, index: u64, state: Vec<u8>) -> Result<Snapshot, RaftError> {
        if index > self.last_applied || index < self.snapshot.last_included_index {
            return Err(RaftError::NotCommitted);
        }
        if state.len() > MAX_SNAPSHOT_BYTES {
            return Err(RaftError::SnapshotTooLarge);
        }
        let term = self.term_at(index).ok_or(RaftError::NotCommitted)?;
        let snapshot = Snapshot { last_included_index: index, last_included_term: term, state };
        write_snapshot_atomic(&self.directory.join("snapshot.bin"), &snapshot)?;
        self.wal.compact_prefix(index)?;
        self.log.retain(|entry| entry.index > index);
        self.snapshot = snapshot.clone();
        Ok(snapshot)
    }

    pub fn snapshot_chunks(
        &self,
        offset: u64,
        maximum_bytes: usize,
    ) -> Result<Vec<InstallSnapshotRequest>, RaftError> {
        if self.role != RaftRole::Leader {
            return Err(RaftError::NotLeader);
        }
        if maximum_bytes == 0 {
            return Err(RaftError::InvalidSnapshot("maximum chunk size must be non-zero".to_owned()));
        }
        let checksum = crc32fast::hash(&self.snapshot.state);
        let mut chunks = Vec::new();
        let mut cursor = usize::try_from(offset).map_err(|_| RaftError::SnapshotOffset)?;
        if cursor > self.snapshot.state.len() {
            return Err(RaftError::SnapshotOffset);
        }
        if self.snapshot.state.is_empty() {
            return Ok(vec![InstallSnapshotRequest {
                term: self.current_term,
                leader_id: self.config.id.clone(),
                last_included_index: self.snapshot.last_included_index,
                last_included_term: self.snapshot.last_included_term,
                offset: 0,
                total_length: 0,
                checksum,
                data: Vec::new(),
                done: true,
            }]);
        }
        while cursor < self.snapshot.state.len() {
            let end = cursor.saturating_add(maximum_bytes).min(self.snapshot.state.len());
            chunks.push(InstallSnapshotRequest {
                term: self.current_term,
                leader_id: self.config.id.clone(),
                last_included_index: self.snapshot.last_included_index,
                last_included_term: self.snapshot.last_included_term,
                offset: cursor as u64,
                total_length: self.snapshot.state.len() as u64,
                checksum,
                data: self.snapshot.state[cursor..end].to_vec(),
                done: end == self.snapshot.state.len(),
            });
            cursor = end;
        }
        Ok(chunks)
    }

    pub fn install_snapshot_chunk(
        &mut self,
        request: &InstallSnapshotRequest,
        now_ms: u64,
    ) -> Result<InstallSnapshotResponse, RaftError> {
        if request.term < self.current_term {
            return Ok(InstallSnapshotResponse { term: self.current_term, accepted: false, next_offset: 0 });
        }
        if request.term > self.current_term || self.role != RaftRole::Follower {
            self.become_follower(request.term, Some(request.leader_id.clone()))?;
        }
        self.last_heartbeat_ms = Some(now_ms);
        self.reset_election_deadline(now_ms);
        if request.total_length > MAX_SNAPSHOT_BYTES as u64 {
            self.pending_snapshot = None;
            return Err(RaftError::SnapshotTooLarge);
        }
        if request.offset == 0 {
            self.pending_snapshot = Some(SnapshotAssembly {
                term: request.term,
                leader_id: request.leader_id.clone(),
                last_included_index: request.last_included_index,
                last_included_term: request.last_included_term,
                total_length: request.total_length,
                checksum: request.checksum,
                data: Vec::new(),
            });
        }
        let Some(mut assembly) = self.pending_snapshot.take() else {
            return Err(RaftError::SnapshotOffset);
        };
        if assembly.term != request.term
            || assembly.leader_id != request.leader_id
            || assembly.last_included_index != request.last_included_index
            || assembly.last_included_term != request.last_included_term
            || assembly.total_length != request.total_length
            || assembly.checksum != request.checksum
        {
            return Err(RaftError::SnapshotMetadataChanged);
        }
        if request.offset != assembly.data.len() as u64 {
            self.pending_snapshot = Some(assembly);
            return Err(RaftError::SnapshotOffset);
        }
        assembly.data.extend_from_slice(&request.data);
        if assembly.data.len() as u64 > assembly.total_length {
            return Err(RaftError::SnapshotTooLarge);
        }
        let next_offset = assembly.data.len() as u64;
        if !request.done {
            self.pending_snapshot = Some(assembly);
            return Ok(InstallSnapshotResponse { term: self.current_term, accepted: true, next_offset });
        }
        if next_offset != assembly.total_length || crc32fast::hash(&assembly.data) != assembly.checksum {
            return Err(RaftError::InvalidSnapshot("snapshot length or CRC mismatch".to_owned()));
        }
        if assembly.last_included_index < self.commit_index {
            return Ok(InstallSnapshotResponse { term: self.current_term, accepted: false, next_offset });
        }
        if assembly.last_included_index == self.commit_index
            && self.term_at(assembly.last_included_index) != Some(assembly.last_included_term)
        {
            return Err(RaftError::InvalidSnapshot("snapshot conflicts with committed log term".to_owned()));
        }

        let installed = Snapshot {
            last_included_index: assembly.last_included_index,
            last_included_term: assembly.last_included_term,
            state: assembly.data,
        };
        let keep_suffix = self.term_at(installed.last_included_index) == Some(installed.last_included_term);
        // Snapshot file is durable before the WAL is compacted. On crash, recovery
        // loads the snapshot and drops any old WAL prefix covered by its index.
        write_snapshot_atomic(&self.directory.join("snapshot.bin"), &installed)?;
        self.wal.compact_prefix(installed.last_included_index)?;
        if keep_suffix {
            self.log.retain(|entry| entry.index > installed.last_included_index);
        } else {
            self.wal.truncate_suffix(installed.last_included_index.saturating_add(1))?;
            self.log.clear();
        }
        self.snapshot = installed;
        self.commit_index = self.snapshot.last_included_index;
        self.last_applied = self.snapshot.last_included_index;
        self.state_machine = self.snapshot.state.clone();
        self.applied_entries.clear();
        Ok(InstallSnapshotResponse { term: self.current_term, accepted: true, next_offset })
    }

    pub fn heartbeat_deadline_due(&self, now_ms: u64) -> bool {
        self.role == RaftRole::Leader
            && now_ms.saturating_sub(self.last_append_sent_ms) >= self.config.heartbeat_interval_ms
    }

    pub fn mark_heartbeat_sent(&mut self, now_ms: u64) {
        self.last_append_sent_ms = now_ms;
    }

    fn ensure_peer(&self, peer: &str) -> Result<(), RaftError> {
        if peer == self.config.id || self.config.peers.iter().any(|member| member == peer) {
            Ok(())
        } else {
            Err(RaftError::UnknownPeer(peer.to_owned()))
        }
    }

    fn entry_at(&self, index: u64) -> Option<&WalRecord> {
        if index <= self.snapshot.last_included_index {
            return None;
        }
        let offset = index.checked_sub(self.snapshot.last_included_index + 1)? as usize;
        self.log.get(offset)
    }

    fn term_at(&self, index: u64) -> Option<u64> {
        if index == self.snapshot.last_included_index {
            return Some(self.snapshot.last_included_term);
        }
        if index == 0 && self.snapshot.last_included_index == 0 {
            return Some(0);
        }
        self.entry_at(index).map(|entry| entry.term)
    }

    fn first_index_of_term(&self, term: u64) -> u64 {
        if let Some(entry) = self.log.iter().find(|entry| entry.term == term) {
            return entry.index;
        }
        if self.snapshot.last_included_term == term {
            return self.snapshot.last_included_index;
        }
        self.last_log_index().saturating_add(1)
    }

    fn last_index_of_term(&self, term: u64) -> Option<u64> {
        if let Some(entry) = self.log.iter().rev().find(|entry| entry.term == term) {
            return Some(entry.index);
        }
        (self.snapshot.last_included_term == term).then_some(self.snapshot.last_included_index)
    }

    fn truncate_suffix(&mut self, from_index: u64) -> Result<(), RaftError> {
        if from_index <= self.commit_index || from_index <= self.snapshot.last_included_index {
            return Err(RaftError::LogInvariant("refusing to truncate committed or snapshotted log".to_owned()));
        }
        self.wal.truncate_suffix(from_index)?;
        self.log.retain(|entry| entry.index < from_index);
        Ok(())
    }

    fn persist_hard_state(&self) -> Result<(), RaftError> {
        let path = self.directory.join("hard-state.bin");
        write_hard_state_atomic(&path, self.current_term, self.voted_for.as_deref())?;
        Ok(())
    }
}

fn validate_log(snapshot_index: u64, entries: &[WalRecord]) -> Result<(), RaftError> {
    let mut expected = snapshot_index.saturating_add(1);
    let mut last_term = 0;
    for entry in entries {
        if entry.index != expected {
            return Err(RaftError::LogInvariant(format!("non-contiguous recovered log: expected {expected}, found {}", entry.index)));
        }
        if entry.term < last_term {
            return Err(RaftError::LogInvariant("recovered log terms are not monotonic".to_owned()));
        }
        expected = expected.saturating_add(1);
        last_term = entry.term;
    }
    Ok(())
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), io::Error> {
    let parent = path.parent().ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "atomic file has no parent"))?;
    fs::create_dir_all(parent)?;
    let name = path.file_name().ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "atomic file has no filename"))?;
    let temporary = parent.join(format!(
        ".{}.tmp.{}",
        name.to_string_lossy(),
        std::process::id()
    ));
    let mut file = OpenOptions::new().write(true).create_new(true).open(&temporary)?;
    let result = (|| {
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        File::open(parent)?.sync_all()?;
        Ok::<(), io::Error>(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn write_hard_state_atomic(path: &Path, term: u64, vote: Option<&str>) -> Result<(), io::Error> {
    let vote = vote.unwrap_or("").as_bytes();
    let vote_length = u16::try_from(vote.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "voter ID too long"))?;
    let mut bytes = Vec::with_capacity(18 + vote.len());
    bytes.extend_from_slice(&HARD_STATE_MAGIC);
    bytes.extend_from_slice(&term.to_le_bytes());
    bytes.extend_from_slice(&vote_length.to_le_bytes());
    bytes.extend_from_slice(vote);
    let checksum = crc32fast::hash(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    atomic_write(path, &bytes)
}

fn read_hard_state(path: &Path) -> Result<Option<(u64, Option<String>)>, io::Error> {
    let mut bytes = Vec::new();
    match File::open(path) {
        Ok(mut file) => file.read_to_end(&mut bytes)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if bytes.len() < 18 || bytes[0..4] != HARD_STATE_MAGIC {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid hard-state file"));
    }
    let vote_length = u16::from_le_bytes([bytes[12], bytes[13]]) as usize;
    if bytes.len() != 4 + 8 + 2 + vote_length + 4 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid hard-state length"));
    }
    let checksum_offset = bytes.len() - 4;
    let expected = u32::from_le_bytes(bytes[checksum_offset..].try_into().map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?);
    if crc32fast::hash(&bytes[..checksum_offset]) != expected {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "hard-state checksum mismatch"));
    }
    let term = u64::from_le_bytes(bytes[4..12].try_into().map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?);
    let vote = if vote_length == 0 {
        None
    } else {
        Some(String::from_utf8(bytes[14..14 + vote_length].to_vec())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "hard-state voter ID is not UTF-8"))?)
    };
    Ok(Some((term, vote)))
}

fn write_snapshot_atomic(path: &Path, snapshot: &Snapshot) -> Result<(), RaftError> {
    if snapshot.state.len() > MAX_SNAPSHOT_BYTES {
        return Err(RaftError::SnapshotTooLarge);
    }
    let mut bytes = Vec::with_capacity(32 + snapshot.state.len());
    bytes.extend_from_slice(&SNAPSHOT_MAGIC);
    bytes.extend_from_slice(&snapshot.last_included_index.to_le_bytes());
    bytes.extend_from_slice(&snapshot.last_included_term.to_le_bytes());
    bytes.extend_from_slice(&(snapshot.state.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&crc32fast::hash(&snapshot.state).to_le_bytes());
    bytes.extend_from_slice(&snapshot.state);
    atomic_write(path, &bytes)?;
    Ok(())
}

fn read_snapshot(path: &Path) -> Result<Option<Snapshot>, RaftError> {
    let mut bytes = Vec::new();
    match File::open(path) {
        Ok(mut file) => {
            file.read_to_end(&mut bytes)?;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    if bytes.len() < 36 || bytes[..8] != SNAPSHOT_MAGIC {
        return Err(RaftError::InvalidSnapshot("invalid snapshot header".to_owned()));
    }
    let index = u64::from_le_bytes(bytes[8..16].try_into().map_err(|_| RaftError::InvalidSnapshot("index".to_owned()))?);
    let term = u64::from_le_bytes(bytes[16..24].try_into().map_err(|_| RaftError::InvalidSnapshot("term".to_owned()))?);
    let length = u64::from_le_bytes(bytes[24..32].try_into().map_err(|_| RaftError::InvalidSnapshot("length".to_owned()))?);
    let checksum = u32::from_le_bytes(bytes[32..36].try_into().map_err(|_| RaftError::InvalidSnapshot("checksum".to_owned()))?);
    if length > MAX_SNAPSHOT_BYTES as u64 || bytes.len() != 36 + length as usize {
        return Err(RaftError::InvalidSnapshot("snapshot length mismatch".to_owned()));
    }
    let state = bytes[36..].to_vec();
    if crc32fast::hash(&state) != checksum {
        return Err(RaftError::InvalidSnapshot("snapshot CRC mismatch".to_owned()));
    }
    Ok(Some(Snapshot { last_included_index: index, last_included_term: term, state }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(id: &str, peers: &[&str], seed: u64) -> RaftConfig {
        RaftConfig {
            id: id.to_owned(),
            peers: peers.iter().map(|peer| (*peer).to_owned()).collect(),
            election_timeout_min_ms: 250,
            election_timeout_max_ms: 550,
            heartbeat_interval_ms: 50,
            random_seed: seed,
        }
    }

    fn test_dir(name: &str) -> PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        std::env::temp_dir().join(format!("orbit-raft-{name}-{}-{nonce:x}", std::process::id()))
    }

    fn elect_three(a: &mut RaftEngine, b: &mut RaftEngine, c: &mut RaftEngine, now: u64) {
        let pre = a.begin_pre_vote(now).expect("pre-vote");
        assert!(b.handle_pre_vote_request(&pre, now).vote_granted);
        assert!(c.handle_pre_vote_request(&pre, now).vote_granted);
        let vote = a.record_pre_vote_response("b", pre.prospective_term, &PreVoteResponse { term: b.current_term(), vote_granted: true }, now)
            .expect("record pre-vote").expect("quorum pre-vote");
        let vote_b = b.handle_request_vote(&vote, now).expect("handle vote");
        let vote_c = c.handle_request_vote(&vote, now).expect("handle vote");
        assert!(a.record_vote_response("b", &vote_b, now).expect("record vote"));
        let _ = a.record_vote_response("c", &vote_c, now).expect("record vote");
        let req_b = a.append_entries_for("b", 128).expect("initial leader no-op");
        let req_c = a.append_entries_for("c", 128).expect("initial leader no-op");
        let response_b = b.handle_append_entries(&req_b, now).expect("replicate leader no-op");
        let response_c = c.handle_append_entries(&req_c, now).expect("replicate leader no-op");
        a.record_append_response("b", &response_b).expect("ack");
        a.record_append_response("c", &response_c).expect("ack");
    }


    #[test]
    fn read_index_waits_for_a_committed_current_term_entry() {
        let root = test_dir("read-ready");
        let mut a = RaftEngine::open(config("a", &["b", "c"], 41), &root.join("a"), 0).expect("A");
        let mut b = RaftEngine::open(config("b", &["a", "c"], 42), &root.join("b"), 0).expect("B");
        let pre = a.begin_pre_vote(1_000).expect("PreVote");
        let pre_response = b.handle_pre_vote_request(&pre, 1_000);
        let vote = a.record_pre_vote_response("b", pre.prospective_term, &pre_response, 1_000)
            .expect("record PreVote").expect("PreVote quorum");
        let vote_response = b.handle_request_vote(&vote, 1_001).expect("RequestVote");
        assert!(a.record_vote_response("b", &vote_response, 1_001).expect("record vote"));
        assert_eq!(a.role(), RaftRole::Leader);
        assert!(matches!(a.read_index(1), Err(RaftError::NotCommitted)));

        let append = a.append_entries_for("b", 128).expect("leader no-op");
        let response = b.handle_append_entries(&append, 1_100).expect("B accepts leader no-op");
        a.record_append_response("b", &response).expect("leader no-op reaches quorum");
        assert!(a.commit_index() > 0);
        assert!(a.read_index(2).is_ok());
        fs::remove_dir_all(root).expect("cleanup");
    }

    #[test]
    fn single_member_prevote_election_completes_without_remote_messages() {
        let root = test_dir("single-member");
        let mut node = RaftEngine::open(config("solo", &[], 99), &root, 0).expect("open single member");
        let _request = node.begin_pre_vote(1_000).expect("start PreVote");
        assert_eq!(node.role(), RaftRole::Leader);
        assert_eq!(node.current_term(), 1);
        assert_eq!(node.commit_index(), 1, "single-node leader commits its current-term no-op");
        assert_eq!(node.read_index(7).expect("single-member ReadIndex").commit_index, 1);
        assert!(matches!(node.fencing_token(0), Err(RaftError::NotCommitted)));
        fs::remove_dir_all(root).expect("cleanup");
    }

    #[test]
    fn replicated_entries_commit_only_after_quorum_and_read_index_confirms_quorum() {
        let root = test_dir("replication");
        let mut a = RaftEngine::open(config("a", &["b", "c"], 1), &root.join("a"), 0).expect("open a");
        let mut b = RaftEngine::open(config("b", &["a", "c"], 2), &root.join("b"), 0).expect("open b");
        let mut c = RaftEngine::open(config("c", &["a", "b"], 3), &root.join("c"), 0).expect("open c");
        elect_three(&mut a, &mut b, &mut c, 1000);
        let index = a.append_client_command(b"set:key=value".to_vec()).expect("propose");
        let request = a.append_entries_for("b", 128).expect("append to b");
        let response = b.handle_append_entries(&request, 1100).expect("b append");
        assert!(a.record_append_response("b", &response).expect("commit with majority"));
        assert_eq!(a.commit_index(), index);
        assert_eq!(b.commit_index(), index - 1, "follower only knows the previous commit until the next heartbeat");
        assert_eq!(a.last_applied(), index);
        let applied = a.drain_applied();
        assert_eq!(applied.iter().map(|entry| entry.index).collect::<Vec<_>>(), vec![1, 2]);
        assert!(a.drain_applied().is_empty(), "committed entries must be drained exactly once");

        let read = a.read_index(77).expect("read index");
        assert_eq!(read.commit_index, index);
        let heartbeat = a.heartbeat_for("b").expect("ReadIndex heartbeat");
        let heartbeat_response = b.handle_append_entries(&heartbeat, 1200).expect("B confirms heartbeat");
        assert_eq!(b.commit_index(), index, "follower applies the new commit index after heartbeat");
        assert_eq!(
            a.confirm_read_index("b", 77, heartbeat_response.term, heartbeat_response.success).expect("quorum ACK"),
            Some(index),
        );
        assert!(a.read_index(78).is_ok());
        fs::remove_dir_all(root).expect("cleanup");
    }

    #[test]
    fn conflict_backtracking_repairs_follower_suffix() {
        let root = test_dir("conflict");
        let mut a = RaftEngine::open(config("a", &["b", "c"], 1), &root.join("a"), 0).expect("open a");
        let mut b = RaftEngine::open(config("b", &["a", "c"], 2), &root.join("b"), 0).expect("open b");
        let mut c = RaftEngine::open(config("c", &["a", "b"], 3), &root.join("c"), 0).expect("open c");
        elect_three(&mut a, &mut b, &mut c, 1000);
        a.append_client_command(b"one".to_vec()).expect("a one");
        let req = a.append_entries_for("b", 128).expect("request");
        let first_response = b.handle_append_entries(&req, 1100).expect("b append one");
        a.record_append_response("b", &first_response).expect("record successful replication");

        // Simulate a divergent uncommitted entry at the next index on a follower.
        b.wal.append(a.current_term() + 1, 3, b"divergent").expect("append divergent fixture");
        b.log.push(WalRecord { term: a.current_term() + 1, index: 3, payload: b"divergent".to_vec() });
        a.append_client_command(b"canonical".to_vec()).expect("leader canonical suffix");
        let repair = a.append_entries_for("b", 128).expect("backtracked append");
        let repaired = b.handle_append_entries(&repair, 1300).expect("repair follower");
        assert!(repaired.success);
        a.record_append_response("b", &repaired).expect("ack repaired suffix");
        assert_eq!(b.last_log_index(), a.last_log_index());
        assert_eq!(b.last_log_term(), a.last_log_term());
        fs::remove_dir_all(root).expect("cleanup");
    }

    #[test]
    fn snapshots_compact_wal_and_install_in_contiguous_chunks() {
        let root = test_dir("snapshot");
        let mut leader = RaftEngine::open(config("a", &["b", "c"], 11), &root.join("a"), 0).expect("leader");
        let mut follower = RaftEngine::open(config("b", &["a", "c"], 12), &root.join("b"), 0).expect("follower");
        let mut spare = RaftEngine::open(config("c", &["a", "b"], 13), &root.join("c"), 0).expect("spare");
        elect_three(&mut leader, &mut follower, &mut spare, 1000);
        for command in [b"alpha".to_vec(), b"beta".to_vec(), b"gamma".to_vec()] {
            let index = leader.append_client_command(command).expect("propose");
            let request = leader.append_entries_for("b", 128).expect("append");
            let response = follower.handle_append_entries(&request, 1100 + index).expect("follower append");
            leader.record_append_response("b", &response).expect("ack");
        }
        let through = leader.commit_index();
        let snapshot_state = leader.state_machine().to_vec();
        let snapshot = leader.create_snapshot(through, snapshot_state.clone()).expect("snapshot");
        assert_eq!(snapshot.last_included_index, through);
        assert!(leader.log().is_empty());
        let chunks = leader.snapshot_chunks(0, 3).expect("chunks");
        for chunk in chunks {
            follower.install_snapshot_chunk(&chunk, 2000).expect("install chunk");
        }
        assert_eq!(follower.snapshot.last_included_index, through);
        assert_eq!(follower.state_machine(), snapshot_state.as_slice());

        drop(leader);
        let reopened = RaftEngine::open(config("a", &["b", "c"], 14), &root.join("a"), 3000).expect("reopen after snapshot");
        assert_eq!(reopened.snapshot.last_included_index, through);
        assert_eq!(reopened.state_machine(), snapshot_state.as_slice());
        fs::remove_dir_all(root).expect("cleanup");
    }

    #[test]
    fn stale_leaders_cannot_issue_uncommitted_fencing_epochs() {
        let root = test_dir("fencing");
        let mut a = RaftEngine::open(config("a", &["b", "c"], 31), &root.join("a"), 0).expect("open");
        let mut b = RaftEngine::open(config("b", &["a", "c"], 32), &root.join("b"), 0).expect("open");
        let mut c = RaftEngine::open(config("c", &["a", "b"], 33), &root.join("c"), 0).expect("open");
        elect_three(&mut a, &mut b, &mut c, 1000);
        let index = a.append_client_command(b"volume-write".to_vec()).expect("proposal");
        assert!(matches!(a.fencing_epoch(index), Err(RaftError::NotCommitted)));
        let request = a.append_entries_for("b", 128).expect("request");
        let response = b.handle_append_entries(&request, 1100).expect("append");
        a.record_append_response("b", &response).expect("commit");
        let token = a.fencing_epoch(index).expect("committed fence");
        assert_eq!(token, (u64::from(a.current_term() as u32) << 32) | index);
        assert!(a.fencing_token(index).is_ok());
        fs::remove_dir_all(root).expect("cleanup");
    }
}
