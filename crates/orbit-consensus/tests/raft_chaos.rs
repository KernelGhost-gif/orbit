#![deny(warnings)]
use orbit_consensus::{AppendEntriesRequest, RaftConfig, RaftEngine, RaftRole, Wal};
use std::fs;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self { Self(seed.max(1)) }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, upper: u64) -> u64 {
        if upper == 0 { 0 } else { self.next() % upper }
    }
    fn skew(&mut self) -> i64 {
        self.range(1001) as i64 - 500
    }
}

fn root(seed: u64) -> PathBuf {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).expect("clock").as_nanos();
    std::env::temp_dir().join(format!("orbit-raft-chaos-{}-{seed}-{now:x}", std::process::id()))
}

fn config(id: &str, peers: &[&str], seed: u64) -> RaftConfig {
    RaftConfig {
        id: id.to_owned(),
        peers: peers.iter().map(|peer| (*peer).to_owned()).collect(),
        election_timeout_min_ms: 300,
        election_timeout_max_ms: 700,
        heartbeat_interval_ms: 60,
        random_seed: seed,
    }
}

fn local_time(base: u64, skew: i64) -> u64 {
    if skew < 0 { base.saturating_sub(skew.unsigned_abs()) } else { base.saturating_add(skew as u64) }
}

fn elect_a(
    a: &mut RaftEngine,
    b: &mut RaftEngine,
    rng: &mut Rng,
    now: u64,
) {
    let skew_a = rng.skew();
    let skew_b = rng.skew();
    let pre_vote = a.begin_pre_vote(local_time(now, skew_a)).expect("A starts PreVote");
    let pre_vote_response = b.handle_pre_vote_request(&pre_vote, local_time(now, skew_b));
    assert!(pre_vote_response.vote_granted, "seeded PreVote was denied");
    let vote_request = a.record_pre_vote_response(
        "b",
        pre_vote.prospective_term,
        &pre_vote_response,
        local_time(now, skew_a),
    ).expect("A records pre-vote").expect("A got a majority");
    let vote_response = b.handle_request_vote(&vote_request, local_time(now, skew_b)).expect("B handles vote");
    assert!(a.record_vote_response("b", &vote_response, local_time(now, skew_a)).expect("A records vote"));
    assert_eq!(a.role(), RaftRole::Leader);
    // Replicate and commit the leader's current-term no-op before proposing commands.
    let initial = a.append_entries_for("b", 128).expect("A sends leader no-op");
    let initial_response = b.handle_append_entries(&initial, local_time(now + 1, skew_b))
        .expect("B accepts leader no-op");
    a.record_append_response("b", &initial_response).expect("A commits leader no-op");
    let heartbeat = a.heartbeat_for("b").expect("A confirms no-op commit");
    let heartbeat_response = b.handle_append_entries(&heartbeat, local_time(now + 2, skew_b))
        .expect("B receives no-op commit index");
    a.record_append_response("b", &heartbeat_response).expect("A confirms heartbeat");
}

fn deliver_to_b(
    a: &mut RaftEngine,
    b: &mut RaftEngine,
    rng: &mut Rng,
    base: u64,
) {
    let request = a.append_entries_for("b", 128).expect("A creates AppendEntries");
    // Seeded packet drop: resend if dropped. Duplicate delivery is safe and idempotent.
    if rng.range(5) == 0 {
        let retry = a.append_entries_for("b", 128).expect("retry AppendEntries");
        let response = b.handle_append_entries(&retry, local_time(base, rng.skew())).expect("B handles retry");
        if rng.range(3) == 0 {
            let duplicate = b.handle_append_entries(&retry, local_time(base + 1, rng.skew())).expect("B handles duplicate");
            assert_eq!(duplicate.match_index, response.match_index);
        }
        a.record_append_response("b", &response).expect("A records replication ack");
    } else {
        let response = b.handle_append_entries(&request, local_time(base, rng.skew())).expect("B handles AppendEntries");
        if rng.range(4) == 0 {
            let duplicate = b.handle_append_entries(&request, local_time(base + 1, rng.skew())).expect("B handles duplicate");
            assert_eq!(duplicate.match_index, response.match_index);
        }
        // Simulate a duplicated ACK; voters/replication indexes must remain idempotent.
        a.record_append_response("b", &response).expect("A records ACK");
        a.record_append_response("b", &response).expect("A records duplicate ACK");
    }
}

fn deliver_all_to_c_out_of_order(
    b: &mut RaftEngine,
    c: &mut RaftEngine,
    rng: &mut Rng,
    base: u64,
) {
    let entries = b.log().to_vec();
    assert!(entries.len() >= 2, "B must have a log to replicate");
    let previous_term = entries[0].term;
    // Deliberately deliver entry 2 before entry 1. C must reject it with a fast conflict hint.
    let out_of_order = AppendEntriesRequest {
        term: b.current_term(),
        leader_id: "b".to_owned(),
        previous_log_index: 1,
        previous_log_term: previous_term,
        entries: vec![entries[1].clone()],
        leader_commit: b.commit_index(),
    };
    let rejected = c.handle_append_entries(&out_of_order, local_time(base, rng.skew())).expect("C handles reordered packet");
    assert!(!rejected.success, "follower accepted a gap in its log");
    b.record_append_response("c", &rejected).expect("B records conflict hint");

    // Deliver the prefix, then re-send the missing entry and the remainder.
    for entry in &entries {
        let previous_log_index = entry.index.saturating_sub(1);
        let previous_log_term = if previous_log_index == 0 {
            0
        } else {
            b.log().iter().find(|candidate| candidate.index == previous_log_index)
                .map(|candidate| candidate.term)
                .unwrap_or(0)
        };
        let request = AppendEntriesRequest {
            term: b.current_term(),
            leader_id: "b".to_owned(),
            previous_log_index,
            previous_log_term,
            entries: vec![entry.clone()],
            leader_commit: b.commit_index(),
        };
        let attempts = if rng.range(7) == 0 { 2 } else { 1 };
        let mut delivered = None;
        for attempt in 0..attempts {
            if attempts == 2 && attempt == 0 {
                continue; // Simulate a dropped first transmission and retry below.
            }
            delivered = Some(c.handle_append_entries(&request, local_time(base + entry.index + attempt, rng.skew()))
                .expect("C handles ordered repair"));
        }
        let response = delivered.expect("at least one packet delivery");
        assert!(response.success, "ordered retry should repair entry {}", entry.index);
        b.record_append_response("c", &response).expect("B records C's progress");
        if rng.range(5) == 0 {
            let duplicate = c.handle_append_entries(&request, local_time(base + entry.index + 1, rng.skew()))
                .expect("C handles duplicated repair");
            assert!(duplicate.success);
            b.record_append_response("c", &duplicate).expect("B records duplicate progress");
        }
    }
    let heartbeat = b.heartbeat_for("c").expect("B heartbeat after replication");
    let response = c.handle_append_entries(&heartbeat, local_time(base + 100, rng.skew())).expect("C receives commit heartbeat");
    assert!(response.success);
    b.record_append_response("c", &response).expect("B confirms final heartbeat");
}

#[test]
fn fifty_seeded_three_node_chaos_runs_preserve_committed_prefix_and_converge() {
    for seed in 1..=50_u64 {
        run_seed(seed);
    }
}

fn run_seed(seed: u64) {
    let directory = root(seed);
    fs::create_dir_all(&directory).expect("create seed directory");
    let mut a = RaftEngine::open(config("a", &["b", "c"], seed * 3), &directory.join("a"), 0).expect("open A");
    let mut b = RaftEngine::open(config("b", &["a", "c"], seed * 3 + 1), &directory.join("b"), 0).expect("open B");
    let mut c = RaftEngine::open(config("c", &["a", "b"], seed * 3 + 2), &directory.join("c"), 0).expect("open C");
    let mut rng = Rng::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    let link = [[false, true, false], [true, false, true], [false, true, false]];
    assert!(link[0][1] && link[1][0] && link[1][2] && link[2][1]);
    assert!(!link[0][2] && !link[2][0]);

    // Under A↔B, B↔C, A↮C, A can commit with B while C is isolated from A.
    elect_a(&mut a, &mut b, &mut rng, 2_000);
    let mut expected_state = Vec::new();
    for index in 0..8_u64 {
        let command = format!("seed={seed};op={index};value={:x};", rng.next()).into_bytes();
        expected_state.extend_from_slice(&command);
        let committed_index = a.append_client_command(command).expect("A proposes command");
        assert_eq!(a.commit_index() + 1, committed_index);
        deliver_to_b(&mut a, &mut b, &mut rng, 3_000 + index * 20);
        // B receives a heartbeat after A advances commit index.
        let heartbeat = a.heartbeat_for("b").expect("A heartbeat");
        let response = b.handle_append_entries(&heartbeat, local_time(3_010 + index * 20, rng.skew()))
            .expect("B receives commit index");
        a.record_append_response("b", &response).expect("A records heartbeat");
        assert_eq!(a.commit_index(), committed_index, "seed {seed} command {index} did not commit");
    }
    let committed_prefix = a.commit_index();
    assert_eq!(b.last_log_index(), a.last_log_index());
    assert!(b.last_applied() <= committed_prefix);

    // SIGKILL is modelled as losing A's process and all future messages to/from A.
    // B and C remain linked and can elect a new leader with the committed prefix on B.
    drop(a);
    let pre_vote = b.begin_pre_vote(local_time(5_000, rng.skew())).expect("B starts PreVote after A death");
    let response = c.handle_pre_vote_request(&pre_vote, local_time(5_000, rng.skew()));
    assert!(response.vote_granted, "C rejected current B log for seed {seed}");
    let request = b.record_pre_vote_response("c", pre_vote.prospective_term, &response, 5_010)
        .expect("B records PreVote").expect("B obtains quorum");
    let vote = c.handle_request_vote(&request, local_time(5_020, rng.skew())).expect("C handles B election");
    assert!(b.record_vote_response("c", &vote, 5_030).expect("B records C vote"));
    assert_eq!(b.role(), RaftRole::Leader);

    // B is now the unique live leader. Reordered, duplicated and dropped packets
    // exercise conflict backtracking while it catches C up to the committed prefix.
    deliver_all_to_c_out_of_order(&mut b, &mut c, &mut rng, 6_000);
    assert!(b.commit_index() >= committed_prefix);
    assert_eq!(c.commit_index(), b.commit_index());
    assert_eq!(c.state_machine(), expected_state.as_slice(), "state machine diverged for seed {seed}");
    assert_eq!(b.state_machine(), expected_state.as_slice(), "leader state machine diverged for seed {seed}");

    // ReadIndex is not served until a same-term quorum heartbeat ACK arrives.
    let read = b.read_index(seed).expect("B begins linearizable ReadIndex");
    assert_eq!(read.commit_index, b.commit_index());
    let read_heartbeat = b.heartbeat_for("c").expect("ReadIndex heartbeat");
    let read_response = c.handle_append_entries(&read_heartbeat, local_time(6_200, rng.skew()))
        .expect("C confirms ReadIndex heartbeat");
    assert_eq!(b.confirm_read_index("c", seed, read.term, read_response.success)
        .expect("ReadIndex quorum"), Some(read.commit_index));

    // Snapshot and compact. Leave a torn temporary snapshot/WAL replacement file as if
    // power loss interrupted a rewrite before its atomic rename; restart must use old files.
    let snapshot_index = b.last_applied();
    let snapshot_state = b.state_machine().to_vec();
    b.create_snapshot(snapshot_index, snapshot_state.clone()).expect("B snapshots committed state");
    let chunks = b.snapshot_chunks(0, 7).expect("build InstallSnapshot chunks");
    let interrupted = directory.join("b").join(".raft.wal.rewrite.interrupted");
    fs::write(&interrupted, b"ORBW\x01\x02").expect("simulate torn temporary WAL rewrite");
    drop(b);
    let b = RaftEngine::open(config("b", &["a", "c"], seed * 3 + 1), &directory.join("b"), 7_000)
        .expect("restart B after WAL compaction crash");
    assert_eq!(b.snapshot().last_included_index, snapshot_index);
    assert_eq!(b.state_machine(), snapshot_state.as_slice());

    // Reinstall a same-term snapshot in chunks and verify the follower keeps the exact state.
    for chunk in chunks {
        c.install_snapshot_chunk(&chunk, 7_100).expect("C installs snapshot chunk");
    }
    assert_eq!(c.state_machine(), snapshot_state.as_slice(), "snapshot transfer diverged for seed {seed}");
    assert_eq!(c.snapshot().last_included_index, snapshot_index);
    assert_eq!(b.fencing_epoch(snapshot_index).expect("committed packed fence"),
        (u64::from(u32::try_from(b.fencing_token(snapshot_index).expect("fence term").term).expect("term range")) << 32)
            | u64::from(u32::try_from(snapshot_index).expect("index range")));

    drop(b);
    drop(c);
    fs::remove_dir_all(directory).expect("cleanup seed directory");
}

#[test]
fn a_process_killed_by_sigkill_recovers_its_durable_log() {
    let directory = root(9001);
    fs::create_dir_all(&directory).expect("create crash directory");
    let executable = env!("CARGO_BIN_EXE_raft_crash_peer");
    let mut child = Command::new(executable)
        .arg(&directory)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn Raft process");
    let output = child.stdout.take().expect("child stdout");
    let mut output = BufReader::new(output);
    let mut ready = String::new();
    output.read_line(&mut ready).expect("read child readiness");
    assert_eq!(ready.trim(), "READY");
    child.kill().expect("send SIGKILL to Raft leader process");
    let status = child.wait().expect("wait killed Raft process");
    assert!(!status.success(), "SIGKILL must terminate the child");

    let mut restarted = RaftEngine::open(
        RaftConfig {
            id: "crash-node".to_owned(),
            peers: Vec::new(),
            election_timeout_min_ms: 200,
            election_timeout_max_ms: 300,
            heartbeat_interval_ms: 50,
            random_seed: 9001,
        },
        &directory,
        10_000,
    ).expect("recover Raft node after SIGKILL");
    let command = restarted.append_client_command(b"never-committed".to_vec());
    assert!(command.is_err(), "restarted node must not assume leadership without election");
    let _vote = restarted.start_election(10_100).expect("single node starts an election");
    assert_eq!(restarted.role(), RaftRole::Leader);
    let index = restarted.append_client_command(b"after-restart".to_vec()).expect("propose after restart");
    assert!(index > 1);
    fs::remove_dir_all(directory).expect("cleanup crash directory");
}

#[test]
fn sigkill_during_wal_replacement_keeps_the_previous_durable_segment() {
    let directory = root(9002);
    fs::create_dir_all(&directory).expect("create WAL crash directory");
    let executable = env!("CARGO_BIN_EXE_raft_crash_peer");
    let mut child = Command::new(executable)
        .arg(&directory)
        .arg("wal-rewrite")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn WAL compaction process");
    let output = child.stdout.take().expect("child stdout");
    let mut output = BufReader::new(output);
    let mut ready = String::new();
    output.read_line(&mut ready).expect("read WAL helper readiness");
    assert_eq!(ready.trim(), "READY");
    child.kill().expect("SIGKILL while replacement segment is incomplete");
    let status = child.wait().expect("wait WAL process");
    assert!(!status.success());

    let wal = Wal::open(&directory.join("raft.wal")).expect("recover original WAL after interrupted replacement");
    assert_eq!(wal.records().len(), 2);
    assert_eq!(wal.records()[0].payload, b"committed-before-rewrite");
    assert_eq!(wal.records()[1].payload, b"committed-before-rewrite-2");
    assert!(directory.join(".raft.wal.rewrite.interrupted").exists());
    fs::remove_dir_all(directory).expect("cleanup WAL crash directory");
}

#[test]
fn sigkill_three_node_leader_and_re_elect_from_surviving_quorum() {
    let directory = root(9003);
    fs::create_dir_all(&directory).expect("create three-node crash directory");
    let executable = env!("CARGO_BIN_EXE_raft_crash_peer");
    let mut child = Command::new(executable)
        .arg(&directory)
        .arg("cluster-leader")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn three-node leader process");
    let output = child.stdout.take().expect("leader stdout");
    let mut output = BufReader::new(output);
    let mut ready = String::new();
    output.read_line(&mut ready).expect("wait for committed leader command");
    assert_eq!(ready.trim(), "READY");

    child.kill().expect("SIGKILL the three-node leader");
    let status = child.wait().expect("wait killed three-node leader");
    assert!(!status.success(), "SIGKILL must terminate the leader process");

    let mut b = RaftEngine::open(config("b", &["a", "c"], 102), &directory.join("b"), 5_000)
        .expect("recover B after leader SIGKILL");
    let mut c = RaftEngine::open(config("c", &["a", "b"], 103), &directory.join("c"), 5_000)
        .expect("recover C after leader SIGKILL");
    assert_eq!(b.last_log_index(), 2, "B must retain the durable command");
    assert_eq!(b.log()[1].payload, b"durable-leader-command");
    assert_eq!(c.last_log_index(), 1, "C retains the committed leader no-op prefix");

    let pre_vote = b.begin_pre_vote(5_100).expect("B starts a new PreVote round");
    let pre_vote_response = c.handle_pre_vote_request(&pre_vote, 5_100);
    assert!(pre_vote_response.vote_granted, "C must grant the more up-to-date B log");
    let vote_request = b.record_pre_vote_response(
        "c",
        pre_vote.prospective_term,
        &pre_vote_response,
        5_101,
    ).expect("B records PreVote").expect("B obtains surviving quorum");
    let vote_response = c.handle_request_vote(&vote_request, 5_102).expect("C handles B RequestVote");
    assert!(b.record_vote_response("c", &vote_response, 5_103).expect("B records vote"));
    assert_eq!(b.role(), RaftRole::Leader);
    assert_eq!(b.current_term(), 2);

    // B's new current-term no-op repairs C's shorter log and commits the old command.
    let mut replicated = false;
    for _ in 0..3 {
        let request = b.append_entries_for("c", 128).expect("B sends AppendEntries");
        let response = c.handle_append_entries(&request, 5_200).expect("C handles AppendEntries");
        let success = response.success;
        b.record_append_response("c", &response).expect("B records C progress");
        if success {
            replicated = true;
            break;
        }
    }
    assert!(replicated, "B must repair C's log using conflict backtracking");
    let heartbeat = b.heartbeat_for("c").expect("B sends commit heartbeat");
    let heartbeat_response = c.handle_append_entries(&heartbeat, 5_201).expect("C commits the new prefix");
    assert!(heartbeat_response.success);
    b.record_append_response("c", &heartbeat_response).expect("B records heartbeat ACK");

    assert_eq!(b.commit_index(), b.last_log_index());
    assert_eq!(c.commit_index(), b.commit_index());
    assert_eq!(b.state_machine(), c.state_machine());
    assert!(
        b.state_machine().windows(b"durable-leader-command".len())
            .any(|window| window == b"durable-leader-command"),
        "surviving quorum must retain the pre-crash committed command"
    );
    let read = b.read_index(9).expect("new leader serves ReadIndex after committing its no-op");
    assert_eq!(read.commit_index, b.commit_index());

    drop(b);
    drop(c);
    fs::remove_dir_all(directory).expect("cleanup three-node crash directory");
}
