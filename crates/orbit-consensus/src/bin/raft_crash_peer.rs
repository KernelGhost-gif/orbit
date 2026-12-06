#![deny(warnings)]
use orbit_consensus::{RaftConfig, RaftEngine, Wal};
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

fn wait_forever() -> ! {
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}


fn cluster_config(id: &str, peers: &[&str], seed: u64) -> RaftConfig {
    RaftConfig {
        id: id.to_owned(),
        peers: peers.iter().map(|peer| (*peer).to_owned()).collect(),
        election_timeout_min_ms: 200,
        election_timeout_max_ms: 350,
        heartbeat_interval_ms: 50,
        random_seed: seed,
    }
}

fn run_cluster_leader(directory: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let mut a = RaftEngine::open(cluster_config("a", &["b", "c"], 101), &directory.join("a"), 0)?;
    let mut b = RaftEngine::open(cluster_config("b", &["a", "c"], 102), &directory.join("b"), 0)?;
    let mut c = RaftEngine::open(cluster_config("c", &["a", "b"], 103), &directory.join("c"), 0)?;

    let pre_vote = a.begin_pre_vote(1_000)?;
    let response_b = b.handle_pre_vote_request(&pre_vote, 1_000);
    let response_c = c.handle_pre_vote_request(&pre_vote, 1_000);
    let vote_request = a.record_pre_vote_response("b", pre_vote.prospective_term, &response_b, 1_000)?
        .ok_or("A did not obtain PreVote quorum")?;
    let _ = a.record_pre_vote_response("c", pre_vote.prospective_term, &response_c, 1_000)?;
    let vote_b = b.handle_request_vote(&vote_request, 1_001)?;
    let vote_c = c.handle_request_vote(&vote_request, 1_001)?;
    if !a.record_vote_response("b", &vote_b, 1_001)? {
        return Err("A did not obtain RequestVote quorum".into());
    }
    let _ = a.record_vote_response("c", &vote_c, 1_001)?;

    // Replicate and commit the current-term leader no-op on a majority.
    for (peer, follower) in [("b", &mut b), ("c", &mut c)] {
        let request = a.append_entries_for(peer, 128)?;
        let response = follower.handle_append_entries(&request, 1_100)?;
        a.record_append_response(peer, &response)?;
    }
    for (peer, follower) in [("b", &mut b), ("c", &mut c)] {
        let heartbeat = a.heartbeat_for(peer)?;
        let response = follower.handle_append_entries(&heartbeat, 1_101)?;
        a.record_append_response(peer, &response)?;
    }

    // A commits a real client mutation on B, then announces the commit index.
    a.append_client_command(b"durable-leader-command".to_vec())?;
    let request = a.append_entries_for("b", 128)?;
    let response = b.handle_append_entries(&request, 1_200)?;
    a.record_append_response("b", &response)?;
    let heartbeat = a.heartbeat_for("b")?;
    let response = b.handle_append_entries(&heartbeat, 1_201)?;
    a.record_append_response("b", &response)?;
    if a.commit_index() < 2 || b.commit_index() < 2 {
        return Err("leader command did not reach a committed quorum".into());
    }

    println!("READY");
    io::stdout().flush()?;
    wait_forever();
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args_os().skip(1);
    let directory = arguments.next().map(PathBuf::from).ok_or("state directory required")?;
    let mode = arguments.next().and_then(|value| value.into_string().ok()).unwrap_or_else(|| "leader".to_owned());
    std::fs::create_dir_all(&directory)?;

    if mode == "cluster-leader" {
        return run_cluster_leader(&directory);
    }

    if mode == "wal-rewrite" {
        let wal_path = directory.join("raft.wal");
        let mut wal = Wal::open(&wal_path)?;
        wal.append(1, 1, b"committed-before-rewrite")?;
        wal.append(1, 2, b"committed-before-rewrite-2")?;
        drop(wal);
        let interrupted = directory.join(".raft.wal.rewrite.interrupted");
        let mut replacement = OpenOptions::new().write(true).create_new(true).open(interrupted)?;
        replacement.write_all(b"ORBW\x01\x00\x00")?;
        replacement.sync_all()?;
        println!("READY");
        io::stdout().flush()?;
        wait_forever();
    }

    let config = RaftConfig {
        id: "crash-node".to_owned(),
        peers: Vec::new(),
        election_timeout_min_ms: 200,
        election_timeout_max_ms: 350,
        heartbeat_interval_ms: 50,
        random_seed: 0x5eed,
    };
    let mut node = RaftEngine::open(config, &directory, 0)?;
    node.start_election(1)?;
    node.append_client_command(b"durable-before-SIGKILL".to_vec())?;
    println!("READY");
    io::stdout().flush()?;
    wait_forever();
}
