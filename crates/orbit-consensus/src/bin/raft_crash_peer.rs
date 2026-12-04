#![deny(warnings)]
use orbit_consensus::{RaftConfig, RaftEngine, Wal};
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::PathBuf;
use std::time::Duration;

fn wait_forever() -> ! {
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args_os().skip(1);
    let directory = arguments.next().map(PathBuf::from).ok_or("state directory required")?;
    let mode = arguments.next().and_then(|value| value.into_string().ok()).unwrap_or_else(|| "leader".to_owned());
    std::fs::create_dir_all(&directory)?;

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
