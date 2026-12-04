#![deny(warnings)]
use orbit_consensus::{RaftConfig, RaftEngine};
use std::io::{self, Write};
use std::path::PathBuf;
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let directory = std::env::args_os().nth(1)
        .map(PathBuf::from)
        .ok_or("state directory required")?;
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
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}
