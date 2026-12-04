#![deny(warnings)]
use clap::{Parser, Subcommand};
use orbit_consensus::Wal;
use orbit_core::{Identifier, ResourceVector};
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(name = "orbit", version, about = "Linux-native container and cluster runtime primitives")]
struct Cli { #[command(subcommand)] command: Command }

#[derive(Debug, Subcommand)]
enum Command {
    /// Validate a workload identifier and its resource request.
    Validate {
        #[arg(long)] id: String,
        #[arg(long)] cpu_millis: u64,
        #[arg(long)] memory_bytes: u64,
        #[arg(long, default_value_t = 0)] disk_bytes: u64,
    },
    /// Open and validate the local ORBIT write-ahead log.
    WalCheck { #[arg(value_name = "PATH")] path: PathBuf },
    /// Report kernel requirements without modifying host state.
    Doctor,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    match Cli::parse().command {
        Command::Validate { id, cpu_millis, memory_bytes, disk_bytes } => {
            let id = Identifier::new(id)?;
            let resources = ResourceVector { cpu_millis, memory_bytes, disk_bytes }.validate()?;
            println!("valid workload: {} ({}m CPU, {} bytes RAM)", id.as_str(), resources.cpu_millis, resources.memory_bytes);
        }
        Command::WalCheck { path } => {
            let wal = Wal::open(&path)?;
            println!("WAL valid: {} records", wal.records().len());
        }
        Command::Doctor => {
            println!("ORBIT host requirements:");
            println!("- Linux kernel with cgroup v2 and delegated controller access");
            println!("- user namespaces enabled; mount, network and PID namespaces available");
            println!("- OverlayFS, seccomp-BPF and close_range support recommended");
            println!("- privileged namespace/mount/network gates are not run by this command");
        }
    }
    Ok(())
}
