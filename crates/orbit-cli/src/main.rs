#![deny(warnings)]
use clap::{Parser, Subcommand};
use orbit_consensus::Wal;
use orbit_core::{Identifier, ResourceVector};
use orbit_runtime::{run_container_with_network, run_init_with_network, RuntimeLimits, RuntimeNetworkConfig};
use std::ffi::OsString;
use std::io;
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Parser)]
#[command(name = "orbit", version, about = "Linux-native container and cluster runtime")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Pull an OCI image and execute a command inside an isolated Linux container.
    Run {
        /// OCI image reference. Unqualified names are resolved on Docker Hub.
        image: String,
        #[arg(long, default_value = "1")]
        cpu: String,
        #[arg(long, default_value = "256M")]
        memory: String,
        #[arg(long, default_value = "0")]
        memory_swap: String,
        #[arg(long, default_value_t = 128)]
        pids: u64,
        /// Attach the container to orbit's Linux bridge with this IPv4 address.
        #[arg(long)]
        network_ip: Option<Ipv4Addr>,
        #[arg(long, default_value = "orbit0")]
        network_bridge: String,
        #[arg(long, default_value = "10.88.0.1")]
        network_gateway: Ipv4Addr,
        #[arg(long, default_value_t = 24)]
        network_prefix: u8,
        /// Command and arguments to execute after the container rootfs is ready.
        #[arg(last = true, required = true, allow_hyphen_values = true)]
        command: Vec<OsString>,
    },
    /// Validate a workload identifier and its resource request.
    Validate {
        #[arg(long)]
        id: String,
        #[arg(long)]
        cpu_millis: u64,
        #[arg(long)]
        memory_bytes: u64,
        #[arg(long, default_value_t = 0)]
        disk_bytes: u64,
    },
    /// Open and validate the local ORBIT write-ahead log.
    WalCheck { #[arg(value_name = "PATH")] path: PathBuf },
    /// Report host-kernel prerequisites without modifying host state.
    Doctor,
    #[command(name = "__orbit-init", hide = true)]
    Init {
        #[arg(long)]
        rootfs: PathBuf,
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        cpu_millis: u64,
        #[arg(long)]
        memory_bytes: u64,
        #[arg(long)]
        memory_swap_max: u64,
        #[arg(long)]
        pids_max: u64,
        #[arg(long)]
        network_bridge: Option<String>,
        #[arg(long)]
        network_host_ifname: Option<String>,
        #[arg(long)]
        network_peer_ifname: Option<String>,
        #[arg(long)]
        network_address: Option<Ipv4Addr>,
        #[arg(long)]
        network_prefix: Option<u8>,
        #[arg(long)]
        network_gateway: Option<Ipv4Addr>,
        #[arg(last = true, required = true, allow_hyphen_values = true)]
        command: Vec<OsString>,
    },
}

fn parse_bytes(input: &str) -> Result<u64, String> {
    let normalized = input.trim();
    let (number, multiplier) = if let Some(value) = normalized.strip_suffix("GiB") {
        (value, 1024_u64.pow(3))
    } else if let Some(value) = normalized.strip_suffix("MiB") {
        (value, 1024_u64.pow(2))
    } else if let Some(value) = normalized.strip_suffix("KiB") {
        (value, 1024)
    } else if let Some(value) = normalized.strip_suffix("GB") {
        (value, 1000_u64.pow(3))
    } else if let Some(value) = normalized.strip_suffix("MB") {
        (value, 1000_u64.pow(2))
    } else if let Some(value) = normalized.strip_suffix("KB") {
        (value, 1000)
    } else if let Some(value) = normalized.strip_suffix('G') {
        (value, 1024_u64.pow(3))
    } else if let Some(value) = normalized.strip_suffix('M') {
        (value, 1024_u64.pow(2))
    } else if let Some(value) = normalized.strip_suffix('K') {
        (value, 1024)
    } else {
        (normalized, 1)
    };
    let (whole_text, fractional_text) = number.split_once('.').unwrap_or((number, ""));
    if whole_text.is_empty()
        || !whole_text.bytes().all(|byte| byte.is_ascii_digit())
        || !fractional_text.bytes().all(|byte| byte.is_ascii_digit())
        || fractional_text.len() > 9
        || (number.contains('.') && fractional_text.is_empty())
    {
        return Err(format!("invalid byte quantity: {input}"));
    }
    let whole: u64 = whole_text.parse().map_err(|_| format!("invalid byte quantity: {input}"))?;
    let base = whole
        .checked_mul(multiplier)
        .ok_or_else(|| format!("byte quantity overflows u64: {input}"))?;
    if fractional_text.is_empty() {
        return Ok(base);
    }
    let fractional: u64 = fractional_text.parse().map_err(|_| format!("invalid byte quantity: {input}"))?;
    let scale = 10_u64
        .checked_pow(fractional_text.len() as u32)
        .ok_or_else(|| format!("invalid fractional precision: {input}"))?;
    let extra = fractional
        .checked_mul(multiplier)
        .ok_or_else(|| format!("byte quantity overflows u64: {input}"))?
        / scale;
    base.checked_add(extra)
        .ok_or_else(|| format!("byte quantity overflows u64: {input}"))
}

fn parse_cpu_millis(input: &str) -> Result<u64, String> {
    let (whole, fractional) = input.split_once('.').unwrap_or((input, ""));
    if fractional.len() > 3 || !fractional.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(format!("CPU value must have at most three fractional digits: {input}"));
    }
    let whole: u64 = whole.parse().map_err(|_| format!("invalid CPU value: {input}"))?;
    let fraction_text = format!("{fractional:0<3}");
    let fraction: u64 = if fraction_text.is_empty() {
        0
    } else {
        fraction_text.parse().map_err(|_| format!("invalid CPU value: {input}"))?
    };
    whole.checked_mul(1000)
        .and_then(|value| value.checked_add(fraction))
        .filter(|value| *value > 0)
        .ok_or_else(|| format!("CPU request must be positive and fit in u64: {input}"))
}

fn orbit_home() -> Result<PathBuf, io::Error> {
    if let Some(path) = std::env::var_os("ORBIT_HOME") {
        return Ok(PathBuf::from(path));
    }
    let home = std::env::var_os("HOME")
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "HOME is unset; set ORBIT_HOME"))?;
    Ok(PathBuf::from(home).join(".local/share/orbit"))
}

fn helper_main(
    rootfs: PathBuf,
    state_dir: PathBuf,
    limits: RuntimeLimits,
    network: Option<RuntimeNetworkConfig>,
    command: Vec<OsString>,
) -> ! {
    match run_init_with_network(&rootfs, &state_dir, limits, network, &command) {
        Ok(code) => std::process::exit(code),
        Err(error) => {
            eprintln!("orbit-init: {error}");
            std::process::exit(125);
        }
    }
}

fn status_code(status: ExitStatus) -> i32 {
    use std::os::unix::process::ExitStatusExt;
    status.code().unwrap_or_else(|| 128 + status.signal().unwrap_or(0))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    match Cli::parse().command {
        Command::Run {
            image, cpu, memory, memory_swap, pids, network_ip, network_bridge,
            network_gateway, network_prefix, command,
        } => {
            let limits = RuntimeLimits {
                cpu_millis: parse_cpu_millis(&cpu)?,
                memory_bytes: parse_bytes(&memory)?,
                memory_swap_max: parse_bytes(&memory_swap)?,
                pids_max: pids,
            };
            limits.validate()?;
            let home = orbit_home()?;
            let rootfs = orbit_image::pull_image(&image, &home)?;
            let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let state_dir = home.join("containers").join(format!("run-{}-{nonce:x}", std::process::id()));
            std::fs::create_dir_all(&state_dir)?;
            let network = network_ip.map(|address| RuntimeNetworkConfig {
                bridge: network_bridge,
                host_ifname: format!("oh{:x}", nonce % 0xffff_ffff),
                peer_ifname: "eth0".to_owned(),
                address,
                prefix: network_prefix,
                gateway: network_gateway,
            });
            let status = run_container_with_network(&rootfs, &state_dir, limits, network, &command)?;
            let code = status_code(status);
            let _ = std::fs::remove_dir_all(&state_dir);
            if code != 0 {
                std::process::exit(code);
            }
        }
        Command::Init {
            rootfs, state_dir, cpu_millis, memory_bytes, memory_swap_max, pids_max,
            network_bridge, network_host_ifname, network_peer_ifname, network_address,
            network_prefix, network_gateway, command,
        } => {
            let network_fields = (
                network_bridge,
                network_host_ifname,
                network_peer_ifname,
                network_address,
                network_prefix,
                network_gateway,
            );
            let network = match network_fields {
                (None, None, None, None, None, None) => None,
                (Some(bridge), Some(host_ifname), Some(peer_ifname), Some(address), Some(prefix), Some(gateway)) => {
                    Some(RuntimeNetworkConfig { bridge, host_ifname, peer_ifname, address, prefix, gateway })
                }
                _ => return Err("incomplete hidden network configuration".into()),
            };
            helper_main(
                rootfs,
                state_dir,
                RuntimeLimits { cpu_millis, memory_bytes, memory_swap_max, pids_max },
                network,
                command,
            );
        }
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
            println!("- Linux kernel with cgroup v2 and delegated cpu, memory, and pids controllers");
            println!("- user namespaces, PID, mount, network, UTS, and IPC namespaces");
            println!("- OverlayFS, procfs, seccomp-BPF, and close_range support");
            println!("- set ORBIT_CGROUP_ROOT to a delegated cgroup v2 subtree when /sys/fs/cgroup is not delegated");
            println!("- privileged kernel isolation tests are separate from this diagnostic");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_binary_and_decimal_memory_units() {
        assert_eq!(parse_bytes("256M").expect("binary MB"), 256 * 1024 * 1024);
        assert_eq!(parse_bytes("1.5GB").expect("decimal GB"), 1_500_000_000);
        assert_eq!(parse_bytes("1.25MiB").expect("fractional binary unit"), 1_310_720);
        assert!(parse_bytes("1.GB").is_err());
        assert!(parse_bytes("1.1234567890GB").is_err());
    }

    #[test]
    fn parses_cpu_to_millicores() {
        assert_eq!(parse_cpu_millis("1").expect("one core"), 1000);
        assert_eq!(parse_cpu_millis("0.25").expect("quarter core"), 250);
    }
}
