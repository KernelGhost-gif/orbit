#![deny(warnings)]
use std::fs;
use std::io;
use std::path::Path;

pub const REQUIRED_NAMESPACE_FLAGS: libc::c_int = libc::CLONE_NEWUSER | libc::CLONE_NEWPID
    | libc::CLONE_NEWNS | libc::CLONE_NEWNET | libc::CLONE_NEWUTS | libc::CLONE_NEWIPC;

/// Invoke only in the single-threaded re-exec child, never from a Tokio worker.
pub fn unshare_for_reexec_child() -> io::Result<()> {
    #[cfg(target_os = "linux")] {
        // SAFETY: unshare changes only the calling task's namespace membership.
        let result = unsafe { libc::unshare(REQUIRED_NAMESPACE_FLAGS) };
        if result == -1 { return Err(io::Error::last_os_error()); }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))] {
        Err(io::Error::new(io::ErrorKind::Unsupported, "Linux namespaces are required"))
    }
}

const ROOT_CONTAINER_ID_MAP_SIZE: u32 = 65_536;

pub fn write_user_namespace_maps(proc_root: &Path, pid: u32, host_uid: u32, host_gid: u32, inside_uid: u32, inside_gid: u32) -> io::Result<()> {
    let process_dir = proc_root.join(pid.to_string());
    // A privileged parent can write the full GID map and leave setgroups enabled,
    // which lets ordinary image entrypoints initialise supplementary groups.
    // An unprivileged parent must deny setgroups before writing its single-ID GID map.
    if host_gid != 0 {
        match fs::write(process_dir.join("setgroups"), b"deny") {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    // A rootful runtime can map the ordinary Linux container ID range directly.
    // Non-root callers retain the existing single-ID mapping until subordinate-ID
    // allocation/newuidmap support is configured; never claim IDs the parent cannot map.
    let uid_count = if host_uid == 0 { ROOT_CONTAINER_ID_MAP_SIZE } else { 1 };
    let gid_count = if host_gid == 0 { ROOT_CONTAINER_ID_MAP_SIZE } else { 1 };
    fs::write(process_dir.join("uid_map"), format!("{inside_uid} {host_uid} {uid_count}\n"))?;
    fs::write(process_dir.join("gid_map"), format!("{inside_gid} {host_gid} {gid_count}\n"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn namespace_flags_include_pid_and_user_namespaces() {
        assert_ne!(REQUIRED_NAMESPACE_FLAGS & libc::CLONE_NEWPID, 0);
        assert_ne!(REQUIRED_NAMESPACE_FLAGS & libc::CLONE_NEWUSER, 0);
    }
    #[test] fn maps_use_kernel_format() {
        let base = std::env::temp_dir().join(format!("orbit-ns-{}", std::process::id()));
        let proc = base.join("123");
        fs::create_dir_all(&proc).expect("create test proc tree");
        fs::write(proc.join("setgroups"), b"").expect("create setgroups");
        write_user_namespace_maps(&base, 123, 1000, 1000, 0, 0).expect("write maps");
        assert_eq!(fs::read_to_string(proc.join("uid_map")).expect("read uid map"), "0 1000 1\n");
        assert_eq!(fs::read_to_string(proc.join("gid_map")).expect("read gid map"), "0 1000 1\n");
        assert_eq!(fs::read_to_string(proc.join("setgroups")).expect("read setgroups"), "deny");
        fs::remove_dir_all(base).expect("remove test tree");
    }

    #[test]
    fn root_parent_maps_the_standard_container_uid_and_gid_range() {
        let base = std::env::temp_dir().join(format!("orbit-ns-root-{}", std::process::id()));
        let proc = base.join("123");
        fs::create_dir_all(&proc).expect("create test proc tree");
        fs::write(proc.join("setgroups"), b"allow").expect("create setgroups");
        write_user_namespace_maps(&base, 123, 0, 0, 0, 0).expect("write rootful ID maps");
        assert_eq!(fs::read_to_string(proc.join("uid_map")).expect("read uid map"), "0 0 65536\n");
        assert_eq!(fs::read_to_string(proc.join("gid_map")).expect("read gid map"), "0 0 65536\n");
        assert_eq!(fs::read_to_string(proc.join("setgroups")).expect("read setgroups"), "allow");
        fs::remove_dir_all(base).expect("remove test tree");
    }
}
