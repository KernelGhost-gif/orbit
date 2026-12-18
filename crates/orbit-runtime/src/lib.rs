#![deny(warnings)]
use orbit_core::{Identifier, ResourceVector};
use orbit_cgroups::{CgroupLimits, CgroupV2};
use orbit_filesystem::{
    bind_mount, make_mounts_private, mount_overlay, mount_proc, mount_sys_read_only,
    pivot_root_and_detach,
};
use orbit_namespaces::{write_user_namespace_maps, REQUIRED_NAMESPACE_FLAGS};
use orbit_network::{attach_container_veth, NetlinkRoute};
use std::ffi::{c_void, CString, OsString};
use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::ffi::OsStrExt;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicI32, Ordering};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const STACK_SIZE: usize = 1024 * 1024;
const HANDSHAKE_READY: u8 = 0x52;
const HANDSHAKE_GO: u8 = 0x47;
const HANDSHAKE_ABORT: u8 = 0x58;
static FORWARD_TARGET: AtomicI32 = AtomicI32::new(0);
static WORKLOAD_TARGET: AtomicI32 = AtomicI32::new(0);
static PENDING_SIGNAL: AtomicI32 = AtomicI32::new(0);

#[derive(Clone, Copy, Debug)]
pub struct RuntimeLimits {
    pub cpu_millis: u64,
    pub memory_bytes: u64,
    pub memory_swap_max: u64,
    pub pids_max: u64,
}

impl RuntimeLimits {
    pub fn validate(self) -> io::Result<Self> {
        ResourceVector {
            cpu_millis: self.cpu_millis,
            memory_bytes: self.memory_bytes,
            disk_bytes: 1,
        }
        .validate()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        if self.pids_max < 2 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "pids limit must allow PID 1 and at least one workload process"));
        }
        Ok(self)
    }
}

#[derive(Clone, Debug)]
pub struct RuntimeNetworkConfig {
    pub bridge: String,
    pub host_ifname: String,
    pub peer_ifname: String,
    pub address: Ipv4Addr,
    pub prefix: u8,
    pub gateway: Ipv4Addr,
}

impl RuntimeNetworkConfig {
    pub fn validate(&self) -> io::Result<()> {
        for name in [&self.bridge, &self.host_ifname, &self.peer_ifname] {
            if name.is_empty() || name.len() >= 16 || name.as_bytes().contains(&0) {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "Linux interface names must be 1..15 non-NUL bytes"));
            }
        }
        if self.prefix > 30 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "container network prefix must be at most /30"));
        }
        if self.address == self.gateway {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "container address cannot equal bridge gateway"));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct ChildConfig {
    rootfs: PathBuf,
    state_dir: PathBuf,
    command: Vec<OsString>,
    pipe_read: libc::c_int,
    pipe_write: libc::c_int,
    ready_read: libc::c_int,
    ready_write: libc::c_int,
    dns_server: Option<Ipv4Addr>,
}

#[derive(Debug)]
pub struct ContainerResult {
    pub status_code: i32,
    pub cgroup_path: PathBuf,
}

extern "C" fn forward_signal(signal: libc::c_int) {
    let target = FORWARD_TARGET.load(Ordering::Relaxed);
    if target > 0 {
        // SAFETY: kill is async-signal-safe and uses a previously published child PID.
        unsafe { libc::kill(target, signal); }
    } else {
        PENDING_SIGNAL.store(signal, Ordering::Relaxed);
    }
}

extern "C" fn forward_workload_signal(signal: libc::c_int) {
    let target = WORKLOAD_TARGET.load(Ordering::Relaxed);
    if target > 0 {
        // SAFETY: kill is async-signal-safe and uses a previously published workload PID.
        unsafe { libc::kill(target, signal); }
    } else {
        PENDING_SIGNAL.store(signal, Ordering::Relaxed);
    }
}

fn install_signal_handler(signal: libc::c_int, handler: extern "C" fn(libc::c_int)) -> io::Result<()> {
    // SAFETY: zero-initialized sigaction is valid; sigemptyset initializes its mask.
    let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
    action.sa_sigaction = handler as usize;
    action.sa_flags = libc::SA_RESTART;
    // SAFETY: action is writable and sigemptyset receives a valid pointer.
    if unsafe { libc::sigemptyset(&mut action.sa_mask) } == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: action is fully initialized and old-action output is intentionally omitted.
    if unsafe { libc::sigaction(signal, &action, std::ptr::null_mut()) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn install_forwarders(handler: extern "C" fn(libc::c_int)) -> io::Result<()> {
    for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP, libc::SIGQUIT] {
        install_signal_handler(signal, handler)?;
    }
    Ok(())
}

fn set_parent_death_signal(signal: libc::c_int) -> io::Result<()> {
    // SAFETY: getppid and PR_SET_PDEATHSIG take no pointer arguments.
    let parent_pid = unsafe { libc::getppid() };
    if unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, signal, 0, 0, 0) } == -1 {
        return Err(io::Error::last_os_error());
    }
    if unsafe { libc::getppid() } != parent_pid {
        return Err(io::Error::new(io::ErrorKind::BrokenPipe, "runtime parent exited during startup"));
    }
    Ok(())
}

fn write_pipe(fd: libc::c_int, byte: u8) -> io::Result<()> {
    let result = unsafe { libc::write(fd, (&byte as *const u8).cast(), 1) };
    if result == 1 {
        Ok(())
    } else if result == -1 {
        Err(io::Error::last_os_error())
    } else {
        Err(io::Error::new(io::ErrorKind::WriteZero, "short runtime handshake write"))
    }
}

fn read_pipe(fd: libc::c_int) -> io::Result<u8> {
    let mut byte = 0_u8;
    loop {
        // SAFETY: byte is valid writable memory for one byte.
        let result = unsafe { libc::read(fd, (&mut byte as *mut u8).cast(), 1) };
        if result == 1 {
            return Ok(byte);
        }
        if result == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "runtime parent closed handshake pipe"));
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::EINTR) {
            return Err(error);
        }
    }
}


fn enable_cgroup_controllers(root: &Path) -> io::Result<()> {
    let available = fs::read_to_string(root.join("cgroup.controllers"))?;
    let required = ["cpu", "memory", "pids"];
    for controller in required {
        if !available.split_whitespace().any(|name| name == controller) {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("cgroup controller {controller} is not available in {}", root.display()),
            ));
        }
    }
    let enabled = fs::read_to_string(root.join("cgroup.subtree_control"))?;
    let missing: Vec<&str> = required
        .into_iter()
        .filter(|controller| !enabled.split_whitespace().any(|name| name == *controller))
        .collect();
    if !missing.is_empty() {
        let setting = missing.iter().map(|controller| format!("+{controller}")).collect::<Vec<_>>().join(" ");
        fs::write(root.join("cgroup.subtree_control"), setting)?;
    }
    Ok(())
}

fn create_cgroup(root: &Path, limits: RuntimeLimits, helper_pid: u32) -> io::Result<CgroupV2> {
    enable_cgroup_controllers(root)?;
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| io::Error::other(error.to_string()))?
        .as_nanos();
    let id = Identifier::new(format!("orbit-{}-{nonce:x}", helper_pid))
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    CgroupV2::create(
        root,
        &id,
        CgroupLimits {
            resources: ResourceVector { cpu_millis: limits.cpu_millis, memory_bytes: limits.memory_bytes, disk_bytes: 0 },
            memory_swap_max: limits.memory_swap_max,
            pids_max: limits.pids_max,
            cpu_period_us: 100_000,
        },
    )
}

fn prepare_state(rootfs: &Path, state_dir: &Path) -> io::Result<(PathBuf, PathBuf, PathBuf, PathBuf)> {
    let rootfs = rootfs.canonicalize()?;
    if rootfs == Path::new("/") {
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, "host root cannot be used as a container rootfs"));
    }
    fs::create_dir_all(state_dir)?;
    let state_dir = state_dir.canonicalize()?;
    let upper = state_dir.join("upper");
    let work = state_dir.join("work");
    let merged = state_dir.join("merged");
    for directory in [&upper, &work, &merged] {
        fs::create_dir_all(directory)?;
        if fs::read_dir(directory)?.next().is_some() {
            fs::remove_dir_all(directory)?;
            fs::create_dir(directory)?;
        }
    }
    Ok((rootfs, upper, work, merged))
}


fn ensure_mount_directory(root: &Path, relative: &Path) -> io::Result<PathBuf> {
    let root = root.canonicalize()?;
    let mut current = root.clone();
    for component in relative.components() {
        let std::path::Component::Normal(name) = component else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "mount path must be a normal relative path"));
        };
        let next = current.join(name);
        match fs::symlink_metadata(&next) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(io::Error::new(io::ErrorKind::PermissionDenied, format!("refusing symlink mountpoint {}", next.display())));
            }
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("mountpoint {} is not a directory", next.display()))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => fs::create_dir(&next)?,
            Err(error) => return Err(error),
        }
        current = next.canonicalize()?;
        if !current.starts_with(&root) {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "mountpoint escaped the new root"));
        }
    }
    Ok(current)
}

fn child_mount_setup(config: &ChildConfig) -> io::Result<()> {
    let upper = config.state_dir.join("upper");
    let work = config.state_dir.join("work");
    let merged = config.state_dir.join("merged");

    make_mounts_private()?;
    mount_overlay(&config.rootfs, &upper, &work, &merged)?;

    for directory in ["proc", "sys", "dev", "dev/pts", "tmp", "run"] {
        ensure_mount_directory(&merged, Path::new(directory))?;
    }
    mount_proc(&merged.join("proc"))?;
    mount_sys_read_only(&merged.join("sys"))?;

    // Every ORBIT container has a private network namespace, even when no
    // host veth is attached. Lower only that namespace's privileged-port threshold
    // so workloads can bind conventional service ports (for example nginx:80)
    // with only the namespace-scoped CHOWN/SETGID/SETUID baseline retained.
    // This does not alter the host
    // network namespace or grant CAP_NET_BIND_SERVICE.
    fs::write(
        merged.join("proc/sys/net/ipv4/ip_unprivileged_port_start"),
        b"0\n",
    )?;

    if let Some(dns_server) = config.dns_server {
        let etc = ensure_mount_directory(&merged, Path::new("etc"))?;
        let resolver = etc.join("resolv.conf");
        match fs::symlink_metadata(&resolver) {
            Ok(metadata) if metadata.file_type().is_symlink() => fs::remove_file(&resolver)?,
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => return Err(io::Error::new(io::ErrorKind::InvalidInput, "container /etc/resolv.conf is not a regular file")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o644)
            .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
            .open(&resolver)?;
        writeln!(file, "nameserver {dns_server}")?;
        writeln!(file, "options ndots:1 timeout:2 attempts:2")?;
        file.sync_data()?;
    }

    for device in ["null", "zero", "random", "urandom", "tty"] {
        let source = Path::new("/dev").join(device);
        let target = merged.join("dev").join(device);
        if source.exists() {
            match fs::symlink_metadata(&target) {
                Ok(metadata) if metadata.file_type().is_symlink() || metadata.is_file() => fs::remove_file(&target)?,
                Ok(metadata) if metadata.is_dir() => return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("device target {} is a directory", target.display()))),
                Ok(_) => fs::remove_file(&target)?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o666)
                .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
                .open(&target)?;
            bind_mount(&source, &target, false)?;
        }
    }

    pivot_root_and_detach(&merged)?;
    Ok(())
}

fn exec_workload(command: &[OsString]) -> ! {
    if command.is_empty() {
        eprintln!("orbit: no workload command supplied");
        unsafe { libc::_exit(127); }
    }
    let arguments: Vec<CString> = match command
        .iter()
        .map(|argument| CString::new(argument.as_os_str().as_bytes()))
        .collect::<Result<Vec<_>, _>>()
    {
        Ok(arguments) => arguments,
        Err(_) => {
            eprintln!("orbit: workload argument contains NUL");
            unsafe { libc::_exit(127); }
        }
    };
    let mut pointers: Vec<*const libc::c_char> = arguments.iter().map(|argument| argument.as_ptr()).collect();
    pointers.push(std::ptr::null());
    // SAFETY: pointers refer to live C strings and are terminated by a null pointer.
    unsafe {
        libc::execvp(arguments[0].as_ptr(), pointers.as_ptr());
        let error = io::Error::last_os_error();
        eprintln!("orbit: exec {} failed: {error}", command[0].to_string_lossy());
        libc::_exit(if error.raw_os_error() == Some(libc::ENOENT) { 127 } else { 126 });
    }
}

fn decode_wait_status(status: libc::c_int) -> i32 {
    if status & 0x7f == 0 {
        (status >> 8) & 0xff
    } else {
        128 + (status & 0x7f)
    }
}

fn supervise_workload(command: &[OsString]) -> io::Result<i32> {
    install_forwarders(forward_workload_signal)?;
    // SAFETY: fork is executed only in the fresh single-threaded namespace-init process.
    let workload_pid = unsafe { libc::fork() };
    if workload_pid == -1 {
        return Err(io::Error::last_os_error());
    }
    if workload_pid == 0 {
        exec_workload(command);
    }
    WORKLOAD_TARGET.store(workload_pid, Ordering::Release);
    let pending = PENDING_SIGNAL.swap(0, Ordering::AcqRel);
    if pending != 0 {
        // SAFETY: workload_pid is a live direct child.
        unsafe { libc::kill(workload_pid, pending); }
    }

    let mut primary_status = None;
    let mut termination_started = None;
    let mut sent_sigkill = false;

    loop {
        let mut status = 0;
        // Reap all children, including grandchildren orphaned to PID 1.
        loop {
            // SAFETY: status is writable for waitpid.
            let pid = unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) };
            if pid > 0 {
                if pid == workload_pid {
                    primary_status = Some(decode_wait_status(status));
                    WORKLOAD_TARGET.store(0, Ordering::Release);
                }
                continue;
            }
            if pid == -1 {
                let error = io::Error::last_os_error();
                if error.raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                if error.raw_os_error() == Some(libc::ECHILD) {
                    return primary_status.ok_or_else(|| io::Error::other("workload disappeared before wait status was observed"));
                }
                return Err(error);
            }
            break;
        }

        if primary_status.is_some() && termination_started.is_none() {
            termination_started = Some(std::time::Instant::now());
            // PID 1 owns every orphan in this namespace; request graceful shutdown.
            // SAFETY: kill(-1, sig) targets only processes permitted in this PID namespace.
            unsafe { libc::kill(-1, libc::SIGTERM); }
        }
        if let Some(started) = termination_started
            && !sent_sigkill
            && started.elapsed() >= Duration::from_secs(2)
        {
            // SAFETY: kill(-1, SIGKILL) is restricted to this PID namespace.
            unsafe { libc::kill(-1, libc::SIGKILL); }
            sent_sigkill = true;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn child_main(config: &ChildConfig) -> io::Result<i32> {
    // Tell the helper we are alive and blocked before it writes namespace maps.
    write_pipe(config.ready_write, HANDSHAKE_READY)?;
    // SAFETY: these pipe descriptors were created by pipe2 and are owned by this process.
    unsafe {
        libc::close(config.ready_write);
        libc::close(config.pipe_write);
    }
    // The helper parent installs uid/gid maps and cgroup membership before releasing us.
    if read_pipe(config.pipe_read)? != HANDSHAKE_GO {
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, "runtime startup aborted by parent"));
    }
    // SAFETY: the handshake read descriptor is owned by this process.
    unsafe { libc::close(config.pipe_read); }

    child_mount_setup(config)?;
    orbit_runtime_close_fds_and_drop_privileges()?;
    supervise_workload(&config.command)
}


const AUDIT_ARCH_X86_64: u32 = 0xc000_003e;
const AUDIT_ARCH_AARCH64: u32 = 0xc000_00b7;
const SECCOMP_RET_KILL_PROCESS: u32 = 0x8000_0000;
const SECCOMP_RET_ERRNO: u32 = 0x0005_0000;
const SECCOMP_RET_ALLOW: u32 = 0x7fff_0000;

fn audit_arch() -> io::Result<u32> {
    #[cfg(target_arch = "x86_64")]
    { let _ = AUDIT_ARCH_AARCH64; Ok(AUDIT_ARCH_X86_64) }
    #[cfg(target_arch = "aarch64")]
    { let _ = AUDIT_ARCH_X86_64; Ok(AUDIT_ARCH_AARCH64) }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    { Err(io::Error::new(io::ErrorKind::Unsupported, "only x86_64 and AArch64 are supported")) }
}

pub fn seccomp_filter() -> io::Result<Vec<libc::sock_filter>> {
    const BPF_LD_W_ABS: u16 = 0x20;
    const BPF_JMP_JEQ_K: u16 = 0x15;
    const BPF_RET_K: u16 = 0x06;
    let mut filter = vec![
        libc::sock_filter { code: BPF_LD_W_ABS, jt: 0, jf: 0, k: 4 },
        libc::sock_filter { code: BPF_JMP_JEQ_K, jt: 1, jf: 0, k: audit_arch()? },
        libc::sock_filter { code: BPF_RET_K, jt: 0, jf: 0, k: SECCOMP_RET_KILL_PROCESS },
        libc::sock_filter { code: BPF_LD_W_ABS, jt: 0, jf: 0, k: 0 },
    ];
    let denied = [
        libc::SYS_mount as u32,
        libc::SYS_umount2 as u32,
        libc::SYS_pivot_root as u32,
        libc::SYS_ptrace as u32,
        libc::SYS_bpf as u32,
        libc::SYS_kexec_load as u32,
        libc::SYS_open_by_handle_at as u32,
        libc::SYS_init_module as u32,
        libc::SYS_finit_module as u32,
        libc::SYS_delete_module as u32,
    ];
    for syscall in denied {
        filter.push(libc::sock_filter { code: BPF_JMP_JEQ_K, jt: 0, jf: 1, k: syscall });
        filter.push(libc::sock_filter {
            code: BPF_RET_K,
            jt: 0,
            jf: 0,
            k: SECCOMP_RET_ERRNO | libc::EPERM as u32,
        });
    }
    filter.push(libc::sock_filter { code: BPF_RET_K, jt: 0, jf: 0, k: SECCOMP_RET_ALLOW });
    Ok(filter)
}

pub fn install_seccomp() -> io::Result<()> {
    let mut filter = seccomp_filter()?;
    let length = u16::try_from(filter.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "seccomp program exceeds u16 length"))?;
    let mut program = libc::sock_fprog { len: length, filter: filter.as_mut_ptr() };
    // SAFETY: PR_SET_NO_NEW_PRIVS takes scalar arguments only.
    if unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: program and its filter buffer outlive the prctl call.
    if unsafe { libc::prctl(libc::PR_SET_SECCOMP, libc::SECCOMP_MODE_FILTER, &mut program as *mut _ as libc::c_ulong, 0, 0) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub fn set_minimal_workload_capabilities() -> io::Result<()> {
    #[repr(C)]
    struct CapHeader { version: u32, pid: i32 }
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct CapData { effective: u32, permitted: u32, inheritable: u32 }
    const LINUX_CAPABILITY_VERSION_3: u32 = 0x2008_0522;

    // Standard image startup needs these namespace-scoped capabilities to fix
    // ownership and drop from root to the image's configured worker UID/GID.
    // The user namespace contains their authority; host networking, mounts,
    // devices, raw sockets and all other capabilities remain unavailable.
    const CAP_CHOWN: libc::c_int = 0;
    const CAP_SETGID: libc::c_int = 6;
    const CAP_SETUID: libc::c_int = 7;
    const CAP_SETPCAP: libc::c_int = 8;
    const RETAINED_CAPABILITIES: [libc::c_int; 3] = [CAP_CHOWN, CAP_SETGID, CAP_SETUID];
    let mut capability_mask = 0_u32;
    for capability in RETAINED_CAPABILITIES {
        // SAFETY: PR_CAPBSET_READ receives only the scalar capability number.
        let present = unsafe { libc::prctl(libc::PR_CAPBSET_READ, capability, 0, 0, 0) };
        if present != 1 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("required container capability {capability} is absent from the bounding set"),
            ));
        }
        capability_mask |= 1_u32 << capability;
    }
    for capability in (0..=40).filter(|capability| {
        *capability != CAP_SETPCAP && !RETAINED_CAPABILITIES.contains(capability)
    }) {
        // PR_CAPBSET_READ distinguishes capabilities already absent from the bounding set.
        // SAFETY: PR_CAPBSET_READ receives only a scalar capability index.
        let present = unsafe { libc::prctl(libc::PR_CAPBSET_READ, capability, 0, 0, 0) };
        if present == -1 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::EINVAL) {
                continue;
            }
            return Err(error);
        }
        if present == 0 {
            continue;
        }
        // SAFETY: PR_CAPBSET_DROP takes a capability number as a scalar argument.
        if unsafe { libc::prctl(libc::PR_CAPBSET_DROP, capability, 0, 0, 0) } == -1 {
            return Err(io::Error::last_os_error());
        }
    }
    // Drop CAP_SETPCAP only after all other bounding-set entries have been removed.
    // SAFETY: the capability is read before dropping and the operation uses scalar arguments.
    let setpcap_present = unsafe { libc::prctl(libc::PR_CAPBSET_READ, CAP_SETPCAP, 0, 0, 0) };
    if setpcap_present == -1 && io::Error::last_os_error().raw_os_error() != Some(libc::EINVAL) {
        return Err(io::Error::last_os_error());
    }
    if setpcap_present == 1
        && unsafe { libc::prctl(libc::PR_CAPBSET_DROP, CAP_SETPCAP, 0, 0, 0) } == -1
    {
        return Err(io::Error::last_os_error());
    }
    let header = CapHeader { version: LINUX_CAPABILITY_VERSION_3, pid: 0 };
    let data = [
        CapData { effective: capability_mask, permitted: capability_mask, inheritable: 0 },
        CapData { effective: 0, permitted: 0, inheritable: 0 },
    ];
    // SAFETY: header and data follow the Linux capset v3 ABI and are valid for syscall duration.
    if unsafe { libc::syscall(libc::SYS_capset, &header, data.as_ptr()) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn orbit_runtime_close_fds_and_drop_privileges() -> io::Result<()> {
    close_inherited_fds()?;
    set_minimal_workload_capabilities()?;
    install_seccomp()
}

extern "C" fn child_entry(argument: *mut c_void) -> libc::c_int {
    // SAFETY: argument points to the parent's ChildConfig allocation, inherited by clone's COW VM.
    let config = unsafe { &*(argument.cast::<ChildConfig>()) };
    // SAFETY: close the unused ends of the two handshake pipes in the child.
    unsafe {
        libc::close(config.pipe_write);
        libc::close(config.ready_read);
    }
    // SAFETY: PDEATHSIG is set before waiting for the parent handshake.
    if unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) } == -1 {
        eprintln!("orbit-init: PR_SET_PDEATHSIG failed: {}", io::Error::last_os_error());
        return 125;
    }
    // SAFETY: getppid has no pointer arguments.
    if unsafe { libc::getppid() } == 1 {
        eprintln!("orbit-init: parent exited during namespace startup");
        return 125;
    }
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| child_main(config))) {
        Ok(Ok(code)) => code,
        Ok(Err(error)) => {
            eprintln!("orbit-init: container setup failed: {error}");
            125
        }
        Err(_) => {
            eprintln!("orbit-init: panic during container setup");
            125
        }
    }
}

fn wait_for_container(child_pid: libc::pid_t) -> io::Result<i32> {
    loop {
        let mut status = 0;
        // SAFETY: status is a valid writable pointer for waitpid.
        let result = unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) };
        if result == child_pid {
            return Ok(decode_wait_status(status));
        }
        if result > 0 {
            continue;
        }
        if result == -1 {
            let error = io::Error::last_os_error();
            match error.raw_os_error() {
                Some(libc::EINTR) => continue,
                Some(libc::ECHILD) => return Err(io::Error::other("container child was reaped without status")),
                _ => return Err(error),
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn waitpid_blocking(pid: libc::pid_t) -> io::Result<()> {
    let mut status = 0;
    loop {
        // SAFETY: status is valid writable memory for waitpid.
        let result = unsafe { libc::waitpid(pid, &mut status, 0) };
        if result == pid {
            return Ok(());
        }
        if result == -1 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return Err(error);
        }
    }
}

fn init_process(
    rootfs: &Path,
    state_dir: &Path,
    limits: RuntimeLimits,
    network: Option<RuntimeNetworkConfig>,
    command: &[OsString],
) -> io::Result<ContainerResult> {
    limits.validate()?;
    // This binary was re-execed by std::process::Command; it has no inherited Tokio workers.
    set_parent_death_signal(libc::SIGTERM)?;
    close_inherited_fds()?;
    install_forwarders(forward_signal)?;

    let (rootfs, _upper, _work, merged) = prepare_state(rootfs, state_dir)?;
    let state_dir = merged.parent().ok_or_else(|| io::Error::other("invalid state directory"))?.to_path_buf();

    let mut parent_to_child = [-1_i32; 2];
    let mut child_to_parent = [-1_i32; 2];
    // SAFETY: pipe2 writes two descriptors to each valid output array.
    if unsafe { libc::pipe2(parent_to_child.as_mut_ptr(), libc::O_CLOEXEC) } == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: child_to_parent is another valid two-element descriptor array.
    if unsafe { libc::pipe2(child_to_parent.as_mut_ptr(), libc::O_CLOEXEC) } == -1 {
        let error = io::Error::last_os_error();
        unsafe { libc::close(parent_to_child[0]); libc::close(parent_to_child[1]); }
        return Err(error);
    }

    let child_config = Box::new(ChildConfig {
        rootfs,
        state_dir,
        command: command.to_vec(),
        pipe_read: parent_to_child[0],
        pipe_write: parent_to_child[1],
        ready_read: child_to_parent[0],
        ready_write: child_to_parent[1],
        dns_server: network.as_ref().map(|network| network.gateway),
    });
    let mut stack = vec![0_u8; STACK_SIZE];
    let stack_top = unsafe { stack.as_mut_ptr().add(stack.len()) } as usize & !15_usize;
    let stack_top = stack_top as *mut c_void;

    // clone is confined to this single-threaded helper process. The callback first
    // reports READY, then blocks until maps and cgroup placement are complete.
    // SAFETY: stack is a dedicated writable child stack and child_config remains alive.
    let child_pid = unsafe {
        libc::clone(
            child_entry,
            stack_top,
            REQUIRED_NAMESPACE_FLAGS | libc::SIGCHLD,
            (&*child_config as *const ChildConfig).cast_mut().cast(),
        )
    };
    if child_pid == -1 {
        let error = io::Error::last_os_error();
        unsafe {
            libc::close(parent_to_child[0]);
            libc::close(parent_to_child[1]);
            libc::close(child_to_parent[0]);
            libc::close(child_to_parent[1]);
        }
        return Err(error);
    }

    FORWARD_TARGET.store(child_pid, Ordering::Release);
    // Parent and child close the opposite ends of both pipes.
    unsafe {
        libc::close(parent_to_child[0]);
        libc::close(child_to_parent[1]);
    }
    let setup_result = (|| {
        if read_pipe(child_to_parent[0])? != HANDSHAKE_READY {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "namespace child did not report READY"));
        }
        // SAFETY: the ready pipe read descriptor is owned by this helper.
        unsafe { libc::close(child_to_parent[0]); }

        let pending = PENDING_SIGNAL.swap(0, Ordering::AcqRel);
        if pending != 0 {
            // SAFETY: child_pid is the just-created direct child.
            unsafe { libc::kill(child_pid, pending); }
            return Err(io::Error::new(io::ErrorKind::Interrupted, "container startup interrupted by signal"));
        }

        let proc_root = Path::new("/proc");
        // SAFETY: geteuid/getegid are scalar queries.
        let uid = unsafe { libc::geteuid() };
        let gid = unsafe { libc::getegid() };
        write_user_namespace_maps(proc_root, child_pid as u32, uid, gid, 0, 0)?;

        let cgroup_root = std::env::var_os("ORBIT_CGROUP_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/sys/fs/cgroup"));
        // SAFETY: getpid returns the helper's PID for the cgroup name.
        let cgroup = create_cgroup(&cgroup_root, limits, unsafe { libc::getpid() as u32 })?;
        if let Err(error) = cgroup.attach_pid(child_pid as u32) {
            let _ = cgroup.remove();
            return Err(error);
        }
        if let Some(network) = network.as_ref() {
            if let Err(error) = network.validate() {
                let _ = cgroup.remove();
                return Err(error);
            }
            if let Err(error) = attach_container_veth(
                &network.bridge,
                &network.host_ifname,
                &network.peer_ifname,
                child_pid as u32,
                network.address,
                network.prefix,
                network.gateway,
            ) {
                let _ = cgroup.remove();
                return Err(io::Error::other(error));
            }
        }
        if let Err(error) = write_pipe(parent_to_child[1], HANDSHAKE_GO) {
            let _ = cgroup.remove();
            return Err(error);
        }
        // SAFETY: close the writer after releasing the child.
        unsafe { libc::close(parent_to_child[1]); }
        Ok(cgroup)
    })();

    let cgroup = match setup_result {
        Ok(cgroup) => cgroup,
        Err(error) => {
            let _ = write_pipe(parent_to_child[1], HANDSHAKE_ABORT);
            // SAFETY: close remaining pipe ends and ensure the blocked child is terminated.
            unsafe {
                libc::close(parent_to_child[1]);
                libc::close(child_to_parent[0]);
                libc::kill(child_pid, libc::SIGKILL);
            }
            let _ = waitpid_blocking(child_pid);
            if let Some(network) = network.as_ref()
                && let Ok(route) = NetlinkRoute::open()
            {
                let _ = route.delete_link(&network.host_ifname);
            }
            FORWARD_TARGET.store(0, Ordering::Release);
            return Err(error);
        }
    };

    let status_code = wait_for_container(child_pid)?;
    FORWARD_TARGET.store(0, Ordering::Release);
    if let Some(network) = network.as_ref() {
        let route = NetlinkRoute::open().map_err(io::Error::other)?;
        route.delete_link(&network.host_ifname).map_err(io::Error::other)?;
    }
    drop(stack);
    let cgroup_path = cgroup.path().to_path_buf();
    let kill_path = cgroup.path().join("cgroup.kill");
    if kill_path.exists() {
        let _ = fs::write(kill_path, "1");
    }
    // cgroup must be empty before its directory can be removed.
    cgroup.remove()?;
    Ok(ContainerResult { status_code, cgroup_path })
}

/// Entry point for the hidden __orbit-init CLI command.
pub fn run_init(rootfs: &Path, state_dir: &Path, limits: RuntimeLimits, command: &[OsString]) -> io::Result<i32> {
    run_init_with_network(rootfs, state_dir, limits, None, command)
}

pub fn run_init_with_network(
    rootfs: &Path,
    state_dir: &Path,
    limits: RuntimeLimits,
    network: Option<RuntimeNetworkConfig>,
    command: &[OsString],
) -> io::Result<i32> {
    init_process(rootfs, state_dir, limits, network, command).map(|result| result.status_code)
}

/// Safely starts the re-exec helper from an arbitrary (including Tokio multi-threaded) caller.
pub fn run_container(
    rootfs: &Path,
    state_dir: &Path,
    limits: RuntimeLimits,
    command: &[OsString],
) -> io::Result<ExitStatus> {
    run_container_with_network(rootfs, state_dir, limits, None, command)
}

pub fn run_container_with_network(
    rootfs: &Path,
    state_dir: &Path,
    limits: RuntimeLimits,
    network: Option<RuntimeNetworkConfig>,
    command: &[OsString],
) -> io::Result<ExitStatus> {
    limits.validate()?;
    if command.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "workload command cannot be empty"));
    }
    if let Some(network) = network.as_ref() {
        network.validate()?;
    }
    let executable = std::env::current_exe()?;
    let mut command_line = Command::new(executable);
    command_line
        .arg("__orbit-init")
        .arg("--rootfs").arg(rootfs)
        .arg("--state-dir").arg(state_dir)
        .arg("--cpu-millis").arg(limits.cpu_millis.to_string())
        .arg("--memory-bytes").arg(limits.memory_bytes.to_string())
        .arg("--memory-swap-max").arg(limits.memory_swap_max.to_string())
        .arg("--pids-max").arg(limits.pids_max.to_string());
    if let Some(network) = network {
        command_line
            .arg("--network-bridge").arg(network.bridge)
            .arg("--network-host-ifname").arg(network.host_ifname)
            .arg("--network-peer-ifname").arg(network.peer_ifname)
            .arg("--network-address").arg(network.address.to_string())
            .arg("--network-prefix").arg(network.prefix.to_string())
            .arg("--network-gateway").arg(network.gateway.to_string());
    }
    let mut child: Child = command_line
        .arg("--")
        .args(command)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()?;
    // The helper installs its own signal forwarder and PR_SET_PDEATHSIG. Keeping
    // forwarding inside that one-process helper avoids cross-container global-PID races.
    child.wait()
}

fn close_inherited_fds() -> io::Result<()> {
    // SAFETY: close_range closes descriptors >= 3 and leaves stdio untouched.
    let result = unsafe { libc::syscall(libc::SYS_close_range, 3_u32, u32::MAX, 0_u32) };
    if result == 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() != Some(libc::ENOSYS) && error.raw_os_error() != Some(libc::EINVAL) {
        return Err(error);
    }
    let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: limit is a valid writable rlimit struct.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } == -1 {
        return Err(io::Error::last_os_error());
    }
    for fd in 3..limit.rlim_cur.min(1_048_576) {
        // SAFETY: an invalid descriptor only yields EBADF.
        unsafe { libc::close(fd as libc::c_int); }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_reject_invalid_requests() {
        assert!(RuntimeLimits { cpu_millis: 0, memory_bytes: 1, memory_swap_max: 0, pids_max: 8 }.validate().is_err());
        assert!(RuntimeLimits { cpu_millis: 100, memory_bytes: 1, memory_swap_max: 0, pids_max: 1 }.validate().is_err());
    }

    #[test]
    fn status_decoding_preserves_exit_codes_and_signals() {
        assert_eq!(decode_wait_status(7 << 8), 7);
        assert_eq!(decode_wait_status(libc::SIGKILL), 128 + libc::SIGKILL);
    }
}
