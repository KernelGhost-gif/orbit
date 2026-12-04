#![deny(warnings)]
use std::io;
const AUDIT_ARCH_X86_64: u32 = 0xc000_003e;
const AUDIT_ARCH_AARCH64: u32 = 0xc000_00b7;
const BPF_LD_W_ABS: u16 = 0x20;
const BPF_JMP_JEQ_K: u16 = 0x15;
const BPF_RET_K: u16 = 0x06;
const SECCOMP_RET_KILL_PROCESS: u32 = 0x8000_0000;
const SECCOMP_RET_ERRNO: u32 = 0x0005_0000;
const SECCOMP_RET_ALLOW: u32 = 0x7fff_0000;

fn audit_arch() -> io::Result<u32> {
    #[cfg(target_arch = "x86_64")] { let _other_arch = AUDIT_ARCH_AARCH64; Ok(AUDIT_ARCH_X86_64) }
    #[cfg(target_arch = "aarch64")] { let _other_arch = AUDIT_ARCH_X86_64; Ok(AUDIT_ARCH_AARCH64) }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))] {
        Err(io::Error::new(io::ErrorKind::Unsupported, "ORBIT supports x86_64 and AArch64 seccomp"))
    }
}
fn forbidden_syscalls() -> Vec<u32> {
    vec![
        libc::SYS_mount as u32, libc::SYS_umount2 as u32, libc::SYS_pivot_root as u32,
        libc::SYS_ptrace as u32, libc::SYS_bpf as u32, libc::SYS_kexec_load as u32,
        libc::SYS_open_by_handle_at as u32, libc::SYS_init_module as u32,
        libc::SYS_finit_module as u32, libc::SYS_delete_module as u32,
    ]
}
pub fn seccomp_filter() -> io::Result<Vec<libc::sock_filter>> {
    let mut filter = vec![
        libc::sock_filter { code: BPF_LD_W_ABS, jt: 0, jf: 0, k: 4 },
        libc::sock_filter { code: BPF_JMP_JEQ_K, jt: 1, jf: 0, k: audit_arch()? },
        libc::sock_filter { code: BPF_RET_K, jt: 0, jf: 0, k: SECCOMP_RET_KILL_PROCESS },
        libc::sock_filter { code: BPF_LD_W_ABS, jt: 0, jf: 0, k: 0 },
    ];
    for syscall in forbidden_syscalls() {
        filter.push(libc::sock_filter { code: BPF_JMP_JEQ_K, jt: 0, jf: 1, k: syscall });
        filter.push(libc::sock_filter { code: BPF_RET_K, jt: 0, jf: 0, k: SECCOMP_RET_ERRNO | libc::EPERM as u32 });
    }
    filter.push(libc::sock_filter { code: BPF_RET_K, jt: 0, jf: 0, k: SECCOMP_RET_ALLOW });
    Ok(filter)
}
pub fn install_seccomp() -> io::Result<()> {
    let mut filter = seccomp_filter()?;
    let length = u16::try_from(filter.len()).map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "seccomp program is too large"))?;
    let mut program = libc::sock_fprog { len: length, filter: filter.as_mut_ptr() };
    // SAFETY: PR_SET_NO_NEW_PRIVS takes scalar arguments and does not dereference pointers.
    if unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } == -1 { return Err(io::Error::last_os_error()); }
    // SAFETY: program lives until prctl returns and references the filter vector's allocation.
    if unsafe { libc::prctl(libc::PR_SET_SECCOMP, libc::SECCOMP_MODE_FILTER, &mut program as *mut _ as libc::c_ulong, 0, 0) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
pub fn close_inherited_fds() -> io::Result<()> {
    #[cfg(target_os = "linux")] {
        // SAFETY: close_range closes descriptors >= 3 and retains standard streams.
        let result = unsafe { libc::syscall(libc::SYS_close_range, 3_u32, u32::MAX, 0_u32) };
        if result == 0 { return Ok(()); }
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ENOSYS) && error.raw_os_error() != Some(libc::EINVAL) { return Err(error); }
        let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        // SAFETY: limit is a valid writable rlimit structure.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } == -1 { return Err(io::Error::last_os_error()); }
        for fd in 3..limit.rlim_cur.min(1_048_576) {
            // SAFETY: closing an invalid descriptor returns EBADF and has no memory effects.
            unsafe { libc::close(fd as libc::c_int); }
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))] { Err(io::Error::new(io::ErrorKind::Unsupported, "close_range requires Linux")) }
}
pub fn drop_all_capabilities() -> io::Result<()> {
    #[repr(C)] struct CapHeader { version: u32, pid: i32 }
    #[repr(C)] #[derive(Clone, Copy)] struct CapData { effective: u32, permitted: u32, inheritable: u32 }
    const LINUX_CAPABILITY_VERSION_3: u32 = 0x2008_0522;
    let header = CapHeader { version: LINUX_CAPABILITY_VERSION_3, pid: 0 };
    for capability in 0..=40 {
        // SAFETY: PR_CAPBSET_DROP takes a capability number as a scalar argument.
        let result = unsafe { libc::prctl(libc::PR_CAPBSET_DROP, capability, 0, 0, 0) };
        if result == -1 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::EINVAL) { return Err(error); }
        }
    }
    let data = [CapData { effective: 0, permitted: 0, inheritable: 0 }; 2];
    // SAFETY: header and data conform to the Linux capset(2) ABI.
    if unsafe { libc::syscall(libc::SYS_capset, &header, data.as_ptr()) } == -1 { return Err(io::Error::last_os_error()); }
    Ok(())
}
pub fn forward_signal(child_pid: libc::pid_t, signal: libc::c_int) -> io::Result<()> {
    if child_pid <= 0 { return Err(io::Error::new(io::ErrorKind::InvalidInput, "child PID must be positive")); }
    // SAFETY: kill receives a PID and signal number and does not access caller memory.
    if unsafe { libc::kill(child_pid, signal) } == -1 { Err(io::Error::last_os_error()) } else { Ok(()) }
}
pub fn reap_exited_children() -> io::Result<usize> {
    let mut reaped = 0;
    loop {
        let mut status = 0;
        // SAFETY: status is writable for waitpid to report the exited child status.
        let result = unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) };
        if result > 0 { reaped += 1; }
        else if result == 0 { return Ok(reaped); }
        else {
            let error = io::Error::last_os_error();
            match error.raw_os_error() {
                Some(libc::EINTR) => continue,
                Some(libc::ECHILD) => return Ok(reaped),
                _ => return Err(error),
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn filter_checks_arch_and_ends_with_allow() {
        let filter = seccomp_filter().expect("supported architecture");
        assert_eq!(filter[0].k, 4);
        assert_eq!(filter.last().expect("terminal instruction").k, SECCOMP_RET_ALLOW);
        assert!(filter.len() > 10);
        assert_ne!(AUDIT_ARCH_X86_64, AUDIT_ARCH_AARCH64);
    }
}
