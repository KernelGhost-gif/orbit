#![deny(warnings)]
use std::fs;
use std::path::PathBuf;
use std::process::Command;

#[test]
fn alpine_container_pid_mount_cgroup_and_seccomp_gate() {
    if std::env::var_os("ORBIT_PRIVILEGED_TESTS").as_deref() != Some(std::ffi::OsStr::new("1")) {
        eprintln!("skipping privileged kernel gate; set ORBIT_PRIVILEGED_TESTS=1 to execute it");
        return;
    }
    assert_eq!(unsafe { libc::geteuid() }, 0, "privileged gate must run as root");

    let nonce = std::process::id();
    let host_hostname_before = fs::read_to_string("/proc/sys/kernel/hostname")
        .expect("read host UTS hostname");
    let root = std::env::temp_dir().join(format!("orbit-cli-gate-{nonce}"));
    let marker = std::env::temp_dir().join(format!("orbit-host-only-{nonce}"));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).expect("create gate workspace");
    fs::write(&marker, b"must not be visible inside container").expect("write host marker");

    let script = r#"
set -u
test -d /proc/1 || exit 21
test -e /proc/1/root || exit 22
test ! -e "/proc/$ORBIT_HOST_PID" || exit 23
test ! -e "$ORBIT_HOST_MARKER" || exit 24

CGROUP_PATH="$(sed -n 's/^0:://p' /proc/1/cgroup)"
test -n "$CGROUP_PATH" || exit 25
CGROUP_DIR="/sys/fs/cgroup$CGROUP_PATH"
test "$(cat "$CGROUP_DIR/memory.max")" = "67108864" || exit 26
test "$(cat "$CGROUP_DIR/pids.max")" = "16" || exit 27
test "$(cat "$CGROUP_DIR/memory.swap.max")" = "0" || exit 28

# The mount syscall is denied by the installed cBPF filter with EPERM.
mkdir -p /tmp/orbit-seccomp-mount
busybox mount -t tmpfs tmpfs /tmp/orbit-seccomp-mount 2>/tmp/orbit-mount.err
MOUNT_STATUS=$?
test "$MOUNT_STATUS" -ne 0 || exit 29
grep -Eiq 'permission denied|operation not permitted' /tmp/orbit-mount.err || exit 30

# /sys is recursively read-only. The hostname sysctl is writable only in this
# container's private UTS namespace; the host value is checked after the run.
touch /sys/orbit-write-probe 2>/dev/null && exit 31
echo orbit-uts-probe > /proc/sys/kernel/hostname 2>/dev/null || exit 32
test "$(cat /proc/sys/kernel/hostname)" = "orbit-uts-probe" || exit 33

# procfs does not permit creating arbitrary files, even at its top-level mount.
touch /proc/orbit-write-probe 2>/dev/null && exit 34

# Ask xargs to launch more children than the pids controller permits. xargs
# handles EAGAIN while waiting for children, so this probe does not kill the shell.
i=0
while [ "$i" -lt 64 ]; do
    printf '%s\n' "$i"
    i=$((i + 1))
done | busybox xargs -n1 -P64 sleep 1 >/dev/null 2>&1
PIDS_STATUS=$?
PIDS_MAX_EVENTS="$(awk '$1 == "max" { print $2 }' "$CGROUP_DIR/pids.events")" 
test "$PIDS_STATUS" -ne 0 || test -n "$PIDS_MAX_EVENTS" || exit 35
test -n "$PIDS_MAX_EVENTS" && test "$PIDS_MAX_EVENTS" -gt 0 || exit 35

# Allocate substantially more anonymous memory than memory.max and verify cgroup OOM accounting.
busybox awk 'BEGIN { for (i = 0; i < 2000000; i++) values[i] = "01234567890123456789012345678901"; print "unexpected allocation success" }' >/dev/null 2>&1
OOM_KILLS="$(awk '$1 == "oom_kill" { print $2 }' "$CGROUP_DIR/memory.events")"
test -n "$OOM_KILLS" && test "$OOM_KILLS" -gt 0 || exit 36
exit 0
"#;

    let executable = env!("CARGO_BIN_EXE_orbit");
    let output = Command::new(executable)
        .args([
            "run",
            "--cpu", "1",
            "--memory", "64M",
            "--memory-swap", "0",
            "--pids", "16",
            "alpine:latest",
            "--",
            "/bin/sh",
            "-c",
            script,
        ])
        .env("ORBIT_HOME", root.join("orbit-home"))
        .env("ORBIT_HOST_PID", nonce.to_string())
        .env("ORBIT_HOST_MARKER", &marker)
        .output()
        .expect("execute real ORBIT CLI");

    let _ = fs::remove_file(&marker);
    let _ = fs::remove_dir_all(&root);

    let host_hostname_after = fs::read_to_string("/proc/sys/kernel/hostname")
        .expect("re-read host UTS hostname");
    assert_eq!(
        host_hostname_after, host_hostname_before,
        "container hostname change escaped the private UTS namespace"
    );
    assert!(
        output.status.success(),
        "ORBIT Alpine kernel gate failed with {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
fn runtime_cli_uses_a_hidden_reexec_entrypoint() {
    let executable = PathBuf::from(env!("CARGO_BIN_EXE_orbit"));
    let output = Command::new(executable)
        .arg("--help")
        .output()
        .expect("run orbit help");
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(help.contains("run"));
    assert!(!help.contains("__orbit-init"));
}
