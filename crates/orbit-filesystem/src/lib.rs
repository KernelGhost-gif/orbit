#![deny(warnings)]
use std::ffi::CString;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

fn c_path(path: &Path) -> io::Result<CString> {
    CString::new(path.as_os_str().as_bytes()).map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))
}

fn mount_call(source: Option<&Path>, target: &Path, filesystem: Option<&str>, flags: libc::c_ulong, data: Option<&str>) -> io::Result<()> {
    let source = source.map(c_path).transpose()?;
    let target = c_path(target)?;
    let filesystem = filesystem.map(CString::new).transpose().map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "filesystem contains NUL"))?;
    let data = data.map(CString::new).transpose().map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "mount data contains NUL"))?;
    // SAFETY: pointers refer to live NUL-terminated strings for the duration of mount(2).
    let result = unsafe {
        libc::mount(
            source.as_ref().map_or(std::ptr::null(), |value| value.as_ptr()),
            target.as_ptr(),
            filesystem.as_ref().map_or(std::ptr::null(), |value| value.as_ptr()),
            flags,
            data.as_ref().map_or(std::ptr::null(), |value| value.as_ptr().cast()),
        )
    };
    if result == -1 { Err(io::Error::last_os_error()) } else { Ok(()) }
}

pub fn make_mounts_private() -> io::Result<()> {
    mount_call(None, Path::new("/"), None, (libc::MS_PRIVATE | libc::MS_REC) as libc::c_ulong, None)
}

pub fn mount_overlay(lower: &Path, upper: &Path, work: &Path, merged: &Path) -> io::Result<()> {
    for path in [lower, upper, work, merged] {
        if !path.is_absolute() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "OverlayFS paths must be absolute"));
        }
        let encoded = path.to_string_lossy();
        if encoded.contains(',') || encoded.contains(':') {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "OverlayFS paths may not contain option separators"));
        }
    }
    let upper_meta = std::fs::metadata(upper)?;
    let work_meta = std::fs::metadata(work)?;
    use std::os::unix::fs::MetadataExt;
    if upper_meta.dev() != work_meta.dev() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "OverlayFS upperdir and workdir must share a filesystem"));
    }
    let options = format!("lowerdir={},upperdir={},workdir={}", lower.display(), upper.display(), work.display());
    mount_call(None, merged, Some("overlay"), 0, Some(&options))
}

pub fn bind_mount(source: &Path, target: &Path, read_only: bool) -> io::Result<()> {
    mount_call(
        Some(source),
        target,
        None,
        (libc::MS_BIND | libc::MS_REC) as libc::c_ulong,
        None,
    )?;
    if read_only {
        mount_call(
            None,
            target,
            None,
            (libc::MS_BIND | libc::MS_REMOUNT | libc::MS_RDONLY | libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC) as libc::c_ulong,
            None,
        )?;
    }
    Ok(())
}

pub fn mount_proc(target: &Path) -> io::Result<()> {
    mount_call(Some(Path::new("proc")), target, Some("proc"), (libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC) as libc::c_ulong, None)
}

/// Mount a fresh sysfs instance instead of bind-mounting the host's sysfs tree.
fn make_mount_tree_read_only(target: &Path) -> io::Result<()> {
    #[repr(C)]
    struct MountAttr {
        attr_set: u64,
        attr_clr: u64,
        propagation: u64,
        userns_fd: u64,
    }
    const AT_RECURSIVE: libc::c_uint = 0x8000;
    const MOUNT_ATTR_RDONLY: u64 = 0x0000_0001;
    const MOUNT_ATTR_NOSUID: u64 = 0x0000_0002;
    const MOUNT_ATTR_NODEV: u64 = 0x0000_0004;
    const MOUNT_ATTR_NOEXEC: u64 = 0x0000_0008;
    const SYS_MOUNT_SETATTR: libc::c_long = 442;
    let target = c_path(target)?;
    let attributes = MountAttr {
        attr_set: MOUNT_ATTR_RDONLY | MOUNT_ATTR_NOSUID | MOUNT_ATTR_NODEV | MOUNT_ATTR_NOEXEC,
        attr_clr: 0,
        propagation: 0,
        userns_fd: 0,
    };
    // SAFETY: target and attributes remain valid for the duration of mount_setattr(2).
    let result = unsafe {
        libc::syscall(
            SYS_MOUNT_SETATTR,
            libc::AT_FDCWD,
            target.as_ptr(),
            AT_RECURSIVE,
            &attributes,
            std::mem::size_of::<MountAttr>(),
        )
    };
    if result == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

pub fn mount_sys_read_only(target: &Path) -> io::Result<()> {
    let fresh = mount_call(
        Some(Path::new("sysfs")),
        target,
        Some("sysfs"),
        (libc::MS_RDONLY | libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC) as libc::c_ulong,
        None,
    );
    match fresh {
        Ok(()) => Ok(()),
        Err(error) if matches!(error.raw_os_error(), Some(libc::EPERM) | Some(libc::EACCES) | Some(libc::ENODEV)) => {
            // Some kernels do not permit a new sysfs mount from a non-initial user namespace.
            // The fallback exposes the host sysfs tree read-only, including all nested mounts.
            mount_call(
                Some(Path::new("/sys")),
                target,
                None,
                (libc::MS_BIND | libc::MS_REC) as libc::c_ulong,
                None,
            )?;
            make_mount_tree_read_only(target)
        }
        Err(error) => Err(error),
    }
}

pub fn pivot_root_and_detach(new_root: &Path) -> io::Result<()> {
    let new_root = ensure_root_is_not_host_root(new_root)?;
    let old_root = new_root.join(".orbit-old-root");
    match std::fs::symlink_metadata(&old_root) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "old-root mountpoint is not a real directory"));
        }
        Ok(_) => return Err(io::Error::new(io::ErrorKind::AlreadyExists, "old-root mountpoint already exists")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => std::fs::create_dir(&old_root)?,
        Err(error) => return Err(error),
    }
    let new_root_c = c_path(&new_root)?;
    let old_root_c = c_path(&old_root)?;
    // SAFETY: canonical non-host-root paths are supplied by the isolated child.
    if unsafe { libc::syscall(libc::SYS_pivot_root, new_root_c.as_ptr(), old_root_c.as_ptr()) } == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the string literal is NUL-terminated and chdir has no pointer lifetime beyond the call.
    if unsafe { libc::chdir(c"/".as_ptr()) } == -1 { return Err(io::Error::last_os_error()); }
    // SAFETY: the detached old-root path is fixed and NUL-terminated.
    if unsafe { libc::umount2(c"/.orbit-old-root".as_ptr(), libc::MNT_DETACH) } == -1 {
        return Err(io::Error::last_os_error());
    }
    std::fs::remove_dir("/.orbit-old-root")
}

pub fn ensure_root_is_not_host_root(root: &Path) -> io::Result<PathBuf> {
    let canonical = root.canonicalize()?;
    if canonical == Path::new("/") {
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, "refusing to use host root as container root"));
    }
    Ok(canonical)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn rejects_relative_overlay_paths() {
        let error = mount_overlay(Path::new("lower"), Path::new("/u"), Path::new("/w"), Path::new("/m"))
            .expect_err("relative path must be rejected before mount");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
    #[test] fn refuses_host_root_as_new_root() {
        let error = ensure_root_is_not_host_root(Path::new("/")).expect_err("host root must be rejected");
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    }
}
