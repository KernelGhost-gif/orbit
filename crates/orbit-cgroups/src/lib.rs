#![deny(warnings)]
use orbit_core::{Identifier, ResourceVector};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug)]
pub struct CgroupLimits {
    pub resources: ResourceVector,
    pub memory_swap_max: u64,
    pub pids_max: u64,
    pub cpu_period_us: u64,
}
impl CgroupLimits {
    pub fn validate(self) -> io::Result<Self> {
        self.resources.validate().map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        if self.cpu_period_us == 0 || self.pids_max == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "period and pids limit must be non-zero"));
        }
        Ok(self)
    }
}

#[derive(Debug)]
pub struct CgroupV2 { path: PathBuf }
impl CgroupV2 {
    pub fn create(root: &Path, id: &Identifier, limits: CgroupLimits) -> io::Result<Self> {
        let limits = limits.validate()?;
        if !root.join("cgroup.controllers").exists() {
            return Err(io::Error::new(io::ErrorKind::NotFound, "not a cgroup v2 mount"));
        }
        let path = root.join(id.as_str());
        fs::create_dir(&path)?;
        let quota = limits.resources.cpu_millis.checked_mul(limits.cpu_period_us)
            .and_then(|value| value.checked_div(1000))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "CPU quota overflow"))?;
        let write_result = (|| {
            for (name, value) in [
                ("cpu.max", format!("{quota} {}\n", limits.cpu_period_us)),
                ("memory.max", format!("{}\n", limits.resources.memory_bytes)),
                ("memory.swap.max", format!("{}\n", limits.memory_swap_max)),
                ("pids.max", format!("{}\n", limits.pids_max)),
            ] {
                fs::write(path.join(name), value)?;
            }
            Ok::<(), io::Error>(())
        })();
        if let Err(error) = write_result {
            let _ = fs::remove_dir(&path);
            return Err(error);
        }
        Ok(Self { path })
    }
    pub fn attach_pid(&self, pid: u32) -> io::Result<()> {
        if pid == 0 { return Err(io::Error::new(io::ErrorKind::InvalidInput, "PID must be non-zero")); }
        fs::write(self.path.join("cgroup.procs"), format!("{pid}\n"))
    }
    pub fn path(&self) -> &Path { &self.path }
    pub fn remove(self) -> io::Result<()> { fs::remove_dir(self.path) }
}
