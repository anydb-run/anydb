//! Cross-platform liveness probing for spill file owner processes.

#[cfg(all(unix, not(target_os = "linux")))]
use std::io::Error as StdIoError;
use std::path::Path;

#[cfg(target_os = "linux")]
use hio_trait::ErrorKind as IoErrorKind;

#[cfg(target_os = "linux")]
use super::active_driver;

/// Liveness verdict for the process recorded in a spill file name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PidLiveness {
  /// The owner process still exists and may keep writing its spill files.
  Alive,
  /// The owner process is gone, so its spill files are orphans.
  Exited,
  /// The probe could not decide; spill files of this owner must be kept.
  Unknown,
}

/// Linux process-table root used to probe peer liveness on this platform.
#[cfg(target_os = "linux")]
const LINUX_PROC_ROOT: &str = "/proc";

/// Probes whether `pid` is still running through the platform process
/// facilities.
pub async fn probe_pid_liveness(pid: u32) -> PidLiveness {
  #[cfg(target_os = "linux")]
  {
    probe_pid_liveness_at(pid, Path::new(LINUX_PROC_ROOT)).await
  }
  #[cfg(not(target_os = "linux"))]
  {
    probe_os_pid(pid)
  }
}

/// Probes whether `pid` is still running, reading the Linux process table from
/// `proc_root`.
///
/// On Linux the table is read through the active `hio` driver, so an unreadable
/// table yields [`PidLiveness::Unknown`] instead of a false exit. Other
/// platforms ignore `proc_root` and query the OS signal table directly.
pub async fn probe_pid_liveness_at(pid: u32, proc_root: &Path) -> PidLiveness {
  if pid == 0 {
    return PidLiveness::Exited;
  }
  #[cfg(target_os = "linux")]
  {
    let Ok(driver) = active_driver() else {
      log::debug!("spill owner liveness probe has no active hio driver");
      return PidLiveness::Unknown;
    };
    match driver.metadata(proc_root.to_path_buf()).await {
      Ok(stat) if stat.is_dir => {}
      Ok(_) => {
        log::debug!("spill owner liveness probe root {proc_root:?} is not a directory");
        return PidLiveness::Unknown;
      }
      Err(err) => {
        log::debug!("spill owner liveness probe root {proc_root:?} is unreadable: {err}");
        return PidLiveness::Unknown;
      }
    }
    let proc_path = proc_root.join(pid.to_string());
    match driver.metadata(proc_path.clone()).await {
      Ok(_) => PidLiveness::Alive,
      Err(err) if err.kind() == IoErrorKind::NotFound => PidLiveness::Exited,
      Err(err) => {
        log::debug!("spill owner liveness probe failed for {proc_path:?}: {err}");
        PidLiveness::Unknown
      }
    }
  }
  #[cfg(not(target_os = "linux"))]
  {
    let _ = proc_root;
    probe_os_pid(pid)
  }
}

/// Queries the OS process table for `pid` with a zero signal that never
/// delivers anything.
#[cfg(all(unix, not(target_os = "linux")))]
fn probe_os_pid(pid: u32) -> PidLiveness {
  if pid == 0 {
    return PidLiveness::Exited;
  }
  let Ok(raw_pid) = libc::pid_t::try_from(pid) else {
    return PidLiveness::Unknown;
  };
  // SAFETY: signal 0 only checks that `raw_pid` exists and sends no signal.
  if unsafe { libc::kill(raw_pid, 0) } == 0 {
    return PidLiveness::Alive;
  }
  match StdIoError::last_os_error().raw_os_error() {
    Some(libc::ESRCH) => PidLiveness::Exited,
    // `EPERM` means the process exists under another user.
    Some(libc::EPERM) => PidLiveness::Alive,
    Some(errno) => {
      log::debug!("spill owner liveness probe failed for pid {pid}: errno {errno}");
      PidLiveness::Unknown
    }
    None => PidLiveness::Unknown,
  }
}

/// Platforms without a portable process query cannot prove an owner exited.
#[cfg(not(unix))]
fn probe_os_pid(pid: u32) -> PidLiveness {
  if pid == 0 {
    return PidLiveness::Exited;
  }
  log::debug!("spill owner liveness probe is unsupported for pid {pid}");
  PidLiveness::Unknown
}
