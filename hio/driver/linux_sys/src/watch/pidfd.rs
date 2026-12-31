//! Process exit monitoring via `pidfd` and raw poll readiness decoding.

use std::{
  future::Future,
  mem::zeroed,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  rc::Rc,
};

use hio_posix::err::{last_os_err, retry_eintr};
use hio_trait::{ErrorKind, IoError, IoResult, ProcExitStatus, RawPollKind, RawPollReady};
use libc::{
  CLD_DUMPED, CLD_EXITED, CLD_KILLED, EINVAL, ESRCH, P_PIDFD, POLLERR, POLLHUP, POLLIN, POLLNVAL,
  POLLOUT, POLLPRI, POLLRDHUP, POLLRDNORM, POLLWRNORM, SYS_pidfd_open, WEXITED, WEXITSTATUS,
  WIFEXITED, WIFSIGNALED, WNOHANG, WTERMSIG, c_int, c_uint, id_t, pid_t, siginfo_t, syscall,
  waitid, waitpid,
};

/// Error reported for a wait status outside the defined `CLD_*` classes.
#[inline]
fn status_error() -> IoError {
  IoError::new(ErrorKind::InvalidData)
}

/// Waits for `pid` to exit, reaping its status.
///
/// `poll_fd` parks on the `pidfd` until it reports readiness. The ring loop
/// submits a poll operation that holds its own reference, so a cancelled wait
/// keeps the descriptor open until that request completes; the epoll loop
/// unregisters the descriptor before the wait future releases it.
pub async fn wait_proc_exit<F, Fut>(pid: u32, mut poll_fd: F) -> IoResult<ProcExitStatus>
where
  F: FnMut(Rc<OwnedFd>) -> Fut,
  Fut: Future<Output = IoResult<u32>>,
{
  let fd = match open_pidfd(pid) {
    Ok(fd) => Rc::new(fd),
    Err(err) => {
      if err.raw_os_error() == Some(ESRCH)
        && let Some(status) = try_reap_pid(pid)?
      {
        return Ok(status);
      }
      return Err(err);
    }
  };
  loop {
    if let Some(status) = reap_pidfd(fd.as_raw_fd(), pid)? {
      return Ok(status);
    }
    poll_fd(Rc::clone(&fd)).await?;
  }
}

/// Waits once on `handle` for `kind` and decodes the readiness report.
///
/// `poll_mask` submits the wait for a poll mask and reports the mask the kernel
/// returned. Both Linux loops report the same poll bit values, so one decoder
/// serves the `epoll` and `io_uring` paths.
pub async fn wait_raw_fd<F, Fut>(
  handle: RawFd,
  kind: RawPollKind,
  poll_mask: F,
) -> IoResult<RawPollReady>
where
  F: FnOnce(u32) -> Fut,
  Fut: Future<Output = IoResult<u32>>,
{
  if handle < 0 {
    return Err(IoError::closed());
  }
  let revent_mask = poll_mask(raw_poll_mask(kind)).await?;
  Ok(decode_poll_ready(revent_mask))
}

/// Opens a `pidfd` that becomes readable when `pid` exits.
///
/// Passing `0` for the flags always sets `O_CLOEXEC` and works from Linux 5.3
/// (and 4.9 backports) without requiring the Linux 5.10 `PIDFD_NONBLOCK` flag:
/// reaping always uses `WNOHANG` and waiting for readiness goes through
/// `epoll` or `io_uring`. Kernels older than 5.3 report `ENOSYS`, which surfaces
/// as `ErrorKind::Unsupported`; an already-reaped process reports `ESRCH`.
pub fn open_pidfd(pid: u32) -> IoResult<OwnedFd> {
  if pid == 0 || pid_t::try_from(pid).is_err() {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  // SAFETY: `pidfd_open` takes scalar arguments only; a successful call returns
  // a fresh descriptor that no other owner holds.
  let raw = unsafe { syscall(SYS_pidfd_open, pid as c_int, 0 as c_uint) };
  if raw < 0 {
    return Err(last_os_err());
  }
  // SAFETY: the kernel descriptor number fits the `int` return type it is
  // reported through.
  let raw = raw as c_int;
  // SAFETY: `raw` is a fresh descriptor and this value is its only owner.
  Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

/// Reaps the child behind `pidfd` without blocking, reporting `None` while it
/// still runs.
///
/// `pid` identifies the same child, so a kernel that lacks `waitid(P_PIDFD)`
/// can fall back to `waitpid`.
pub fn reap_pidfd(pidfd: RawFd, pid: u32) -> IoResult<Option<ProcExitStatus>> {
  let mut info: siginfo_t = {
    // SAFETY: every field of `siginfo_t` is plain data, so an all-zero value is
    // a valid initialized record for `waitid` to fill.
    unsafe { zeroed() }
  };
  if let Err(err) = retry_eintr(|| {
    // SAFETY: `info` is a writable record and `pidfd` is a live descriptor for
    // the whole call.
    unsafe { waitid(P_PIDFD, pidfd as id_t, &raw mut info, WEXITED | WNOHANG) }
  }) {
    if err.raw_os_error() == Some(EINVAL) {
      // Kernels such as Linux 5.3 or 4.9 backports can provide
      // `pidfd_open`/`pidfd_poll` without `waitid(P_PIDFD)`, reporting
      // `EINVAL`; reap the child through `waitpid` instead.
      return try_reap_pid(pid);
    }
    return Err(err);
  }
  // SAFETY: `waitid` filled `info` before succeeding, and the child class
  // fields are valid for every completed `waitid` call.
  let exited_pid = unsafe { info.si_pid() };
  if exited_pid == 0 {
    return Ok(None);
  }
  // SAFETY: the same completed wait filled the exit-status union.
  let status = unsafe { info.si_status() };
  match info.si_code {
    CLD_EXITED => Ok(Some(ProcExitStatus::Exited(status))),
    CLD_KILLED | CLD_DUMPED => Ok(Some(ProcExitStatus::Signaled(status))),
    _ => Err(status_error()),
  }
}

/// Reaps `pid` through `waitpid` when a `pidfd` cannot be opened.
///
/// This closes the transient window where the child exit lands before the
/// watch registers.
pub fn try_reap_pid(pid: u32) -> IoResult<Option<ProcExitStatus>> {
  if pid == 0 || pid_t::try_from(pid).is_err() {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  let mut status: c_int = 0;
  let res = retry_eintr(|| {
    // SAFETY: `status` is a writable local and `pid` is a valid positive id.
    unsafe { waitpid(pid as pid_t, &raw mut status, WNOHANG) }
  })?;
  if res == 0 {
    return Ok(None);
  }
  if res != pid as pid_t {
    return Err(status_error());
  }
  if WIFEXITED(status) {
    Ok(Some(ProcExitStatus::Exited(WEXITSTATUS(status))))
  } else if WIFSIGNALED(status) {
    Ok(Some(ProcExitStatus::Signaled(WTERMSIG(status))))
  } else {
    Err(status_error())
  }
}

/// Translates a readiness direction into the poll mask a kernel wait uses.
#[inline]
pub fn raw_poll_mask(kind: RawPollKind) -> u32 {
  match kind {
    RawPollKind::Read => POLLIN as u32,
    RawPollKind::Write => POLLOUT as u32,
    RawPollKind::ReadWrite => (POLLIN | POLLOUT) as u32,
  }
}

/// Decodes the readiness flags of one poll result.
#[inline]
pub fn decode_poll_ready(revent_mask: u32) -> RawPollReady {
  RawPollReady {
    readable: (revent_mask & (POLLIN as u32 | POLLRDNORM as u32 | POLLPRI as u32)) != 0,
    writable: (revent_mask & (POLLOUT as u32 | POLLWRNORM as u32)) != 0,
    hup: (revent_mask & (POLLHUP as u32 | POLLRDHUP as u32)) != 0,
    err: (revent_mask & (POLLERR as u32 | POLLNVAL as u32)) != 0,
  }
}
