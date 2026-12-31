#![cfg(all(target_os = "linux", feature = "proc"))]
#![cfg(not(miri))]

//! Integration tests for [`ProcSpawnDriver`] on Linux under both event loops.
//!
//! Each backend must spawn a child with a piped standard stream, honour the
//! inherited-descriptor allow-list so every other handle closes on exec, and
//! deliver a termination signal to a live child.

pub mod support;

use std::{
  ffi::OsStr,
  fs,
  io::Read,
  os::fd::{AsRawFd, FromRawFd, OwnedFd},
  path::Path,
};

use fs::File;
use hio_linux::{LinuxBackend, LinuxDriver};
use hio_trait::{PathView, ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode};
use libc::{
  O_CLOEXEC, SIGKILL, WEXITSTATUS, WIFEXITED, WIFSIGNALED, WTERMSIG, c_int, pid_t, pipe2, waitpid,
};
use support::try_driver;

#[test]
fn proc_driver_contract_on_both_backend() {
  run_backend(LinuxBackend::IoUring);
  run_backend(LinuxBackend::Epoll);
}

/// Runs the full contract against one event loop, skipping unavailable loops.
fn run_backend(backend: LinuxBackend) {
  let Some(driver) = try_driver(backend) else {
    return;
  };
  pipe_and_allow_list(&driver);
  kill_child(&driver);
}

/// Borrows `path` as the contract view.
fn vp<T: AsRef<Path> + ?Sized>(path: &T) -> PathView<'_> {
  PathView::from(path.as_ref())
}

/// Creates one close-on-exec pipe owned by the test.
fn pipe_cloexec() -> (OwnedFd, OwnedFd) {
  let mut fd = [0 as c_int; 2];
  // SAFETY: `fd` points to two writable slots for the new descriptors.
  let rc = unsafe { pipe2(fd.as_mut_ptr(), O_CLOEXEC) };
  assert_eq!(rc, 0, "pipe2 failed");
  // SAFETY: the call opened both descriptors and each is adopted exactly once.
  unsafe { (OwnedFd::from_raw_fd(fd[0]), OwnedFd::from_raw_fd(fd[1])) }
}

/// Spawns a child whose stdout and allow-listed handle carry its report.
fn pipe_and_allow_list(driver: &LinuxDriver) {
  let (allow_rd, allow_wr) = pipe_cloexec();
  let (deny_rd, deny_wr) = pipe_cloexec();
  let allow_fd = allow_wr.as_raw_fd();
  let deny_fd = deny_wr.as_raw_fd();

  let script = format!(
    "printf ready; printf allowed >&{allow_fd}; \
     (printf leak >&{deny_fd} 2>/dev/null || printf blocked >&{allow_fd})"
  );
  let arg_li = [vp(OsStr::new("-c")), vp(OsStr::new(&script))];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Pipe)
    .with_stderr(StdioMode::Null);
  let spawned = driver
    .proc_spawn(vp(Path::new("/bin/sh")), &opt, &[allow_fd])
    .expect("proc_spawn");

  // The parent write ends must go so the reads below observe EOF.
  drop(allow_wr);
  drop(deny_wr);
  // SAFETY: `stdout` is an open pipe read end owned by this test.
  let mut stdout = unsafe { File::from_raw_fd(spawned.stdout.expect("stdout pipe")) };
  let mut ready = String::new();
  stdout.read_to_string(&mut ready).expect("read stdout");
  assert_eq!(ready, "ready");

  let mut allow = File::from(allow_rd);
  let mut deny = File::from(deny_rd);
  let mut allowed = String::new();
  let mut leaked = String::new();
  allow.read_to_string(&mut allowed).expect("read allow pipe");
  deny.read_to_string(&mut leaked).expect("read deny pipe");
  assert_eq!(
    allowed, "allowedblocked",
    "allow-listed handle must stay open"
  );
  assert!(
    leaked.is_empty(),
    "non allow-listed handle must close on exec"
  );

  reap_exit(spawned.pid);
}

/// Kills a live child and checks it died from `SIGKILL`.
fn kill_child(driver: &LinuxDriver) {
  let arg_li = [vp(OsStr::new("-c")), vp(OsStr::new("read line"))];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_stdin(StdioMode::Pipe)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let child = driver
    .proc_spawn(vp(Path::new("/bin/sh")), &opt, &[])
    .expect("spawn shell");
  // SAFETY: `stdin` is an open pipe write end owned by this test; keeping it
  // alive prevents `read line` from seeing EOF before `SIGKILL` arrives.
  let _stdin_wr = unsafe { OwnedFd::from_raw_fd(child.stdin.expect("stdin pipe")) };
  driver
    .proc_kill(child.pid, ProcSignal::Kill)
    .expect("proc_kill");

  let raw_pid = pid_t::try_from(child.pid).expect("child pid fits pid_t");
  let mut status: c_int = 0;
  // SAFETY: `raw_pid` is a direct child of this process that has not been reaped.
  let waited = unsafe { waitpid(raw_pid, &raw mut status, 0) };
  assert_eq!(waited, raw_pid, "reaping the killed child");
  assert!(WIFSIGNALED(status), "child must die from a signal");
  assert_eq!(WTERMSIG(status), SIGKILL);
}

/// Reaps a normally exiting child and checks its exit status.
fn reap_exit(pid: u32) {
  let raw_pid = pid_t::try_from(pid).expect("child pid fits pid_t");
  let mut status: c_int = 0;
  // SAFETY: `raw_pid` is a direct child of this process that has not been reaped.
  let waited = unsafe { waitpid(raw_pid, &raw mut status, 0) };
  assert_eq!(waited, raw_pid, "reaping the spawned child");
  assert!(WIFEXITED(status), "child did not exit normally");
  assert_eq!(WEXITSTATUS(status), 0, "child exit status");
}
