#![cfg(all(target_os = "macos", feature = "proc"))]
#![expect(
  clippy::disallowed_types,
  reason = "integration tests share process-wide fixtures across threads with a lock and counters"
)]

//! Integration tests for [`ProcSpawnDriver`] on macOS (`posix_spawnp`, `CLOEXEC`, `kill`).
//!
//! The environment, cwd and allow-list case re-executes this test binary with
//! `--exact`, so the child side runs the same test function and branches on an
//! environment variable before doing anything else. Child output bypasses the
//! libtest capture hook by writing to the raw standard descriptors.

use std::{
  env,
  ffi::OsStr,
  fs,
  io::{self, Read, Write},
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use fs::File;
use hio_mac::MacDriver;
use hio_queue::SpinMutex;
use hio_trait::{DriverCfg, PathView, ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode};
use libc::{
  EBADF, F_DUPFD_CLOEXEC, F_GETFD, F_SETFD, FD_CLOEXEC, SIGKILL, SIGSTOP, STDIN_FILENO,
  STDOUT_FILENO, WEXITSTATUS, WIFEXITED, WIFSIGNALED, WIFSTOPPED, WSTOPSIG, WTERMSIG, WUNTRACED,
  c_char, close, dup2, fcntl, getcwd, pid_t, pipe, waitpid, write,
};

/// Environment variable selecting the child helper branch.
const CHILD_MODE: &str = "HIO_MAC_PROC_CHILD";

/// Environment variable carrying the round-trip override.
const ENV_KEY: &str = "HIO_PROC_ENV";

/// Environment variable carrying the inherited descriptor number.
const ENV_ALLOW_FD: &str = "HIO_MAC_PROC_FD_ALLOW";
/// Environment variable carrying the denied descriptor number.
const ENV_DENY_FD: &str = "HIO_MAC_PROC_FD_DENY";

/// Test name re-executed by the helper child.
const TEST_SPAWN: &str = "spawn_env_cwd_pipe_and_inherit_allowlist";

/// Frame around a helper payload.
///
/// libtest writes its own "running N tests" header to the inherited stdout
/// before the helper body runs, so each payload is delimited and the parent
/// compares only the framed bytes.
const MARK: &str = "\u{1}hio-mac-proc\u{1}";

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir {
  dir: PathBuf,
}

impl TempDir {
  fn new(tag: &str) -> Self {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = env::temp_dir().join(format!("hio_mac_proc_{}_{tag}_{seq}", process::id()));
    fs::create_dir_all(&dir).expect("create temp dir");
    Self { dir }
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

/// Borrows `path` as the contract view.
fn vp<T: AsRef<Path> + ?Sized>(path: &T) -> PathView<'_> {
  PathView::from(path.as_ref())
}

fn pipe_cloexec() -> (OwnedFd, OwnedFd) {
  let mut pipe_fd = [0; 2];
  // SAFETY: valid 2-int array.
  assert_eq!(unsafe { pipe(pipe_fd.as_mut_ptr()) }, 0);
  // SAFETY: fresh pipe fds.
  let rd = unsafe { OwnedFd::from_raw_fd(pipe_fd[0]) };
  // SAFETY: fresh pipe fds.
  let wr = unsafe { OwnedFd::from_raw_fd(pipe_fd[1]) };
  // SAFETY: live pipe fds.
  unsafe {
    assert!(fcntl(rd.as_raw_fd(), F_SETFD, FD_CLOEXEC) >= 0);
    assert!(fcntl(wr.as_raw_fd(), F_SETFD, FD_CLOEXEC) >= 0);
  }
  (rd, wr)
}

/// Reads one descriptor number from the environment.
fn env_fd(key: &str) -> RawFd {
  env::var(key)
    .expect("descriptor environment variable")
    .parse()
    .expect("descriptor number")
}

/// Writes `byte_li` to `fd`, retrying interruptions and short writes.
fn write_fd(fd: RawFd, byte_li: &[u8]) -> bool {
  let mut off = 0usize;
  while off < byte_li.len() {
    // SAFETY: `fd` is a live descriptor and the tail of `byte_li` is readable.
    let n = unsafe { write(fd, byte_li[off..].as_ptr().cast(), byte_li.len() - off) };
    if n < 0 {
      if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
        continue;
      }
      return false;
    }
    if n == 0 {
      return false;
    }
    off += n as usize;
  }
  true
}

/// Returns the payload framed by [`MARK`] inside `text`.
fn framed(text: &str) -> &str {
  text
    .split(MARK)
    .nth(1)
    .expect("helper payload frame was missing")
}

/// Allow-list helper: the denied descriptor must be gone, the kept one usable.
fn child_allowlist_entry() -> ! {
  let allow = env_fd(ENV_ALLOW_FD);
  let deny = env_fd(ENV_DENY_FD);
  // SAFETY: `F_GETFD` only probes this process's descriptor table.
  if unsafe { fcntl(deny, F_GETFD) } >= 0 {
    process::exit(73);
  }
  if io::Error::last_os_error().raw_os_error() != Some(EBADF) {
    process::exit(75);
  }
  if !write_fd(allow, b"allowed") {
    process::exit(70);
  }

  let val = env::var(ENV_KEY).unwrap_or_default();
  let mut buf = [0u8; 4096];
  // SAFETY: `buf` offers its whole length as writable memory.
  if unsafe { getcwd(buf.as_mut_ptr().cast::<c_char>(), buf.len()) }.is_null() {
    process::exit(72);
  }
  let len = buf.iter().position(|&byte| byte == 0).unwrap_or(0);
  let mut out = Vec::with_capacity(len + val.len() + MARK.len() * 2 + 1);
  out.extend_from_slice(MARK.as_bytes());
  out.extend_from_slice(&buf[..len]);
  out.push(b':');
  out.extend_from_slice(val.as_bytes());
  out.extend_from_slice(MARK.as_bytes());
  if !write_fd(STDOUT_FILENO, &out) {
    process::exit(71);
  }
  process::exit(0)
}

#[test]
fn spawn_env_cwd_pipe_and_inherit_allowlist() {
  if env::var_os(CHILD_MODE).is_some() {
    child_allowlist_entry();
  }
  let _guard = LOW_FD_LOCK.lock();
  let tmp = TempDir::new("spawn");
  let canon_dir = fs::canonicalize(&tmp.dir).expect("canonicalize");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");

  let (allow_rd, allow_wr) = pipe_cloexec();
  let (deny_rd, deny_wr) = pipe_cloexec();
  let allow_num = allow_wr.as_raw_fd();
  let deny_num = deny_wr.as_raw_fd();
  let allow_str = allow_num.to_string();
  let deny_str = deny_num.to_string();

  let exe = env::current_exe().expect("current exe");
  let arg_li = [
    PathView::new(b"--exact"),
    PathView::new(TEST_SPAWN.as_bytes()),
  ];
  let env_li = [
    (PathView::new(CHILD_MODE.as_bytes()), PathView::new(b"1")),
    (
      PathView::new(ENV_KEY.as_bytes()),
      PathView::new(b"mac_spawn_ok"),
    ),
    (
      PathView::new(ENV_ALLOW_FD.as_bytes()),
      PathView::new(allow_str.as_bytes()),
    ),
    (
      PathView::new(ENV_DENY_FD.as_bytes()),
      PathView::new(deny_str.as_bytes()),
    ),
  ];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_env_li(&env_li)
    .with_cwd(Some(vp(&canon_dir)))
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Pipe)
    .with_stderr(StdioMode::Null);

  let spawned = driver
    .proc_spawn(vp(&exe), &opt, &[allow_num])
    .expect("proc_spawn");

  // Drop parent write ends so read ends hit EOF when child exits.
  drop(allow_wr);
  drop(deny_wr);

  // SAFETY: `spawned.stdout` is an open pipe read fd owned by caller.
  let mut out_file = unsafe { File::from_raw_fd(spawned.stdout.expect("stdout pipe")) };
  let mut out_str = String::new();
  out_file.read_to_string(&mut out_str).expect("read stdout");
  let expected = format!("{}:mac_spawn_ok", canon_dir.display());
  assert_eq!(framed(&out_str), expected.as_str());

  let mut allow_file = File::from(allow_rd);
  let mut deny_file = File::from(deny_rd);
  let mut allow_buf = String::new();
  let mut deny_buf = String::new();
  allow_file
    .read_to_string(&mut allow_buf)
    .expect("read allow");
  deny_file.read_to_string(&mut deny_buf).expect("read deny");
  assert_eq!(allow_buf, "allowed");
  assert!(deny_buf.is_empty(), "denied descriptor leaked: {deny_buf}");

  let mut st = 0;
  // SAFETY: reaping spawned child pid.
  let waited = unsafe { waitpid(spawned.pid as pid_t, &raw mut st, 0) };
  assert_eq!(waited, spawned.pid as pid_t);
  assert!(WIFEXITED(st));
  assert_eq!(WEXITSTATUS(st), 0);

  // Also test interactive process signal kill.
  let sleep_arg_li = [vp(OsStr::new("30"))];
  let opt_kill = SpawnOpt::new()
    .with_arg_li(&sleep_arg_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let sleeper = driver
    .proc_spawn(vp(Path::new("/bin/sleep")), &opt_kill, &[])
    .expect("spawn sleep");
  driver
    .proc_kill(sleeper.pid, ProcSignal::Kill)
    .expect("proc_kill");
  let mut st2 = 0;
  // SAFETY: reaping killed child.
  let waited2 = unsafe { waitpid(sleeper.pid as pid_t, &raw mut st2, 0) };
  assert_eq!(waited2, sleeper.pid as pid_t);
  assert!(WIFSIGNALED(st2));
  assert_eq!(WTERMSIG(st2), SIGKILL);
}

#[test]
fn suspend_and_resume_process() {
  let _guard = LOW_FD_LOCK.lock();
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let arg_li = [vp(OsStr::new("30"))];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let sleeper = driver
    .proc_spawn(vp(Path::new("/bin/sleep")), &opt, &[])
    .expect("spawn sleep");

  driver
    .proc_kill(sleeper.pid, ProcSignal::Suspend)
    .expect("suspend");
  let mut st = 0;
  // SAFETY: wait for the suspended child state transition.
  let stopped_pid = unsafe { waitpid(sleeper.pid as pid_t, &raw mut st, WUNTRACED) };
  assert_eq!(stopped_pid, sleeper.pid as pid_t);
  assert!(WIFSTOPPED(st));
  assert_eq!(WSTOPSIG(st), SIGSTOP);

  driver
    .proc_kill(sleeper.pid, ProcSignal::Resume)
    .expect("resume");
  driver
    .proc_kill(sleeper.pid, ProcSignal::Kill)
    .expect("kill");

  let mut kill_st = 0;
  // SAFETY: reap terminated child.
  let reaped = unsafe { waitpid(sleeper.pid as pid_t, &raw mut kill_st, 0) };
  assert_eq!(reaped, sleeper.pid as pid_t);
  assert!(WIFSIGNALED(kill_st));
  assert_eq!(WTERMSIG(kill_st), SIGKILL);
}

#[test]
fn spawn_lifted_pipes_preserve_stdin_and_stdout() {
  let _guard = LOW_FD_LOCK.lock();
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let opt = SpawnOpt::new()
    .with_stdin(StdioMode::Pipe)
    .with_stdout(StdioMode::Pipe)
    .with_stderr(StdioMode::Null);
  let child = driver
    .proc_spawn(vp(Path::new("/bin/cat")), &opt, &[])
    .expect("spawn cat");
  // SAFETY: reading spawned child stdin/stdout pipes.
  let mut in_file = unsafe { File::from_raw_fd(child.stdin.expect("stdin pipe")) };
  in_file.write_all(b"lifted-pipe-ok").expect("write stdin");
  drop(in_file);

  // SAFETY: reading spawned child stdout pipe.
  let mut out_file = unsafe { File::from_raw_fd(child.stdout.expect("stdout pipe")) };
  let mut out = String::new();
  out_file.read_to_string(&mut out).expect("read stdout");
  assert_eq!(out, "lifted-pipe-ok");

  let mut st = 0;
  // SAFETY: reaping spawned child pid.
  let waited = unsafe { waitpid(child.pid as pid_t, &raw mut st, 0) };
  assert_eq!(waited, child.pid as pid_t);
  assert!(WIFEXITED(st));
  assert_eq!(WEXITSTATUS(st), 0);
}

static LOW_FD_LOCK: SpinMutex<()> = SpinMutex::new(());

struct StdFdGuard {
  saved_in: Option<OwnedFd>,
  saved_out: Option<OwnedFd>,
}

impl StdFdGuard {
  fn save_and_close_0_1() -> Self {
    fn save_fd(fd: RawFd) -> Option<OwnedFd> {
      // SAFETY: probing and duplicating `fd` above stderr if currently open.
      let dup_fd = unsafe { fcntl(fd, F_DUPFD_CLOEXEC, 3) };
      if dup_fd >= 0 {
        // SAFETY: `dup_fd` is a newly created descriptor owned here.
        Some(unsafe { OwnedFd::from_raw_fd(dup_fd) })
      } else {
        None
      }
    }

    let saved_in = save_fd(STDIN_FILENO);
    let saved_out = save_fd(STDOUT_FILENO);
    // SAFETY: closing standard input/output inside `LOW_FD_LOCK` for this test.
    unsafe {
      let _ = close(STDIN_FILENO);
      let _ = close(STDOUT_FILENO);
    }
    Self {
      saved_in,
      saved_out,
    }
  }
}

impl Drop for StdFdGuard {
  fn drop(&mut self) {
    for (orig, saved) in [
      (STDIN_FILENO, self.saved_in.take()),
      (STDOUT_FILENO, self.saved_out.take()),
    ] {
      if let Some(fd) = saved {
        // SAFETY: restoring original standard descriptor saved in `save_fd`.
        let _ = unsafe { dup2(fd.as_raw_fd(), orig) };
      } else {
        // SAFETY: descriptor was originally closed; ensure it stays closed.
        let _ = unsafe { close(orig) };
      }
    }
  }
}

#[test]
fn spawn_stderr_pipe_with_low_fds_closed_does_not_clobber_or_eof() {
  let _guard = LOW_FD_LOCK.lock();
  let _std_guard = StdFdGuard::save_and_close_0_1();
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");

  // Case 1: stdin = Null, stdout = Null, stderr = Pipe.
  let arg_null = [
    vp(OsStr::new("-c")),
    vp(OsStr::new("printf 'gv6_95_null_null_pipe' >&2")),
  ];
  let opt1 = SpawnOpt::new()
    .with_arg_li(&arg_null)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Pipe);
  let child1 = driver
    .proc_spawn(vp(Path::new("/bin/sh")), &opt1, &[])
    .expect("spawn null/null/pipe");
  assert!(child1.stdin.is_none());
  assert!(child1.stdout.is_none());
  // SAFETY: `child1.stderr` is an owned parent read end of the child stderr pipe.
  let mut err1 = unsafe { File::from_raw_fd(child1.stderr.expect("stderr pipe 1")) };
  let mut buf1 = Vec::new();
  err1.read_to_end(&mut buf1).expect("read stderr 1");
  assert_eq!(buf1, b"gv6_95_null_null_pipe");
  let mut st1 = 0;
  // SAFETY: reaping spawned child pid.
  let waited1 = unsafe { waitpid(child1.pid as pid_t, &raw mut st1, 0) };
  assert_eq!(waited1, child1.pid as pid_t);
  assert!(WIFEXITED(st1));
  assert_eq!(WEXITSTATUS(st1), 0);

  // Case 2: stdin = Pipe, stdout = Null, stderr = Pipe.
  let arg_pipe = [vp(OsStr::new("-c")), vp(OsStr::new("cat >&2"))];
  let opt2 = SpawnOpt::new()
    .with_arg_li(&arg_pipe)
    .with_stdin(StdioMode::Pipe)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Pipe);
  let child2 = driver
    .proc_spawn(vp(Path::new("/bin/sh")), &opt2, &[])
    .expect("spawn pipe/null/pipe");
  assert!(child2.stdout.is_none());
  // SAFETY: `child2.stdin` is an owned parent write end of the child stdin pipe.
  let mut in2 = unsafe { File::from_raw_fd(child2.stdin.expect("stdin pipe 2")) };
  in2
    .write_all(b"gv6_95_pipe_null_pipe")
    .expect("write stdin 2");
  drop(in2);
  // SAFETY: `child2.stderr` is an owned parent read end of the child stderr pipe.
  let mut err2 = unsafe { File::from_raw_fd(child2.stderr.expect("stderr pipe 2")) };
  let mut buf2 = Vec::new();
  err2.read_to_end(&mut buf2).expect("read stderr 2");
  assert_eq!(buf2, b"gv6_95_pipe_null_pipe");
  let mut st2 = 0;
  // SAFETY: reaping spawned child pid.
  let waited2 = unsafe { waitpid(child2.pid as pid_t, &raw mut st2, 0) };
  assert_eq!(waited2, child2.pid as pid_t);
  assert!(WIFEXITED(st2));
  assert_eq!(WEXITSTATUS(st2), 0);
}
