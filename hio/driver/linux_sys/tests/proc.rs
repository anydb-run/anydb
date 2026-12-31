#![cfg(all(target_os = "linux", feature = "proc"))]
#![cfg(not(miri))]

//! Integration tests for race-free spawn/kill in `hio_linux_sys::proc`.
//!
//! Each helper child re-executes this test binary with `--exact`, so the child
//! side runs the very same test function and branches on an environment
//! variable before doing anything else. Child output bypasses the libtest
//! capture hook by writing to the raw standard descriptors.

#![expect(
  clippy::disallowed_types,
  reason = "the spawn tests serialise process-wide state and name temporary paths with a mutex and an atomic counter"
)]

use std::{
  env, fs,
  io::{self, Read, Write},
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  path::{Path, PathBuf},
  process,
  sync::{
    Mutex, MutexGuard,
    atomic::{AtomicU64, Ordering},
  },
  thread,
  time::Duration,
};

use fs::File;
use hio_linux_sys::proc::proc_spawn;
use hio_posix::proc::proc_kill;
use hio_trait::{PathView, ProcSignal, SpawnOpt, StdioMode};
use libc::{
  EACCES, EBADF, ENOENT, F_GETFD, F_SETFD, SIGKILL, SIGSTOP, SIGTERM, STDERR_FILENO, STDIN_FILENO,
  STDOUT_FILENO, WEXITSTATUS, WIFEXITED, WIFSIGNALED, WIFSTOPPED, WNOHANG, WSTOPSIG, WTERMSIG,
  WUNTRACED, c_char, c_int, fcntl, getcwd, pid_t, pipe, read, waitpid, write,
};

/// Environment variable selecting the child helper branch.
const CHILD_MODE: &str = "HIO_POSIX_PROC_CHILD";

/// Environment variable carrying the round-trip override.
const ENV_KEY: &str = "HIO_POSIX_PROC_ENV";

/// Environment variables carrying the two inherited descriptor numbers.
const ENV_ALLOW_FD: &str = "HIO_POSIX_PROC_FD_ALLOW";
/// Descriptor number that must stay closed in the child.
const ENV_DENY_FD: &str = "HIO_POSIX_PROC_FD_DENY";

/// Test names re-executed by the helper child.
const TEST_STDIO: &str = "stdio_pipe_round_trip";
const TEST_ENV: &str = "env_override_and_cwd";
const TEST_INHERIT: &str = "inherit_allow_list_isolation";
const TEST_KILL: &str = "proc_kill_signal";

/// Frame around a helper payload.
///
/// libtest writes its own "running N tests" header to the inherited stdout
/// before the helper body runs, so each payload is delimited and the parent
/// compares only the framed bytes.
const MARK: &str = "\u{1}hio-proc\u{1}";

/// Serializes process-wide `waitpid(-1, ...)` probes against sibling tests.
static PROC_LOCK: Mutex<()> = Mutex::new(());

fn lock_proc() -> MutexGuard<'static, ()> {
  PROC_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Scratch directory removed on drop.
struct TempDir {
  dir: PathBuf,
}

impl TempDir {
  fn new(tag: &str) -> Self {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = env::temp_dir().join(format!("hio_posix_proc_{}_{tag}_{seq}", process::id()));
    fs::create_dir_all(&dir).expect("create temp dir");
    Self { dir }
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

/// Borrows `path` as the spawn contract view.
fn vp<T: AsRef<Path> + ?Sized>(path: &T) -> PathView<'_> {
  PathView::from(path.as_ref())
}

/// Builds the `--exact <test_name>` arguments that re-run one test.
fn helper_arg(test_name: &'static str) -> [PathView<'static>; 2] {
  [
    PathView::new(b"--exact"),
    PathView::new(test_name.as_bytes()),
  ]
}

/// Builds the environment override selecting one helper branch.
fn helper_env(mode: &'static str) -> [(PathView<'static>, PathView<'static>); 1] {
  [(
    PathView::new(CHILD_MODE.as_bytes()),
    PathView::new(mode.as_bytes()),
  )]
}

/// Writes `byte_li` to `fd` and exits when the descriptor rejects a full write.
fn write_fd(fd: RawFd, byte_li: &[u8]) {
  let mut off = 0usize;
  while off < byte_li.len() {
    // SAFETY: `fd` is a live descriptor and the tail of `byte_li` is readable.
    let n = unsafe { write(fd, byte_li[off..].as_ptr().cast(), byte_li.len() - off) };
    if n <= 0 {
      process::exit(70);
    }
    off += n as usize;
  }
}

/// Reads `fd` to end of file.
fn read_fd(fd: RawFd) -> Vec<u8> {
  let mut out = Vec::new();
  let mut buf = [0u8; 256];
  loop {
    // SAFETY: `fd` is a live descriptor and `buf` is writable memory.
    let n = unsafe { read(fd, buf.as_mut_ptr().cast(), buf.len()) };
    if n == 0 {
      return out;
    }
    if n < 0 {
      if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
        continue;
      }
      process::exit(71);
    }
    out.extend_from_slice(&buf[..n as usize]);
  }
}

/// Reads one descriptor number from the environment.
fn env_fd(key: &str) -> RawFd {
  env::var(key)
    .expect("descriptor environment variable")
    .parse()
    .expect("descriptor number")
}

/// Returns the payload framed by [`MARK`] inside `text`.
fn framed(text: &str) -> &str {
  text
    .split(MARK)
    .nth(1)
    .expect("helper payload frame was missing")
}

/// Round-trip helper: echoes stdin to stdout and stderr.
fn child_round_trip() -> ! {
  let input = read_fd(STDIN_FILENO);
  let mut out = Vec::with_capacity(input.len() + MARK.len() * 2 + 4);
  out.extend_from_slice(MARK.as_bytes());
  out.extend_from_slice(b"OUT:");
  out.extend_from_slice(&input);
  out.extend_from_slice(MARK.as_bytes());
  write_fd(STDOUT_FILENO, &out);
  let mut err = Vec::with_capacity(input.len() + MARK.len() * 2 + 4);
  err.extend_from_slice(MARK.as_bytes());
  err.extend_from_slice(b"ERR:");
  err.extend_from_slice(&input);
  err.extend_from_slice(MARK.as_bytes());
  write_fd(STDERR_FILENO, &err);
  process::exit(0)
}

/// Environment helper: prints `<cwd>:<HIO_POSIX_PROC_ENV>`.
fn child_env() -> ! {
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
  write_fd(STDOUT_FILENO, &out);
  process::exit(0)
}

/// Allow-list helper: the denied descriptor must be gone, the kept one usable.
fn child_inherit() -> ! {
  let allow = env_fd(ENV_ALLOW_FD);
  let deny = env_fd(ENV_DENY_FD);
  // SAFETY: `F_GETFD` only probes this process's descriptor table.
  if unsafe { fcntl(deny, F_GETFD) } >= 0 {
    process::exit(73);
  }
  if io::Error::last_os_error().raw_os_error() != Some(EBADF) {
    process::exit(75);
  }
  write_fd(allow, b"allowed");
  process::exit(0)
}

/// Child entry selected by [`CHILD_MODE`].
fn child_entry() -> ! {
  match env::var(CHILD_MODE).expect("child mode").as_str() {
    "round_trip" => child_round_trip(),
    "env" => child_env(),
    "inherit" => child_inherit(),
    "sleep" => loop {
      thread::sleep(Duration::from_secs(1));
    },
    _ => process::exit(64),
  }
}

/// Wraps one spawned parent pipe end.
fn file_from(raw: RawFd) -> fs::File {
  // SAFETY: `raw` is an owned descriptor returned by the spawn call.
  unsafe { File::from_raw_fd(raw) }
}

/// Waits for one direct child and returns its raw wait status.
fn wait_with(pid: u32, options: c_int) -> c_int {
  let raw = pid_t::try_from(pid).expect("pid fits pid_t");
  let mut status: c_int = 0;
  loop {
    // SAFETY: `raw` is a direct child of this process.
    let rc = unsafe { waitpid(raw, &raw mut status, options) };
    if rc >= 0 {
      return status;
    }
    if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
      panic!("waitpid failed for {pid}");
    }
  }
}

/// Asserts that no unreaped child of this test process remains.
fn assert_no_child() {
  let mut status: c_int = 0;
  // SAFETY: `waitpid(-1, WNOHANG)` only probes this process's child table.
  let rc = unsafe { waitpid(-1, &raw mut status, WNOHANG) };
  assert!(
    rc <= 0,
    "failed spawn left child {rc} behind after it returned"
  );
}

/// Creates one pipe whose ends keep `FD_CLOEXEC` cleared.
fn plain_pipe() -> (OwnedFd, OwnedFd) {
  let mut raw = [0 as c_int; 2];
  // SAFETY: `raw` points to two writable slots for the new descriptors.
  assert_eq!(unsafe { pipe(raw.as_mut_ptr()) }, 0);
  // SAFETY: both descriptors are fresh and their ownership moves here once.
  let (rd, wr) = unsafe { (OwnedFd::from_raw_fd(raw[0]), OwnedFd::from_raw_fd(raw[1])) };
  // SAFETY: both descriptors are live; clearing close-on-exec leaves them
  // inheritable so only the spawn allow-list may remove them.
  unsafe {
    assert!(fcntl(rd.as_raw_fd(), F_SETFD, 0) >= 0);
    assert!(fcntl(wr.as_raw_fd(), F_SETFD, 0) >= 0);
  }
  (rd, wr)
}

#[test]
fn stdio_pipe_round_trip() {
  if env::var_os(CHILD_MODE).is_some() {
    child_entry();
  }
  let _guard = lock_proc();
  let exe = env::current_exe().expect("current exe");
  let arg_li = helper_arg(TEST_STDIO);
  let env_li = helper_env("round_trip");
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_env_li(&env_li)
    .with_stdin(StdioMode::Pipe)
    .with_stdout(StdioMode::Pipe)
    .with_stderr(StdioMode::Pipe);
  let spawned = proc_spawn(vp(&exe), &opt, &[]).expect("proc_spawn");
  let mut stdin = file_from(spawned.stdin.expect("stdin pipe"));
  let mut stdout = file_from(spawned.stdout.expect("stdout pipe"));
  let mut stderr = file_from(spawned.stderr.expect("stderr pipe"));

  stdin.write_all(b"hello").expect("write stdin");
  drop(stdin);
  let mut out = String::new();
  stdout.read_to_string(&mut out).expect("read stdout");
  let mut err = String::new();
  stderr.read_to_string(&mut err).expect("read stderr");
  // libtest writes its own header to the inherited stdout, so compare only
  // the framed helper payload.
  assert_eq!(framed(&out), "OUT:hello");
  assert_eq!(framed(&err), "ERR:hello");

  let status = wait_with(spawned.pid, 0);
  assert!(WIFEXITED(status), "child did not exit: {status}");
  assert_eq!(WEXITSTATUS(status), 0);
}

#[test]
fn env_override_and_cwd() {
  if env::var_os(CHILD_MODE).is_some() {
    child_entry();
  }
  let _guard = lock_proc();
  let tmp = TempDir::new("env");
  let canon = fs::canonicalize(&tmp.dir).expect("canonicalize");
  let exe = env::current_exe().expect("current exe");
  let arg_li = helper_arg(TEST_ENV);
  let env_li = [
    (PathView::new(CHILD_MODE.as_bytes()), PathView::new(b"env")),
    (
      PathView::new(ENV_KEY.as_bytes()),
      PathView::new(b"posix_ok"),
    ),
  ];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_env_li(&env_li)
    .with_cwd(Some(vp(&canon)))
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Pipe)
    .with_stderr(StdioMode::Null);
  let spawned = proc_spawn(vp(&exe), &opt, &[]).expect("proc_spawn");

  let mut stdout = file_from(spawned.stdout.expect("stdout pipe"));
  let mut out = String::new();
  stdout.read_to_string(&mut out).expect("read stdout");
  let expected = format!("{}:posix_ok", canon.display());
  assert_eq!(framed(&out), expected.as_str());

  let status = wait_with(spawned.pid, 0);
  assert!(WIFEXITED(status), "child did not exit: {status}");
  assert_eq!(WEXITSTATUS(status), 0);
}

#[test]
fn inherit_allow_list_isolation() {
  if env::var_os(CHILD_MODE).is_some() {
    child_entry();
  }
  let _guard = lock_proc();
  let (allow_rd, allow_wr) = plain_pipe();
  let (deny_rd, deny_wr) = plain_pipe();
  let allow_num = allow_wr.as_raw_fd();
  let deny_num = deny_wr.as_raw_fd();
  let allow_str = allow_num.to_string();
  let deny_str = deny_num.to_string();

  let exe = env::current_exe().expect("current exe");
  let arg_li = helper_arg(TEST_INHERIT);
  let env_li = [
    (
      PathView::new(CHILD_MODE.as_bytes()),
      PathView::new(b"inherit"),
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
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let spawned = proc_spawn(vp(&exe), &opt, &[allow_num]).expect("proc_spawn");

  // Drop the parent write ends so both read ends observe EOF once the child
  // exits; the denied end must never receive a byte.
  drop(allow_wr);
  drop(deny_wr);
  let mut allow_file = File::from(allow_rd);
  let mut deny_file = File::from(deny_rd);
  let mut allow_out = String::new();
  let mut deny_out = String::new();
  allow_file
    .read_to_string(&mut allow_out)
    .expect("read allow pipe");
  deny_file
    .read_to_string(&mut deny_out)
    .expect("read deny pipe");
  assert_eq!(allow_out, "allowed");
  assert!(deny_out.is_empty(), "denied descriptor leaked: {deny_out}");

  let status = wait_with(spawned.pid, 0);
  assert!(WIFEXITED(status), "child did not exit: {status}");
  assert_eq!(WEXITSTATUS(status), 0, "denied fd or write failure");
}

#[test]
fn proc_kill_signal() {
  if env::var_os(CHILD_MODE).is_some() {
    child_entry();
  }
  let _guard = lock_proc();
  let exe = env::current_exe().expect("current exe");
  let arg_li = helper_arg(TEST_KILL);
  let env_li = helper_env("sleep");
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_env_li(&env_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);

  let child = proc_spawn(vp(&exe), &opt, &[]).expect("spawn for suspend");
  proc_kill(child.pid, ProcSignal::Suspend).expect("suspend");
  let stopped = wait_with(child.pid, WUNTRACED);
  assert!(WIFSTOPPED(stopped), "child did not stop: {stopped}");
  assert_eq!(WSTOPSIG(stopped), SIGSTOP);

  proc_kill(child.pid, ProcSignal::Resume).expect("resume");
  proc_kill(child.pid, ProcSignal::Terminate).expect("terminate");
  let terminated = wait_with(child.pid, 0);
  assert!(
    WIFSIGNALED(terminated),
    "child did not terminate: {terminated}"
  );
  assert_eq!(WTERMSIG(terminated), SIGTERM);

  let killed_child = proc_spawn(vp(&exe), &opt, &[]).expect("spawn for kill");
  proc_kill(killed_child.pid, ProcSignal::Kill).expect("kill");
  let killed = wait_with(killed_child.pid, 0);
  assert!(WIFSIGNALED(killed), "child did not die: {killed}");
  assert_eq!(WTERMSIG(killed), SIGKILL);
}

#[test]
fn spawn_rejects_missing_program_and_bad_fd() {
  if env::var_os(CHILD_MODE).is_some() {
    child_entry();
  }
  let _guard = lock_proc();
  let err = proc_spawn(vp(Path::new("/nonexistent-hio/x")), &SpawnOpt::new(), &[])
    .expect_err("absolute missing program was accepted");
  assert_eq!(err.raw_os_error(), Some(ENOENT));
  assert_no_child();

  let err = proc_spawn(
    PathView::new(b"hio_definitely_missing_program"),
    &SpawnOpt::new(),
    &[],
  )
  .expect_err("missing PATH lookup was accepted");
  assert_eq!(err.raw_os_error(), Some(ENOENT));
  assert_no_child();

  let tmp = TempDir::new("noexec");
  let plain = tmp.dir.join("plain.txt");
  fs::write(&plain, b"x").expect("write plain file");
  let err =
    proc_spawn(vp(&plain), &SpawnOpt::new(), &[]).expect_err("non-executable file was accepted");
  // The child reaches `execve` and reports its errno through the error pipe.
  assert_eq!(err.raw_os_error(), Some(EACCES));
  assert_no_child();

  let err = proc_spawn(vp(Path::new("/bin/true")), &SpawnOpt::new(), &[RawFd::MAX])
    .expect_err("closed inherited descriptor was accepted");
  assert_eq!(err.raw_os_error(), Some(EBADF));
  assert_no_child();
}
