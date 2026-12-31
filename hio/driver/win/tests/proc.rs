#![cfg(all(target_os = "windows", feature = "proc"))]

//! Integration tests for [`ProcSpawnDriver`] on Windows.
//!
//! The child is the test binary itself: it is re-executed with `--ignored
//! --exact child_entry` and told what to do through an environment variable, so
//! the pipe, environment, working-directory and handle allow-list behaviour is
//! checked against a real process image.

use std::{
  env, fs,
  io::{self, BufRead, BufReader, Read, Write},
  mem::size_of,
  os::windows::{
    ffi::OsStrExt,
    io::{AsRawHandle, FromRawHandle, OwnedHandle},
  },
  path::{Path, PathBuf},
  process, ptr,
  rc::Rc,
  sync::atomic::{AtomicBool, Ordering},
  thread,
  time::{Duration, Instant},
};
#[cfg(feature = "signal")]
use std::{
  pin::pin,
  task::{Context, Poll, Waker},
};

use fs::File;
use hio_trait::{DriverCfg, ErrorKind, PathView, ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode};
#[cfg(feature = "signal")]
use hio_trait::{SignalDriver, SignalSet};
use hio_win::WinDriver;
use windows_sys::{
  Win32::{
    Foundation::{GENERIC_READ, GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE, WAIT_OBJECT_0},
    Security::SECURITY_ATTRIBUTES,
    Storage::FileSystem::{
      CREATE_ALWAYS, CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_BEGIN, FILE_SHARE_READ,
      FILE_SHARE_WRITE, FILE_TYPE_DISK, GetFileType, ReadFile, SYNCHRONIZE, SetFilePointerEx,
      WriteFile,
    },
    System::{
      Console::{AllocConsole, CTRL_BREAK_EVENT, SetConsoleCtrlHandler},
      Threading::{
        GetExitCodeProcess, INFINITE, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        WaitForSingleObject,
      },
    },
  },
  core::BOOL,
};

/// Name of the child-entry test inside this binary.
const CHILD_TEST: &str = "child_entry";
/// Environment variable that selects the child's behaviour.
const CHILD_MODE_ENV: &str = "HIO_PROC_CHILD";
/// Child mode that echoes pipes, environment and cwd.
const CHILD_MODE_ROUNDTRIP: &str = "roundtrip";
/// Child mode that probes inherited handle values.
const CHILD_MODE_HANDLE: &str = "handle";
/// Child mode that sleeps until the parent signals it.
const CHILD_MODE_SLEEP: &str = "sleep";
/// Child mode that waits for a console break event.
const CHILD_MODE_BREAK: &str = "break";
/// Line the break child prints once its handler is installed.
const CHILD_BREAK_READY: &str = "HIO_BREAK_READY";
/// Line the break child prints after its handler observed the event.
const CHILD_BREAK_SEEN: &str = "HIO_BREAK_SEEN";
/// Exit code the break child reports.
const CHILD_BREAK_CODE: u32 = 9;
/// How long the break child waits for the parent event.
const BREAK_TIMEOUT: Duration = Duration::from_secs(20);
/// Poll interval of the break child while it waits.
const BREAK_POLL: Duration = Duration::from_millis(10);
/// Environment variable carrying the token the allow-listed file holds.
const ALLOW_TOKEN_ENV: &str = "HIO_ALLOW_TOKEN";
/// Environment variable carrying the token the denied file holds.
const DENY_TOKEN_ENV: &str = "HIO_DENY_TOKEN";
/// Exit code the round-trip child reports.
const CHILD_EXIT_CODE: u32 = 7;
/// Time the sleeper child stays alive when nothing interrupts it.
const SLEEP_DURATION: Duration = Duration::from_secs(60);

/// Set once the child's console handler observes a break event.
static BREAK_SEEN: AtomicBool = AtomicBool::new(false);

/// Borrows `path` as the contract view.
fn vp(path: &Path) -> PathView<'_> {
  PathView::try_from(path).expect("test path is valid UTF-8")
}

/// Borrows `text` as a contract view.
fn vs(text: &str) -> PathView<'_> {
  PathView::new(text.as_bytes())
}

/// Re-executes this binary to run the ignored child entry point.
fn child_arg_li<'a>() -> [PathView<'a>; 4] {
  [
    vs("--ignored"),
    vs("--exact"),
    vs(CHILD_TEST),
    vs("--nocapture"),
  ]
}

/// Creates one driver whose completion port only this test harvests.
fn new_driver() -> Rc<WinDriver> {
  WinDriver::new(&DriverCfg::new())
    .expect("create the Windows driver")
    .0
}

/// Child entry point; only runs when the parent re-executes the binary.
#[test]
#[ignore = "spawned as a child process by the parent tests"]
fn child_entry() {
  let mode = env::var(CHILD_MODE_ENV).unwrap_or_default();
  match mode.as_str() {
    CHILD_MODE_ROUNDTRIP => child_roundtrip(),
    CHILD_MODE_HANDLE => child_handle(),
    CHILD_MODE_SLEEP => thread::sleep(SLEEP_DURATION),
    CHILD_MODE_BREAK => child_break(),
    other => panic!("unknown child mode: {other}"),
  }
}

/// Console handler of the break child; records the event and keeps it alive.
unsafe extern "system" fn break_handler(ctrl_type: u32) -> BOOL {
  if ctrl_type == CTRL_BREAK_EVENT {
    BREAK_SEEN.store(true, Ordering::Release);
    1
  } else {
    0
  }
}

/// Reports readiness, then waits for the parent's break event.
fn child_break() {
  // SAFETY: `break_handler` has the `PHANDLER_ROUTINE` signature and appending
  // it is the documented registration.
  let registered = unsafe { SetConsoleCtrlHandler(Some(break_handler), 1) };
  assert_ne!(registered, 0, "register the break handler");
  let mut out = io::stdout();
  writeln!(out, "{CHILD_BREAK_READY}").expect("report readiness");
  out.flush().expect("flush readiness");
  let deadline = Instant::now() + BREAK_TIMEOUT;
  while !BREAK_SEEN.load(Ordering::Acquire) {
    assert!(
      Instant::now() < deadline,
      "the child must receive CTRL_BREAK_EVENT"
    );
    thread::sleep(BREAK_POLL);
  }
  writeln!(out, "{CHILD_BREAK_SEEN}").expect("report the break event");
  out.flush().expect("flush the break report");
  process::exit(CHILD_BREAK_CODE as i32);
}

/// Echoes stdin, the overridden environment and the working directory.
fn child_roundtrip() {
  let mut input = String::new();
  io::stdin()
    .read_to_string(&mut input)
    .expect("read child stdin");
  let env_val = env::var("HIO_PROC_ENV").unwrap_or_default();
  let cwd = env::current_dir().expect("read child cwd");
  let mut out = io::stdout();
  writeln!(out, "HIO_STDIN={input}").expect("write child stdout");
  writeln!(out, "HIO_ENV={env_val}").expect("write child stdout");
  writeln!(out, "HIO_CWD={}", cwd.display()).expect("write child stdout");
  out.flush().expect("flush child stdout");
  let mut err = io::stderr();
  writeln!(err, "HIO_ERR_CHILD").expect("write child stderr");
  err.flush().expect("flush child stderr");
  process::exit(CHILD_EXIT_CODE as i32);
}

/// Reports which of the two candidate handles survived into this process.
fn child_handle() {
  // Draining stdin is a barrier: the parent keeps the write end open until it
  // has opened its own wait handle, so the child stays alive meanwhile.
  let mut input = String::new();
  io::stdin()
    .read_to_string(&mut input)
    .expect("drain child stdin");
  let allow = env::var("HIO_ALLOW_HANDLE")
    .expect("allow handle value")
    .parse::<usize>()
    .expect("parse allow handle");
  let deny = env::var("HIO_DENY_HANDLE")
    .expect("deny handle value")
    .parse::<usize>()
    .expect("parse deny handle");
  let allow_token = env::var(ALLOW_TOKEN_ENV).expect("allow token");
  let deny_token = env::var(DENY_TOKEN_ENV).expect("deny token");
  // A bare handle-number probe cannot tell an inherited handle from a child
  // handle that reused the same index, so each candidate must return the unique
  // token that only the parent's file of that role holds.
  let allow_ok = probe_file(allow, allow_token.as_bytes());
  let deny_ok = probe_file(deny, deny_token.as_bytes());
  let mut out = io::stdout();
  writeln!(
    out,
    "HIO_ALLOW={} HIO_DENY={}",
    u8::from(allow_ok),
    u8::from(deny_ok)
  )
  .expect("write child stdout");
  out.flush().expect("flush child stdout");
}

/// Reports whether `value` is the parent's file that holds `token`.
///
/// Only disk files are read: a pipe or console handle that reused the numeric
/// value must not be touched, because a read there could block.
fn probe_file(value: usize, token: &[u8]) -> bool {
  let handle: HANDLE = ptr::without_provenance_mut(value);
  // SAFETY: querying the handle type has no precondition and closes nothing.
  if unsafe { GetFileType(handle) } != FILE_TYPE_DISK {
    return false;
  }
  read_token(handle, token)
}

/// Reports whether `handle` returns `token` from its current file position.
fn read_token(handle: HANDLE, token: &[u8]) -> bool {
  let mut buf = vec![0u8; token.len()];
  let Ok(len) = u32::try_from(buf.len()) else {
    return false;
  };
  let mut read = 0u32;
  // SAFETY: `buf` owns `len` writable bytes, `read` is a writable byte count,
  // and a synchronous read takes no overlapped record.
  let ok = unsafe {
    ReadFile(
      handle,
      buf.as_mut_ptr(),
      len,
      &raw mut read,
      ptr::null_mut(),
    )
  };
  ok != 0 && read as usize == token.len() && buf.as_slice() == token
}

/// Opens a synchronization handle for a child that is still running.
///
/// The spawn contract returns only the process id, so the test must hold its own
/// handle before the child exits; Windows deletes the process object once the
/// last handle closes.
fn open_wait(pid: u32) -> OwnedHandle {
  // SAFETY: opens the child with query-limited-information and synchronization
  // rights; the result is a fresh handle owned by this function or null on
  // failure. `GetExitCodeProcess` needs the query right, waiting needs the
  // synchronization right.
  let raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, 0, pid) };
  assert!(
    !raw.is_null(),
    "OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE) for pid {pid}"
  );
  // SAFETY: `raw` is a fresh handle adopted exactly once.
  unsafe { OwnedHandle::from_raw_handle(raw) }
}

/// Waits for an exited child and returns its exit code.
fn wait_exit(process_handle: &OwnedHandle) -> u32 {
  // SAFETY: waiting on an owned process handle with an infinite timeout.
  let waited = unsafe { WaitForSingleObject(process_handle.as_raw_handle(), INFINITE) };
  assert_eq!(waited, WAIT_OBJECT_0, "child must exit");
  let mut code = 0u32;
  // SAFETY: the process has exited and `code` is writable storage for its code.
  let got = unsafe { GetExitCodeProcess(process_handle.as_raw_handle(), &raw mut code) };
  assert_ne!(got, 0, "GetExitCodeProcess");
  code
}

/// Gives the test process a console, which a control event needs.
fn ensure_console() {
  // SAFETY: a process owns at most one console; the call only fails when one
  // is already attached.
  unsafe { AllocConsole() };
}

/// Reads child output until `want` appears, failing when the pipe closes first.
fn wait_line(line_iter: &mut io::Lines<BufReader<File>>, want: &str) {
  for line in line_iter.by_ref() {
    let line = line.expect("read a child output line");
    if line == want {
      return;
    }
  }
  panic!("the child exited before printing {want}");
}

/// Creates an inheritable temp file pre-filled with `token` and rewinds it.
fn inheritable_file(dir: &Path, tag: &str, token: &[u8]) -> OwnedHandle {
  assert!(!token.is_empty(), "a probe file needs a token");
  let path = dir.join(format!("hio_proc_handle_{tag}_{}.bin", process::id()));
  let wide: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
  let sa = SECURITY_ATTRIBUTES {
    nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
    lpSecurityDescriptor: ptr::null_mut(),
    bInheritHandle: 1,
  };
  // SAFETY: `wide` is a NUL-terminated UTF-16 path, `sa` requests an
  // inheritable handle, and a success is a fresh handle owned here.
  let raw = unsafe {
    CreateFileW(
      wide.as_ptr(),
      GENERIC_READ | GENERIC_WRITE,
      FILE_SHARE_READ | FILE_SHARE_WRITE,
      &raw const sa,
      CREATE_ALWAYS,
      FILE_ATTRIBUTE_NORMAL,
      ptr::null_mut(),
    )
  };
  assert_ne!(raw, INVALID_HANDLE_VALUE, "create the handle file");
  // SAFETY: `raw` is a fresh handle adopted exactly once.
  let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
  let len = u32::try_from(token.len()).expect("the token must fit one write");
  let mut written = 0u32;
  // SAFETY: `token` is readable for `len` bytes, `written` is writable, and
  // the file handle is open for writing.
  let ok = unsafe {
    WriteFile(
      handle.as_raw_handle(),
      token.as_ptr(),
      len,
      &raw mut written,
      ptr::null_mut(),
    )
  };
  assert_ne!(ok, 0, "write the probe token");
  assert_eq!(written, len, "the whole token is written");
  // SAFETY: the same live handle is rewound to its start.
  let ok = unsafe { SetFilePointerEx(handle.as_raw_handle(), 0, ptr::null_mut(), FILE_BEGIN) };
  assert_ne!(ok, 0, "rewind the probe file");
  handle
}

/// Temporary directory removed when the test ends.
struct TempDir {
  /// Directory owned by this value.
  dir: PathBuf,
}

impl TempDir {
  /// Creates a uniquely named directory under the process temp directory.
  fn new(tag: &str) -> Self {
    let dir = env::temp_dir().join(format!("hio_win_proc_{}_{tag}", process::id()));
    fs::create_dir_all(&dir).expect("create temp dir");
    Self { dir }
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

#[test]
fn proc_spawn_roundtrip() {
  let tmp = TempDir::new("roundtrip");
  let cwd_name = tmp
    .dir
    .file_name()
    .expect("temp dir name")
    .to_string_lossy()
    .into_owned();
  let driver = new_driver();
  let exe = env::current_exe().expect("current exe");

  let arg_li = child_arg_li();
  let env_li = [
    (vs(CHILD_MODE_ENV), vs(CHILD_MODE_ROUNDTRIP)),
    (vs("HIO_PROC_ENV"), vs("win_proc_ok")),
  ];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_env_li(&env_li)
    .with_cwd(Some(vp(&tmp.dir)))
    .with_stdin(StdioMode::Pipe)
    .with_stdout(StdioMode::Pipe)
    .with_stderr(StdioMode::Pipe);

  let spawned = driver.proc_spawn(vp(&exe), &opt, &[]).expect("proc_spawn");
  // The child blocks reading stdin, so it is still alive when the wait handle is
  // opened; holding it keeps the exit code readable after the child terminates.
  let waiter = open_wait(spawned.pid);

  // SAFETY: `stdin` is the live parent write end of the spawned pipe.
  let mut stdin = unsafe { File::from_raw_handle(spawned.stdin.expect("stdin pipe")) };
  stdin.write_all(b"ping").expect("write child stdin");
  drop(stdin);

  // SAFETY: `stdout` is the live parent read end of the spawned pipe.
  let mut stdout_file = unsafe { File::from_raw_handle(spawned.stdout.expect("stdout pipe")) };
  let mut out = String::new();
  stdout_file.read_to_string(&mut out).expect("read stdout");

  // SAFETY: `stderr` is the live parent read end of the spawned pipe.
  let mut stderr_file = unsafe { File::from_raw_handle(spawned.stderr.expect("stderr pipe")) };
  let mut err = String::new();
  stderr_file.read_to_string(&mut err).expect("read stderr");

  assert!(out.contains("HIO_STDIN=ping"), "stdout: {out}");
  assert!(out.contains("HIO_ENV=win_proc_ok"), "stdout: {out}");
  assert!(out.contains("HIO_CWD="), "stdout: {out}");
  assert!(
    out.contains(&cwd_name),
    "the child must run inside the requested directory: {out}"
  );
  assert!(err.contains("HIO_ERR_CHILD"), "stderr: {err}");
  assert_eq!(wait_exit(&waiter), CHILD_EXIT_CODE);
}

#[test]
fn handle_allow_list() {
  let tmp = TempDir::new("handles");
  let driver = new_driver();
  let exe = env::current_exe().expect("current exe");
  let pid = process::id();
  let allow_token = format!("hio-proc-allow-{pid}");
  let deny_token = format!("hio-proc-deny-{pid}");
  let allow = inheritable_file(&tmp.dir, "allow", allow_token.as_bytes());
  let deny = inheritable_file(&tmp.dir, "deny", deny_token.as_bytes());
  let allow_raw = allow.as_raw_handle();
  let deny_raw = deny.as_raw_handle();
  let allow_val = allow_raw.addr().to_string();
  let deny_val = deny_raw.addr().to_string();

  let arg_li = child_arg_li();
  let env_li = [
    (vs(CHILD_MODE_ENV), vs(CHILD_MODE_HANDLE)),
    (vs("HIO_ALLOW_HANDLE"), vs(&allow_val)),
    (vs("HIO_DENY_HANDLE"), vs(&deny_val)),
    (vs(ALLOW_TOKEN_ENV), vs(&allow_token)),
    (vs(DENY_TOKEN_ENV), vs(&deny_token)),
  ];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_env_li(&env_li)
    .with_stdin(StdioMode::Pipe)
    .with_stdout(StdioMode::Pipe)
    .with_stderr(StdioMode::Null);

  // Only the allow-listed file may cross into the child; the denied file stays
  // inheritable but outside the list and must not reach the new image. Both
  // remain open here, so the child can identify each object by the unique
  // content token its file holds instead of trusting a handle number the child
  // may have reused.
  let spawned = driver
    .proc_spawn(vp(&exe), &opt, &[allow_raw])
    .expect("proc_spawn");
  // The child drains stdin before probing handles, which keeps it alive here.
  let waiter = open_wait(spawned.pid);
  // SAFETY: `stdin` is the live parent write end of the spawned pipe.
  let stdin = unsafe { OwnedHandle::from_raw_handle(spawned.stdin.expect("stdin pipe")) };
  drop(stdin);

  // SAFETY: `stdout` is the live parent read end of the spawned pipe.
  let mut stdout_file = unsafe { File::from_raw_handle(spawned.stdout.expect("stdout pipe")) };
  let mut out = String::new();
  stdout_file.read_to_string(&mut out).expect("read stdout");

  assert!(out.contains("HIO_ALLOW=1"), "stdout: {out}");
  assert!(out.contains("HIO_DENY=0"), "stdout: {out}");
  assert_eq!(wait_exit(&waiter), 0, "stdout: {out}");

  drop(allow);
  drop(deny);
}

#[test]
fn proc_kill_signal() {
  let driver = new_driver();
  let exe = env::current_exe().expect("current exe");
  let arg_li = child_arg_li();
  let env_li = [(vs(CHILD_MODE_ENV), vs(CHILD_MODE_SLEEP))];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_env_li(&env_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);

  let suspended = driver
    .proc_spawn(vp(&exe), &opt, &[])
    .expect("spawn sleeper");
  let suspended_waiter = open_wait(suspended.pid);
  driver
    .proc_kill(suspended.pid, ProcSignal::Suspend)
    .expect("suspend");
  thread::sleep(Duration::from_millis(50));
  driver
    .proc_kill(suspended.pid, ProcSignal::Resume)
    .expect("resume");
  driver
    .proc_kill(suspended.pid, ProcSignal::Kill)
    .expect("kill");
  assert_ne!(
    wait_exit(&suspended_waiter),
    0,
    "a killed child has no zero exit"
  );

  let terminated = driver
    .proc_spawn(vp(&exe), &opt, &[])
    .expect("spawn sleeper");
  let terminated_waiter = open_wait(terminated.pid);
  driver
    .proc_kill(terminated.pid, ProcSignal::Terminate)
    .expect("terminate");
  assert_ne!(
    wait_exit(&terminated_waiter),
    0,
    "a terminated child has no zero exit"
  );

  let err = driver
    .proc_kill(0, ProcSignal::Kill)
    .expect_err("pid zero must be rejected");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

#[test]
fn proc_interrupt_targets_only_child_group() {
  ensure_console();
  let driver = new_driver();
  let exe = env::current_exe().expect("current exe");
  let arg_li = child_arg_li();
  let env_li = [(vs(CHILD_MODE_ENV), vs(CHILD_MODE_BREAK))];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_env_li(&env_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Pipe)
    .with_stderr(StdioMode::Null);

  let spawned = driver
    .proc_spawn(vp(&exe), &opt, &[])
    .expect("spawn the break child");
  let waiter = open_wait(spawned.pid);
  // SAFETY: `stdout` is the live parent read end of the spawned pipe.
  let stdout = unsafe { File::from_raw_handle(spawned.stdout.expect("stdout pipe")) };
  let mut line_iter = BufReader::new(stdout).lines();
  wait_line(&mut line_iter, CHILD_BREAK_READY);

  // The watch must exist before the event so a delivery to the parent would be
  // latched instead of racing the open.
  #[cfg(feature = "signal")]
  let watch = driver
    .signal_open(SignalSet::SHUTDOWN)
    .expect("open the parent signal watch");

  driver
    .proc_kill(spawned.pid, ProcSignal::Interrupt)
    .expect("interrupt the child");
  wait_line(&mut line_iter, CHILD_BREAK_SEEN);
  assert_eq!(
    wait_exit(&waiter),
    CHILD_BREAK_CODE,
    "the child must exit through its own break handler"
  );

  #[cfg(feature = "signal")]
  {
    // The break names the child's process group alone, so no delivery may
    // reach the parent's watch.
    thread::sleep(Duration::from_millis(50));
    let mut next = pin!(driver.signal_next(&watch));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
      matches!(next.as_mut().poll(&mut cx), Poll::Pending),
      "the child's break must not reach the parent watch"
    );
  }
}

#[test]
fn reject_bad_input() {
  let driver = new_driver();
  let exe = env::current_exe().expect("current exe");
  let opt = SpawnOpt::new()
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);

  let missing = env::temp_dir().join(format!("hio_missing_{}.exe", process::id()));
  let err = driver
    .proc_spawn(vp(&missing), &opt, &[])
    .expect_err("a missing program must fail");
  assert_eq!(err.kind(), ErrorKind::NotFound);

  for raw in [ptr::null_mut(), INVALID_HANDLE_VALUE] {
    let err = driver
      .proc_spawn(vp(&exe), &opt, &[raw])
      .expect_err("an invalid inherited handle must fail");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
  }

  let bad_env = [(vs("BAD=KEY"), vs("value"))];
  let bad_opt = SpawnOpt::new()
    .with_env_li(&bad_env)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let err = driver
    .proc_spawn(vp(&exe), &bad_opt, &[])
    .expect_err("an environment key with '=' must fail");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  let err = driver
    .proc_spawn(vs("hio\0bad"), &opt, &[])
    .expect_err("a NUL in the program path must fail");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
}
