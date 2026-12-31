#![cfg(all(target_os = "windows", feature = "watch"))]

//! Integration tests for [`WatchDriver`] on Windows.
//!
//! Directory changes run through overlapping `ReadDirectoryChangesW` requests on
//! the loop's private completion port, child exits and descriptor readiness
//! through wait completion packets. No test spawns a watcher thread: every
//! future is driven by the same loop that would run in production.

#![expect(
  clippy::disallowed_methods,
  reason = "the test spawns real child processes to exercise child-exit watches"
)]
use std::{
  env, fs,
  future::Future,
  io::Write,
  os::windows::{
    ffi::OsStrExt,
    io::{AsRawHandle, FromRawHandle, OwnedHandle},
  },
  path::{Path, PathBuf},
  pin::{Pin, pin},
  process::{self, Child, Command},
  ptr,
  rc::Rc,
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use fs::OpenOptions;
use hio_trait::{
  DirEvent, DirEventKind, DriverCfg, ErrorKind, IoDriver, PathView, ProcExitStatus, RawPollKind,
  WatchDriver, WatchFilter,
};
use hio_win::{WinDirWatch, WinDriver};
use windows_sys::Win32::{
  Foundation::{GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE, WAIT_OBJECT_0},
  Storage::FileSystem::{
    CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_FLAG_OVERLAPPED, OPEN_EXISTING, PIPE_ACCESS_INBOUND,
    ReadFile, SetFileAttributesW, WriteFile,
  },
  System::{
    Pipes::{
      CreateNamedPipeW, CreatePipe, PIPE_READMODE_BYTE, PIPE_TYPE_BYTE, PIPE_WAIT, PeekNamedPipe,
    },
    Threading::{CreateEventW, INFINITE, SetEvent, WaitForSingleObject},
  },
};

/// Wall-clock bound of one asynchronous test step.
const TEST_TIMEOUT: Duration = Duration::from_secs(15);

/// One slice of a polling turn while waiting for a kernel report.
const POLL_SLICE: Duration = Duration::from_millis(20);

/// Files one overflow round creates.
const OVERFLOW_BATCH: usize = 500;

/// Overflow rounds attempted before the test gives up.
const OVERFLOW_ROUND_MAX: usize = 4;

/// Time the child process stays alive so the parent arms a real wait.
const CHILD_SLEEP: Duration = Duration::from_millis(300);

/// Environment variable carrying the child's exit code.
const CHILD_EXIT_ENV: &str = "HIO_WATCH_CHILD_EXIT";

/// Creates one driver whose completion port only this test harvests.
fn new_driver() -> Rc<WinDriver> {
  WinDriver::new(&DriverCfg::new())
    .expect("create the Windows driver")
    .0
}

/// Drives `future` on this core until it is ready.
fn block_on<F: Future>(driver: &WinDriver, future: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut future = pin!(future);
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
      return out;
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(!remain.is_zero(), "an operation exceeded the test deadline");
    driver.submit_wait(Some(remain)).expect("drive the loop");
  }
}

/// Polls the already-pinned `future` until it is ready or the deadline passes.
fn drive_pinned<F: Future>(
  driver: &WinDriver,
  mut future: Pin<&mut F>,
  cx: &mut Context<'_>,
  deadline: Instant,
) -> F::Output {
  loop {
    if let Poll::Ready(out) = future.as_mut().poll(cx) {
      return out;
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(!remain.is_zero(), "a watch read exceeded the deadline");
    driver.submit_wait(Some(remain)).expect("drive the loop");
  }
}

/// Drives the loop until every watch association and slot is released.
fn pump_until_idle(driver: &WinDriver) {
  let deadline = Instant::now() + TEST_TIMEOUT;
  while driver.wait_packet_cnt() != 0 || driver.orphan_cnt() != 0 || driver.live_slot_cnt() != 0 {
    assert!(Instant::now() < deadline, "a cancelled watch never drained");
    driver
      .submit_wait(Some(POLL_SLICE))
      .expect("drive the loop");
  }
}

/// Unique temporary directory removed with its contents.
struct TempDir {
  /// Directory path.
  path: PathBuf,
}

impl TempDir {
  /// Creates an empty directory for one test.
  fn new(tag: &str) -> Self {
    let mut path = env::temp_dir();
    path.push(format!("hio_watch_{}_{tag}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create the watched directory");
    Self { path }
  }

  /// Directory path.
  fn path(&self) -> &Path {
    &self.path
  }

  /// Contract view of the directory path.
  fn view(&self) -> PathView<'_> {
    PathView::try_from(self.path.as_path()).expect("the test path is valid UTF-8")
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.path);
  }
}

/// Clears the read-only attribute of `path`.
fn clear_readonly(path: &Path) {
  let mut wide: Vec<u16> = path.as_os_str().encode_wide().collect();
  wide.push(0);
  // SAFETY: `wide` is a NUL-terminated UTF-16 path and resetting the attribute
  // touches no data.
  let ok = unsafe { SetFileAttributesW(wide.as_ptr(), FILE_ATTRIBUTE_NORMAL) };
  assert_ne!(ok, 0, "reset the read-only attribute");
}

/// Whether `event_li` reports `kind` for `name`.
fn has_event(event_li: &[DirEvent], kind: DirEventKind, name: &str) -> bool {
  event_li
    .iter()
    .any(|event| event.kind == kind && event.name.as_bytes() == name.as_bytes())
}

/// Wall-clock bound of one drain read that found nothing yet.
const DRAIN_BOUND: Duration = Duration::from_millis(250);

/// Polls the already-pinned `future` until it is ready or `bound` elapses.
fn drive_bounded<F: Future>(
  driver: &WinDriver,
  mut future: Pin<&mut F>,
  cx: &mut Context<'_>,
  bound: Duration,
) -> Option<F::Output> {
  let deadline = Instant::now() + bound;
  loop {
    if let Poll::Ready(out) = future.as_mut().poll(cx) {
      return Some(out);
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    if remain.is_zero() {
      return None;
    }
    driver.submit_wait(Some(remain)).expect("drive the loop");
  }
}

/// Runs one armed directory read around `action` until `want` accepts the batch.
///
/// The kernel buffers changes that happen while no read is pending, so a round
/// first drains whatever the previous action left behind, then issues a fresh
/// read and only then runs `action`. Later reads keep the batch growing until
/// `want` is satisfied or no further change arrives.
fn watch_round(
  driver: &WinDriver,
  watch: &WinDirWatch,
  action: impl FnOnce(),
  want: impl Fn(&[DirEvent]) -> bool,
) -> Vec<DirEvent> {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let deadline = Instant::now() + TEST_TIMEOUT;
  let mut collected = Vec::new();
  let mut action = Some(action);
  loop {
    assert!(
      Instant::now() < deadline,
      "a watch round exceeded the deadline"
    );
    let mut out = Vec::new();
    let completed = {
      let mut future = pin!(driver.dir_watch_next(watch, &mut out));
      match future.as_mut().poll(&mut cx) {
        Poll::Ready(res) => {
          res.expect("the watch read completes");
          true
        }
        Poll::Pending => match action.take() {
          Some(act) => {
            act();
            drive_pinned(driver, future.as_mut(), &mut cx, deadline)
              .expect("the watch read of the action completes");
            true
          }
          None => drive_bounded(driver, future.as_mut(), &mut cx, DRAIN_BOUND)
            .map(|res| res.expect("the drain read completes"))
            .is_some(),
        },
      }
    };
    // The future is gone, so `out` is free to move into the round result.
    collected.append(&mut out);
    if want(&collected) || !completed {
      return collected;
    }
  }
}

/// Drains every change the kernel still buffers, waiting briefly per read.
fn drain_buffered(driver: &WinDriver, watch: &WinDirWatch) -> usize {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let deadline = Instant::now() + TEST_TIMEOUT;
  let mut total = 0usize;
  loop {
    assert!(
      Instant::now() < deadline,
      "draining the directory watch exceeded the deadline"
    );
    let mut out = Vec::new();
    let got = {
      let mut future = pin!(driver.dir_watch_next(watch, &mut out));
      match future.as_mut().poll(&mut cx) {
        Poll::Ready(res) => {
          res.expect("the drain read completes");
          true
        }
        Poll::Pending => drive_bounded(driver, future.as_mut(), &mut cx, DRAIN_BOUND)
          .map(|res| res.expect("the drain read completes"))
          .is_some(),
      }
    };
    total += out.len();
    if !got {
      return total;
    }
  }
}

#[test]
fn dir_watch_create_write_rename_remove_and_attrib() {
  let driver = new_driver();
  let dir = TempDir::new("basic");
  let watch = driver
    .dir_watch_open(dir.view(), WatchFilter::ALL)
    .expect("open the directory watch");
  let a = dir.path().join("a.txt");
  let b = dir.path().join("b.txt");

  let event_li = watch_round(
    &driver,
    &watch,
    || {
      fs::write(&a, b"hello").expect("create and write the watched file");
    },
    |batch| has_event(batch, DirEventKind::Create, "a.txt"),
  );
  assert!(
    has_event(&event_li, DirEventKind::Create, "a.txt"),
    "an added entry reports as Create: {event_li:?}"
  );

  let event_li = watch_round(
    &driver,
    &watch,
    || {
      let mut file = OpenOptions::new()
        .append(true)
        .open(&a)
        .expect("reopen the watched file");
      file.write_all(b"!").expect("append to the watched file");
    },
    |batch| has_event(batch, DirEventKind::Write, "a.txt"),
  );
  assert!(
    has_event(&event_li, DirEventKind::Write, "a.txt"),
    "a content change reports as Write: {event_li:?}"
  );

  let event_li = watch_round(
    &driver,
    &watch,
    || {
      fs::rename(&a, &b).expect("rename the watched file");
    },
    |batch| {
      has_event(batch, DirEventKind::RenameFrom, "a.txt")
        && has_event(batch, DirEventKind::RenameTo, "b.txt")
    },
  );
  assert!(
    has_event(&event_li, DirEventKind::RenameFrom, "a.txt"),
    "the rename source is reported: {event_li:?}"
  );
  assert!(
    has_event(&event_li, DirEventKind::RenameTo, "b.txt"),
    "the rename destination is reported: {event_li:?}"
  );

  let event_li = watch_round(
    &driver,
    &watch,
    || {
      fs::remove_file(&b).expect("remove the watched file");
    },
    |batch| has_event(batch, DirEventKind::Remove, "b.txt"),
  );
  assert!(
    has_event(&event_li, DirEventKind::Remove, "b.txt"),
    "a removed entry reports as Remove: {event_li:?}"
  );

  driver
    .dir_watch_close(watch)
    .expect("close the directory watch");
  pump_until_idle(&driver);
}

#[test]
fn dir_watch_attrib_only_filter() {
  let driver = new_driver();
  let dir = TempDir::new("attrib");
  let file = dir.path().join("ro.txt");
  fs::write(&file, b"x").expect("create the attribute target");
  let watch = driver
    .dir_watch_open(dir.view(), WatchFilter::ATTRIB)
    .expect("open the attribute watch");

  let event_li = watch_round(
    &driver,
    &watch,
    || {
      let mut perm = fs::metadata(&file)
        .expect("read the metadata")
        .permissions();
      perm.set_readonly(true);
      fs::set_permissions(&file, perm).expect("set the read-only attribute");
    },
    |batch| batch.iter().any(|event| event.kind == DirEventKind::Attrib),
  );
  assert!(
    event_li
      .iter()
      .any(|event| event.kind == DirEventKind::Attrib),
    "an attribute-only filter reports Attrib: {event_li:?}"
  );

  clear_readonly(&file);
  driver
    .dir_watch_close(watch)
    .expect("close the attribute watch");
  pump_until_idle(&driver);
}

#[test]
fn dir_watch_overflow_and_recover() {
  let driver = new_driver();
  let dir = TempDir::new("overflow");
  let watch = driver
    .dir_watch_open(dir.view(), WatchFilter::ALL)
    .expect("open the overflow watch");

  let mut created = 0usize;
  let mut overflowed = false;
  for _ in 0..OVERFLOW_ROUND_MAX {
    let base = created;
    let event_li = watch_round(
      &driver,
      &watch,
      || {
        for idx in 0..OVERFLOW_BATCH {
          let name = format!("hio_overflow_{}.tmp", base + idx);
          fs::write(dir.path().join(name), b"x").expect("create the overflow file");
        }
      },
      |batch| {
        batch
          .iter()
          .any(|event| event.kind == DirEventKind::Overflow)
      },
    );
    created += OVERFLOW_BATCH;
    if event_li
      .iter()
      .any(|event| event.kind == DirEventKind::Overflow)
    {
      overflowed = true;
      break;
    }
  }
  assert!(
    overflowed,
    "a burst larger than one read buffer must report Overflow"
  );

  // Consume the changes the overflow batch left buffered, then prove a fresh
  // read reports a new entry again.
  drain_buffered(&driver, &watch);
  let event_li = watch_round(
    &driver,
    &watch,
    || {
      fs::write(dir.path().join("after_overflow.txt"), b"z").expect("create the recovery file");
    },
    |batch| has_event(batch, DirEventKind::Create, "after_overflow.txt"),
  );
  assert!(
    has_event(&event_li, DirEventKind::Create, "after_overflow.txt"),
    "the watch recovers after an overflow: {event_li:?}"
  );

  driver
    .dir_watch_close(watch)
    .expect("close the overflow watch");
  pump_until_idle(&driver);
}

/// Polls three futures on the same loop until they are all ready.
#[expect(
  clippy::type_complexity,
  reason = "the helper joins exactly three heterogeneous futures"
)]
fn join3<A, B, C>(driver: &WinDriver, fa: A, fb: B, fc: C) -> (A::Output, B::Output, C::Output)
where
  A: Future,
  B: Future,
  C: Future,
{
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut fa = pin!(fa);
  let mut fb = pin!(fb);
  let mut fc = pin!(fc);
  let (mut ra, mut rb, mut rc) = (None, None, None);
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if ra.is_none()
      && let Poll::Ready(out) = fa.as_mut().poll(&mut cx)
    {
      ra = Some(out);
    }
    if rb.is_none()
      && let Poll::Ready(out) = fb.as_mut().poll(&mut cx)
    {
      rb = Some(out);
    }
    if rc.is_none()
      && let Poll::Ready(out) = fc.as_mut().poll(&mut cx)
    {
      rc = Some(out);
    }
    if ra.is_some() && rb.is_some() && rc.is_some() {
      let a = ra.take().expect("child a finished");
      let b = rb.take().expect("child b finished");
      let c = rc.take().expect("child c finished");
      return (a, b, c);
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(
      !remain.is_zero(),
      "the concurrent waits exceeded the deadline"
    );
    driver.submit_wait(Some(remain)).expect("drive the loop");
  }
}

/// Re-executes this binary to run the ignored child entry point.
fn spawn_child(code: i32) -> Child {
  Command::new(env::current_exe().expect("resolve the test executable"))
    .args(["--ignored", "--exact", "child_entry", "--nocapture"])
    .env(CHILD_EXIT_ENV, code.to_string())
    .spawn()
    .expect("spawn the child process")
}

/// Child entry point; only runs when the parent re-executes the binary.
#[test]
#[ignore = "spawned as a child process by the parent tests"]
fn child_entry() {
  let code = env::var(CHILD_EXIT_ENV)
    .ok()
    .and_then(|raw| raw.parse::<i32>().ok())
    .unwrap_or(0);
  // Stay alive briefly so the parent can arm a real wait before the exit.
  thread::sleep(CHILD_SLEEP);
  process::exit(code);
}

#[test]
fn proc_wait_exit_concurrent_and_already_exited() {
  let driver = new_driver();
  let child_a = spawn_child(11);
  let child_b = spawn_child(22);
  let child_c = spawn_child(33);
  let (a, b, c) = join3(
    &driver,
    driver.proc_wait_exit(child_a.id()),
    driver.proc_wait_exit(child_b.id()),
    driver.proc_wait_exit(child_c.id()),
  );
  assert_eq!(a.expect("wait for child a"), ProcExitStatus::Exited(11));
  assert_eq!(b.expect("wait for child b"), ProcExitStatus::Exited(22));
  assert_eq!(c.expect("wait for child c"), ProcExitStatus::Exited(33));
  drop(child_a);
  drop(child_b);
  drop(child_c);
  pump_until_idle(&driver);

  // A process that already exited, while its `Child` handle keeps the process
  // object alive, is reaped without parking.
  let exited = spawn_child(9);
  // SAFETY: `exited` owns a live process handle and the infinite wait only
  // reads its signaled state.
  let status = unsafe { WaitForSingleObject(exited.as_raw_handle(), INFINITE) };
  assert_eq!(status, WAIT_OBJECT_0, "the child must have exited");
  let out =
    block_on(&driver, driver.proc_wait_exit(exited.id())).expect("reap the already-exited child");
  assert_eq!(out, ProcExitStatus::Exited(9));
  drop(exited);
  pump_until_idle(&driver);
}

/// Creates one private auto-reset event.

#[path = "watch/pipe.rs"]
mod pipe;
