#![cfg(all(target_os = "linux", feature = "watch"))]
#![cfg(not(miri))]

//! Integration tests for [`WatchDriver`] on both Linux event loops.
//!
//! The cases cover directory events (`inotify`), child-process termination
//! (`pidfd` with a `waitpid` fallback) and raw-descriptor readiness (`POLL_ADD`
//! or `EPOLLONESHOT`), including a cancelled wait that must not consume the
//! peer's data. Each case runs against `io_uring` and `epoll` and skips a loop
//! the host cannot create.

#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
#![expect(
  clippy::disallowed_methods,
  reason = "the test spawns real child processes to exercise process-watch and pidfd paths"
)]
pub mod support;

use std::{
  env,
  ffi::OsStr,
  fs,
  future::Future,
  os::{
    fd::{AsRawFd, FromRawFd, OwnedFd},
    unix::{ffi::OsStrExt, fs::PermissionsExt},
  },
  path::{Path, PathBuf},
  pin::pin,
  process::{self, Command, Stdio},
  sync::atomic::{AtomicU32, Ordering},
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_linux::{LinuxBackend, LinuxDriver};
use hio_linux_sys::watch::LinuxDirWatch;
use hio_trait::{
  DirEvent, DirEventKind, ErrorKind, IoDriver, ProcExitStatus, RawPollKind, WatchDriver,
  WatchFilter,
};
use libc::{EFD_CLOEXEC, EFD_NONBLOCK, SIGKILL, c_int, c_void, eventfd, kill, pipe, read, write};
use support::{OP_TIMEOUT, WAIT_SLICE, block_on, try_driver, view};

/// Serializes temporary directories named after one process.
#[expect(
  clippy::disallowed_types,
  reason = "parallel test threads share one directory sequence"
)]
static DIR_SEQ: AtomicU32 = AtomicU32::new(0);

/// Keeps draining the watch until `pred` accepts the accumulated events.
fn wait_until(
  driver: &LinuxDriver,
  watch: &LinuxDirWatch,
  ev_li: &mut Vec<DirEvent>,
  pred: impl Fn(&[DirEvent]) -> bool,
) {
  let deadline = Instant::now() + OP_TIMEOUT;
  while !pred(ev_li) {
    assert!(
      Instant::now() < deadline,
      "timed out waiting for directory events: {ev_li:?}"
    );
    block_on(driver, driver.dir_watch_next(watch, ev_li)).expect("dir watch next failed");
  }
}

/// Temporary directory removed when the case that created it ends.
struct TempDir {
  /// Root of the tree this guard owns.
  path: PathBuf,
}

impl TempDir {
  /// Creates one empty tree under the system temporary directory.
  fn new(tag: &str) -> Self {
    let id = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("hio_watch_{tag}_{}_{id}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("temporary directory creation failed");
    Self { path }
  }

  /// Root of the tree.
  fn path(&self) -> &Path {
    &self.path
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.path);
  }
}

/// Runs `case` against both event loops, skipping an unavailable one.
fn run_both(mut case: impl FnMut(&LinuxDriver, &Path)) {
  for backend in [LinuxBackend::IoUring, LinuxBackend::Epoll] {
    let Some(driver) = try_driver(backend) else {
      continue;
    };
    let dir = TempDir::new(&format!("{backend:?}"));
    case(&driver, dir.path());
  }
}

#[test]
fn dir_watch_create_write_attrib_rename_remove_and_non_utf8() {
  run_both(dir_watch_all_kind);
}

/// Exercises every directory event class, including a non-UTF-8 file name.
fn dir_watch_all_kind(driver: &LinuxDriver, dir: &Path) {
  let watch = driver
    .dir_watch_open(view(dir), WatchFilter::ALL)
    .expect("open dir watch failed");
  let mut ev_li = Vec::new();

  let path = dir.join("a.txt");
  fs::write(&path, b"hello").expect("write failed");
  wait_until(driver, &watch, &mut ev_li, |ev| {
    has_named(ev, DirEventKind::Create, b"a.txt") && has_named(ev, DirEventKind::Write, b"a.txt")
  });

  let mut perm = fs::metadata(&path).expect("metadata failed").permissions();
  perm.set_mode(0o640);
  fs::set_permissions(&path, perm).expect("chmod failed");
  wait_until(driver, &watch, &mut ev_li, |ev| {
    has_named(ev, DirEventKind::Attrib, b"a.txt")
  });

  let renamed = dir.join("b.txt");
  fs::rename(&path, &renamed).expect("rename failed");
  wait_until(driver, &watch, &mut ev_li, |ev| {
    has_named(ev, DirEventKind::RenameFrom, b"a.txt")
      && has_named(ev, DirEventKind::RenameTo, b"b.txt")
  });

  fs::remove_file(&renamed).expect("remove failed");
  wait_until(driver, &watch, &mut ev_li, |ev| {
    has_named(ev, DirEventKind::Remove, b"b.txt")
  });

  let raw_name = b"raw_\xff\xfe.dat";
  fs::write(dir.join(OsStr::from_bytes(raw_name)), b"x").expect("raw write failed");
  wait_until(driver, &watch, &mut ev_li, |ev| {
    ev.iter().any(|event| event.name.as_bytes() == raw_name)
  });
  assert!(
    has_named(&ev_li, DirEventKind::Create, raw_name),
    "non-UTF-8 create missing: {ev_li:?}"
  );

  driver.dir_watch_close(watch).expect("close failed");
}

/// Whether `ev_li` holds `kind` for the exact byte name `name`.
fn has_named(ev_li: &[DirEvent], kind: DirEventKind, name: &[u8]) -> bool {
  ev_li
    .iter()
    .any(|event| event.kind == kind && event.name.as_bytes() == name)
}

#[test]
fn dir_watch_overflow() {
  run_both(dir_watch_overflow_one);
}

/// Floods the kernel queue until it overflows, then checks full recovery.
fn dir_watch_overflow_one(driver: &LinuxDriver, dir: &Path) {
  let max = fs::read_to_string("/proc/sys/fs/inotify/max_queued_events")
    .ok()
    .and_then(|txt| txt.trim().parse::<usize>().ok())
    .unwrap_or(0);
  if max == 0 || max > 32768 {
    eprintln!("skipping inotify overflow: max_queued_events={max}");
    return;
  }
  let watch = driver
    .dir_watch_open(view(dir), WatchFilter::ALL)
    .expect("open dir watch failed");
  let mut ev_li = Vec::new();
  for idx in 0..max + 512 {
    let path = dir.join(format!("flood{idx}"));
    fs::write(&path, b"x").expect("flood write failed");
    fs::remove_file(&path).expect("flood remove failed");
  }
  wait_until(driver, &watch, &mut ev_li, |ev| {
    ev.iter().any(|event| event.kind == DirEventKind::Overflow)
  });

  let recovery = b"after_overflow";
  fs::write(dir.join(OsStr::from_bytes(recovery)), b"x").expect("recovery write failed");
  wait_until(driver, &watch, &mut ev_li, |ev| {
    ev.iter().any(|event| event.name.as_bytes() == recovery)
  });

  driver.dir_watch_close(watch).expect("close failed");
}

#[test]
fn dir_watch_shared_mux_many_dirs_and_concurrent_waiters() {
  run_both(|driver, root| {
    let mut sub_li = Vec::with_capacity(150);
    let mut watch_li = Vec::with_capacity(150);
    // Exceed typical Linux default max_user_instances (128) on one driver.
    for idx in 0..150 {
      let sub = root.join(format!("d{idx}"));
      fs::create_dir(&sub).expect("create watched subdir");
      let watch = driver
        .dir_watch_open(view(&sub), WatchFilter::CREATE)
        .expect("open shared-mux watch");
      sub_li.push(sub);
      watch_li.push(watch);
    }

    // Exercise concurrent dir_watch_next waiters across different directories
    // and ensure canceling the active leader watch wakes the remaining waiter.
    let mut ev_a = Vec::new();
    let mut ev_b = Vec::new();
    {
      let mut fut_a = pin!(driver.dir_watch_next(&watch_li[0], &mut ev_a));
      let mut fut_b = pin!(driver.dir_watch_next(&watch_li[149], &mut ev_b));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(fut_a.as_mut().poll(&mut cx).is_pending());
      assert!(fut_b.as_mut().poll(&mut cx).is_pending());

      fs::write(sub_li[149].join("target.txt"), b"ok").expect("write in dir 149");
      let deadline = Instant::now() + OP_TIMEOUT;
      loop {
        if let Poll::Ready(res) = fut_b.as_mut().poll(&mut cx) {
          res.expect("dir 149 watch next");
          break;
        }
        assert!(
          fut_a.as_mut().poll(&mut cx).is_pending(),
          "watch 0 should not become ready on dir 149 write"
        );
        assert!(Instant::now() < deadline, "dir 149 event timed out");
        driver.submit_wait(Some(WAIT_SLICE)).expect("drive mux");
      }
    }
    assert!(
      has_named(&ev_b, DirEventKind::Create, b"target.txt"),
      "expected event routed to watch 149: {ev_b:?}"
    );
    assert!(ev_a.is_empty(), "watch 0 should not steal dir 149 event");

    // Now test canceling leader while sibling awaits, then triggering sibling.
    let mut ev_lead = Vec::new();
    let mut ev_follow = Vec::new();
    {
      let mut fut_lead = Some(Box::pin(driver.dir_watch_next(&watch_li[1], &mut ev_lead)));
      let mut fut_follow = pin!(driver.dir_watch_next(&watch_li[2], &mut ev_follow));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(
        fut_lead
          .as_mut()
          .expect("lead fut")
          .as_mut()
          .poll(&mut cx)
          .is_pending()
      );
      assert!(fut_follow.as_mut().poll(&mut cx).is_pending());
      drop(fut_lead.take());

      fs::write(sub_li[2].join("after_cancel.txt"), b"1").expect("write in dir 2");
      let deadline = Instant::now() + OP_TIMEOUT;
      loop {
        if let Poll::Ready(res) = fut_follow.as_mut().poll(&mut cx) {
          res.expect("follower should receive after leader cancel");
          break;
        }
        assert!(Instant::now() < deadline, "follower timed out after cancel");
        driver.submit_wait(Some(WAIT_SLICE)).expect("drive mux");
      }
    }
    assert!(has_named(
      &ev_follow,
      DirEventKind::Create,
      b"after_cancel.txt"
    ));

    for watch in watch_li {
      driver.dir_watch_close(watch).expect("close mux watch");
    }
  });
}

#[test]
fn proc_wait_exit_and_signal_and_race() {
  run_both(proc_wait_status);
}

/// Waits for a clean exit, a signal termination and an already-exited child.
fn proc_wait_status(driver: &LinuxDriver, _dir: &Path) {
  let mut child = Command::new("sh")
    .args(["-c", "exit 42"])
    .spawn()
    .expect("spawn failed");
  match block_on(driver, driver.proc_wait_exit(child.id())) {
    Ok(ProcExitStatus::Exited(42)) => {}
    Ok(other) => panic!("unexpected exit status: {other:?}"),
    Err(err) if err.kind() == ErrorKind::Unsupported => {
      eprintln!("skipping pidfd on kernel without SYS_pidfd_open");
      let _ = child.wait();
      return;
    }
    Err(err) => panic!("proc wait failed: {err}"),
  }
  let _ = child.wait();

  let mut child = Command::new("sh")
    .args(["-c", "read _"])
    .stdin(Stdio::piped())
    .spawn()
    .expect("spawn failed");
  let pid = child.id();
  // SAFETY: `kill` only sends a signal to a positive pid this test spawned.
  let killed = unsafe { kill(pid as c_int, SIGKILL) };
  assert_eq!(killed, 0, "kill failed");
  match block_on(driver, driver.proc_wait_exit(pid)) {
    Ok(ProcExitStatus::Signaled(SIGKILL)) => {}
    Ok(other) => panic!("unexpected signal status: {other:?}"),
    Err(err) if err.kind() == ErrorKind::Unsupported => {
      eprintln!("skipping pidfd on kernel without SYS_pidfd_open");
    }
    Err(err) => panic!("proc wait failed: {err}"),
  }
  let _ = child.wait();

  let mut child = Command::new("sh")
    .args(["-c", "exit 7"])
    .spawn()
    .expect("spawn failed");
  let pid = child.id();
  thread::sleep(Duration::from_millis(50));
  match block_on(driver, driver.proc_wait_exit(pid)) {
    Ok(ProcExitStatus::Exited(7)) => {}
    Ok(other) => panic!("unexpected raced status: {other:?}"),
    Err(err) if err.kind() == ErrorKind::Unsupported => {
      eprintln!("skipping pidfd on kernel without SYS_pidfd_open");
    }
    Err(err) => panic!("proc wait failed: {err}"),
  }
  let _ = child.wait();
}

#[test]
fn raw_fd_wait_eventfd_pipe_and_cancel() {
  run_both(raw_fd_ready);
}

/// Eventfd and pipe readiness, including a cancelled wait that must leave the
/// eventfd counter unconsumed.
fn raw_fd_ready(driver: &LinuxDriver, _dir: &Path) {
  // SAFETY: `eventfd` takes scalar arguments and returns a fresh descriptor.
  let efd_raw = unsafe { eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC) };
  assert!(efd_raw >= 0, "eventfd failed");
  // SAFETY: `efd_raw` is fresh and this value is its only owner.
  let efd = unsafe { OwnedFd::from_raw_fd(efd_raw) };
  {
    let mut fut = pin!(driver.raw_fd_wait(efd.as_raw_fd(), RawPollKind::Read));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(
      matches!(fut.as_mut().poll(&mut cx), Poll::Pending),
      "a fresh eventfd must not report readiness"
    );
  }
  let one: u64 = 1;
  // SAFETY: `efd` is live and `one` is eight readable bytes.
  let written = unsafe { write(efd.as_raw_fd(), (&raw const one).cast::<c_void>(), 8) };
  assert_eq!(written, 8, "eventfd write failed");
  let ready = block_on(
    driver,
    driver.raw_fd_wait(efd.as_raw_fd(), RawPollKind::Read),
  )
  .expect("eventfd wait failed");
  assert!(
    ready.readable && !ready.err,
    "unexpected eventfd readiness: {ready:?}"
  );
  let mut got: u64 = 0;
  // SAFETY: `efd` is live and `got` is eight writable bytes.
  let gotten = unsafe { read(efd.as_raw_fd(), (&raw mut got).cast::<c_void>(), 8) };
  assert_eq!(gotten, 8, "eventfd read failed");
  assert_eq!(got, 1, "the raw wait consumed the eventfd counter");

  let mut fd_pair = [0 as c_int; 2];
  // SAFETY: `fd_pair` provides two writable descriptor slots.
  let piped = unsafe { pipe(fd_pair.as_mut_ptr()) };
  assert_eq!(piped, 0, "pipe failed");
  // SAFETY: each returned descriptor is fresh and owned exactly once.
  let read_end = unsafe { OwnedFd::from_raw_fd(fd_pair[0]) };
  // SAFETY: each returned descriptor is fresh and owned exactly once.
  let write_end = unsafe { OwnedFd::from_raw_fd(fd_pair[1]) };
  let ready = block_on(
    driver,
    driver.raw_fd_wait(write_end.as_raw_fd(), RawPollKind::Write),
  )
  .expect("pipe write wait failed");
  assert!(ready.writable, "pipe write end not writable: {ready:?}");
  drop(write_end);
  let ready = block_on(
    driver,
    driver.raw_fd_wait(read_end.as_raw_fd(), RawPollKind::Read),
  )
  .expect("pipe read wait failed");
  assert!(ready.hup, "pipe read end did not report hang-up: {ready:?}");
}
