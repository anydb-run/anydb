#![cfg(all(target_os = "linux", feature = "watch", feature = "net"))]
#![cfg(not(miri))]

//! Integration tests of the epoll watch layer on real descriptors.

use std::{
  cell::Cell,
  env, fs,
  io::Write as _,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  path::PathBuf,
  pin::{Pin, pin},
  process,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use fs::File;
use hio_epoll::{EpollDriver, EpollPlatform};
use hio_linux_sys::watch::LinuxDirWatch;
use hio_reactor::ReactorHost;
use hio_trait::{
  DirEventKind, DriverCfg, IoDriver, PathView, Platform, RawPollKind, WatchDriver, WatchFilter,
};

/// Creates one driver with the default geometry.
fn new_driver() -> Rc<EpollDriver> {
  EpollPlatform::new_driver(&DriverCfg::new())
    .expect("driver creation failed")
    .0
}

/// Polls `fut` once.
fn poll_fut<F: Future>(fut: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
  fut.poll(&mut Context::from_waker(waker))
}

/// Waker vtable whose only effect is to bump the counter it points at.
mod count_wake {
  use core::{
    cell::Cell,
    ptr,
    task::{RawWaker, RawWakerVTable, Waker},
  };

  /// Counter the handle bumps.
  type Target = Cell<usize>;

  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop_none);

  /// Builds a waker that increments `cnt` on every wake.
  ///
  /// The waker borrows `cnt`, so the caller must drop it before the cell.
  pub fn waker_of(cnt: &Cell<usize>) -> Waker {
    let data = ptr::from_ref(cnt).cast::<()>();
    // SAFETY: the vtable only casts the pointer back to the same `Cell<usize>`
    // and never frees it; the caller keeps the cell alive past the waker.
    unsafe { Waker::from_raw(RawWaker::new(data, &VTABLE)) }
  }

  unsafe fn clone(data: *const ()) -> RawWaker {
    RawWaker::new(data, &VTABLE)
  }

  unsafe fn wake(data: *const ()) {
    // SAFETY: `waker_of` only builds handles over a live `Cell<usize>`.
    let cnt = unsafe { &*data.cast::<Target>() };
    cnt.set(cnt.get() + 1);
  }

  unsafe fn wake_by_ref(data: *const ()) {
    // SAFETY: same as `wake`; the handle stays owned by the caller.
    unsafe { wake(data) };
  }

  unsafe fn drop_none(_data: *const ()) {}
}

/// Scratch directory removed with the test.
struct TempDir(PathBuf);

impl TempDir {
  /// Creates an empty directory named after `tag` and the test process.
  fn new(tag: &str) -> Self {
    let dir = env::temp_dir().join(format!("hio-epoll-watch-{}-{tag}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create the watched directory");
    Self(dir)
  }

  /// Path view of the directory bytes the watch registers.
  fn view(&self) -> PathView<'_> {
    PathView::new(self.0.as_os_str().as_encoded_bytes())
  }

  /// Path of the child file the test creates.
  fn child(&self) -> PathBuf {
    self.0.join("created")
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

/// Child process that stays alive until its guard drops.
struct Child {
  /// Process the pidfd watches.
  pid: libc::pid_t,
}

impl Child {
  /// Forks a child that only pauses, which keeps its pidfd unreadable.
  fn spawn() -> Self {
    // SAFETY: the child calls only `pause`, which needs no shared state, and
    // the parent keeps the pid to signal and reap it.
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0, "fork failed");
    if pid == 0 {
      loop {
        // SAFETY: `pause` takes no arguments and only parks the child.
        unsafe { libc::pause() };
      }
    }
    Self { pid }
  }
}

impl Drop for Child {
  fn drop(&mut self) {
    // SAFETY: `pid` is the forked child and `status` is a writable local.
    unsafe {
      libc::kill(self.pid, libc::SIGKILL);
      let mut status = 0;
      libc::waitpid(self.pid, &raw mut status, 0);
    }
  }
}

/// Opens one close-on-exec pipe.
fn pipe() -> (OwnedFd, OwnedFd) {
  let mut fd_li = [0 as RawFd; 2];
  // SAFETY: `fd_li` holds two writable slots and a successful call fills both
  // with fresh descriptors.
  let rc = unsafe { libc::pipe2(fd_li.as_mut_ptr(), libc::O_CLOEXEC) };
  assert_eq!(rc, 0, "pipe2 failed");
  // SAFETY: each successful `pipe2` descriptor has exactly one owner here.
  unsafe {
    (
      OwnedFd::from_raw_fd(fd_li[0]),
      OwnedFd::from_raw_fd(fd_li[1]),
    )
  }
}

/// Cancelling a directory wait from inside a loop borrow must not leave a
/// registration that makes the next wait fail with `EEXIST`.
#[test]
fn cancelled_dir_wait_does_not_break_the_next_registration() {
  let driver = new_driver();
  let dir = TempDir::new("dir");
  let watch = driver
    .dir_watch_open(dir.view(), WatchFilter::ALL)
    .expect("open the directory watch");
  let mut out_li = Vec::new();
  {
    let mut fut = Box::pin(driver.dir_watch_next(&watch, &mut out_li));
    assert!(
      poll_fut(fut.as_mut(), Waker::noop()).is_pending(),
      "an idle directory must park the wait"
    );
    // A future dropped by one of the loop's own completions cannot borrow the
    // loop; this is the re-entrant cancel path.
    let _hold = driver.inner_rc().borrow_mut();
    drop(fut);
  }
  // The shared descriptor stays registered, so the next wait must not collide
  // with a stale one-shot registration. It parks first, which is what makes
  // the wake path of a real directory event run instead of a pre-queued read.
  let mut fut = Box::pin(driver.dir_watch_next(&watch, &mut out_li));
  assert!(
    poll_fut(fut.as_mut(), Waker::noop()).is_pending(),
    "the fresh wait must park on the shared descriptor"
  );
  fs::write(dir.child(), b"x").expect("create the child file");
  let deadline = Instant::now() + Duration::from_secs(5);
  loop {
    if let Poll::Ready(res) = poll_fut(fut.as_mut(), Waker::noop()) {
      let n = res.expect("the next wait must succeed");
      assert!(n > 0, "the created file must be reported");
      break;
    }
    assert!(
      Instant::now() < deadline,
      "the directory event did not arrive"
    );
    driver
      .submit_wait(Some(Duration::from_millis(10)))
      .expect("wait failed");
  }
  drop(fut);
  assert!(
    out_li.iter().any(|ev| ev.kind == DirEventKind::Create),
    "the event must name the created file"
  );
  driver.dir_watch_close(watch).expect("close failed");
}

/// A delayed pidfd release must keep its handle alive until the delete runs, so
/// a descriptor number reused by a later registration is never deleted.
#[test]
fn delayed_proc_release_keeps_its_pidfd_alive() {
  let driver = new_driver();
  let child = Child::spawn();
  let mut fut = Box::pin(driver.proc_wait_exit(child.pid as u32));
  assert!(
    poll_fut(fut.as_mut(), Waker::noop()).is_pending(),
    "a running child must park the wait"
  );
  {
    // Drop the wait while the loop is borrowed: its registration can only be
    // released on the next turn.
    let _hold = driver.inner_rc().borrow_mut();
    drop(fut);
  }
  // The queued release still owns the pidfd, so this pipe cannot take its
  // number and the drain delete cannot remove the pipe's interest.
  let (read_end, write_end) = pipe();
  let mut wait = Box::pin(driver.raw_fd_wait(read_end.as_raw_fd(), RawPollKind::Read));
  assert!(
    poll_fut(wait.as_mut(), Waker::noop()).is_pending(),
    "an empty pipe must park the wait"
  );
  driver
    .submit_wait(Some(Duration::ZERO))
    .expect("drain the deferred release");
  let mut write_end = File::from(write_end);
  write_end.write_all(b"x").expect("write to the pipe");
  let deadline = Instant::now() + Duration::from_secs(5);
  loop {
    if let Poll::Ready(res) = poll_fut(wait.as_mut(), Waker::noop()) {
      let ready = res.expect("the pipe registration must survive the drain");
      assert!(ready.readable, "the written pipe must report readable");
      break;
    }
    assert!(
      Instant::now() < deadline,
      "the delayed release deleted the new registration"
    );
    driver
      .submit_wait(Some(Duration::from_millis(10)))
      .expect("wait failed");
  }
  drop(wait);
}

/// A delayed raw-descriptor release must not leave an interest that makes the
/// next wait on the same descriptor fail with `EEXIST`.
#[test]
fn delayed_raw_release_leaves_no_eexist() {
  let driver = new_driver();
  let (read_end, write_end) = pipe();
  let mut first = Box::pin(driver.raw_fd_wait(read_end.as_raw_fd(), RawPollKind::Read));
  assert!(
    poll_fut(first.as_mut(), Waker::noop()).is_pending(),
    "an empty pipe must park the wait"
  );
  {
    // Drop the wait while the loop is borrowed: its private duplicate and its
    // interest are only released on the next turn.
    let _hold = driver.inner_rc().borrow_mut();
    drop(first);
  }
  // The queued registration owns a different descriptor number, so this fresh
  // duplicate must register instead of colliding with it.
  let mut second = Box::pin(driver.raw_fd_wait(read_end.as_raw_fd(), RawPollKind::Read));
  assert!(
    poll_fut(second.as_mut(), Waker::noop()).is_pending(),
    "the second wait must park instead of returning EEXIST"
  );
  driver
    .submit_wait(Some(Duration::ZERO))
    .expect("drain the deferred release");
  let mut write_end = File::from(write_end);
  write_end.write_all(b"x").expect("write to the pipe");
  let ready =
    drive(&driver, second.as_mut(), "the second wait").expect("the second wait must succeed");
  assert!(ready.readable, "the written pipe must report readable");
  drop(second);
}

/// A delayed raw-descriptor release must delete its own interest even after the
/// caller closed the original number, as long as a duplicate keeps the file
/// open.
#[test]
fn delayed_raw_release_survives_caller_close() {
  let driver = new_driver();
  let (read_end, write_end) = pipe();
  let dup = read_end.try_clone().expect("duplicate the read end");
  let mut first = Box::pin(driver.raw_fd_wait(read_end.as_raw_fd(), RawPollKind::Read));
  assert!(
    poll_fut(first.as_mut(), Waker::noop()).is_pending(),
    "an empty pipe must park the wait"
  );
  {
    let _hold = driver.inner_rc().borrow_mut();
    drop(first);
  }
  // The caller closes its number while the release is still queued; the watch
  // owns its own duplicate, so the interest stays addressable.
  drop(read_end);
  let mut second = Box::pin(driver.raw_fd_wait(dup.as_raw_fd(), RawPollKind::Read));
  assert!(
    poll_fut(second.as_mut(), Waker::noop()).is_pending(),
    "the duplicate must park on the shared open file description"
  );
  driver
    .submit_wait(Some(Duration::ZERO))
    .expect("drain the deferred release");
  let mut write_end = File::from(write_end);
  write_end.write_all(b"x").expect("write to the pipe");
  let ready =
    drive(&driver, second.as_mut(), "the duplicate wait").expect("the duplicate wait must succeed");
  assert!(ready.readable, "the written pipe must report readable");
  drop(second);
}

/// Drives the loop until `fut` completes, reporting its result.
fn drive<F: Future>(driver: &EpollDriver, mut fut: Pin<&mut F>, what: &str) -> F::Output {
  let deadline = Instant::now() + Duration::from_secs(5);
  loop {
    if let Poll::Ready(out) = poll_fut(fut.as_mut(), Waker::noop()) {
      return out;
    }
    assert!(Instant::now() < deadline, "{what} never became ready");
    driver
      .submit_wait(Some(Duration::from_millis(10)))
      .expect("wait failed");
  }
}

/// Two standalone directory watches register their descriptors under distinct
/// slots, so an event for one wakes only its own wait instead of replacing the
/// other's waker.
#[test]
fn standalone_dir_waits_keep_distinct_wakers() {
  let driver = new_driver();
  let dir_a = TempDir::new("waker-a");
  let dir_b = TempDir::new("waker-b");
  let watch_a = LinuxDirWatch::open(dir_a.view(), WatchFilter::ALL).expect("open watch a");
  let watch_b = LinuxDirWatch::open(dir_b.view(), WatchFilter::ALL).expect("open watch b");
  let mut out_a = Vec::new();
  let mut out_b = Vec::new();
  let cnt_a = Cell::new(0usize);
  let cnt_b = Cell::new(0usize);
  let waker_a = count_wake::waker_of(&cnt_a);
  let waker_b = count_wake::waker_of(&cnt_b);
  let mut fut_a = Box::pin(driver.dir_watch_next(&watch_a, &mut out_a));
  assert!(
    poll_fut(fut_a.as_mut(), &waker_a).is_pending(),
    "the first watch must park"
  );
  let mut fut_b = Box::pin(driver.dir_watch_next(&watch_b, &mut out_b));
  assert!(
    poll_fut(fut_b.as_mut(), &waker_b).is_pending(),
    "the second watch must park"
  );

  // An event for the first directory must wake only the first wait.
  fs::write(dir_a.child(), b"x").expect("create the child file");
  driver
    .submit_wait(Some(Duration::from_millis(50)))
    .expect("wait failed");
  assert_eq!(cnt_a.get(), 1, "the first watch must be woken");
  assert_eq!(
    cnt_b.get(),
    0,
    "an event for one watch must not wake the other"
  );
  assert!(
    matches!(
      poll_fut(fut_a.as_mut(), &waker_a),
      Poll::Ready(Ok(n)) if n > 0
    ),
    "the woken wait must report the created file"
  );

  // The second watch must still receive its own event afterwards.
  fs::write(dir_b.child(), b"y").expect("create the child file in b");
  driver
    .submit_wait(Some(Duration::from_millis(50)))
    .expect("wait failed");
  assert_eq!(
    cnt_b.get(),
    1,
    "the second watch must be woken by its event"
  );
  assert!(
    matches!(
      poll_fut(fut_b.as_mut(), &waker_b),
      Poll::Ready(Ok(n)) if n > 0
    ),
    "the second wait must report its own event"
  );
  drop(fut_a);
  drop(fut_b);
}

/// Closing a standalone watch and opening another immediately recycles its
/// descriptor number; a wait on the new watch must register fresh instead of
/// re-arming a stale interest, which would fail with `ENOENT`.
#[test]
fn reopened_standalone_watch_registers_its_recycled_descriptor() {
  let driver = new_driver();
  let dir = TempDir::new("reopen");
  let watch = LinuxDirWatch::open(dir.view(), WatchFilter::ALL).expect("open the watch");
  let mut out_li = Vec::new();
  {
    let mut fut = pin!(driver.dir_watch_next(&watch, &mut out_li));
    assert!(
      poll_fut(fut.as_mut(), Waker::noop()).is_pending(),
      "the first wait must park"
    );
  }
  driver.dir_watch_close(watch).expect("close the watch");

  let reopened = LinuxDirWatch::open(dir.view(), WatchFilter::ALL).expect("reopen the watch");
  let mut fut = Box::pin(driver.dir_watch_next(&reopened, &mut out_li));
  assert!(
    poll_fut(fut.as_mut(), Waker::noop()).is_pending(),
    "the reopened watch must park instead of failing with ENOENT"
  );
  fs::write(dir.0.join("again"), b"y").expect("create the child file");
  let n = drive(&driver, fut.as_mut(), "the reopened watch");
  assert!(n.expect("the reopened wait must succeed") > 0);
  drop(fut);
  driver.dir_watch_close(reopened).expect("close failed");
}

/// Cancelling a standalone wait from inside a loop borrow queues its release
/// for the next turn; an immediate restart must drain that release instead of
/// colliding with its still-registered interest.
#[test]
fn cancelled_standalone_wait_does_not_break_the_next_registration() {
  let driver = new_driver();
  let dir = TempDir::new("cancel-standalone");
  let watch = LinuxDirWatch::open(dir.view(), WatchFilter::ALL).expect("open the watch");
  let mut out_li = Vec::new();
  {
    let mut fut = Box::pin(driver.dir_watch_next(&watch, &mut out_li));
    assert!(
      poll_fut(fut.as_mut(), Waker::noop()).is_pending(),
      "the first wait must park"
    );
    // Dropping from inside a loop borrow can only queue the release.
    let _hold = driver.inner_rc().borrow_mut();
    drop(fut);
  }
  let mut fut = Box::pin(driver.dir_watch_next(&watch, &mut out_li));
  assert!(
    poll_fut(fut.as_mut(), Waker::noop()).is_pending(),
    "the fresh wait must replace the queued registration"
  );
  fs::write(dir.child(), b"x").expect("create the child file");
  let n = drive(&driver, fut.as_mut(), "the restarted standalone watch");
  assert!(n.expect("the restarted wait must succeed") > 0);
  drop(fut);
  driver.dir_watch_close(watch).expect("close failed");
}
