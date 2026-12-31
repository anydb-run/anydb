#![cfg(all(target_os = "macos", feature = "watch"))]
#![expect(
  clippy::disallowed_types,
  reason = "integration tests share process-wide fixtures across threads with a lock and counters"
)]

//! Integration tests for [`WatchDriver`] on macOS (`EVFILT_VNODE`, `EVFILT_PROC`, pipes).

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
use std::{
  env, fs, io,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  path::PathBuf,
  pin::pin,
  process::{self, Command, Stdio},
  sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering},
  },
  task::{Context, Poll, Wake, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_exec::{Executor, sleep};
use hio_mac::MacDriver;
use hio_trait::{
  DirEventKind, DriverCfg, IoDriver, ProcExitStatus, RawPollKind, WatchDriver, WatchFilter,
};
use libc::{
  AF_UNIX, F_SETFD, F_SETFL, FD_CLOEXEC, O_NONBLOCK, SIGKILL, SOCK_STREAM, fcntl, kill, pipe, read,
  socketpair, write,
};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir {
  dir: PathBuf,
}

impl TempDir {
  fn new(tag: &str) -> Self {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = env::temp_dir().join(format!("hio_mac_watch_{}_{tag}_{seq}", process::id()));
    fs::create_dir_all(&dir).expect("create temp dir");
    Self { dir }
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

fn make_nonblock_pipe() -> (OwnedFd, OwnedFd) {
  let mut pipe_fd = [0; 2];
  // SAFETY: `pipe_fd` holds 2 writable `c_int` slots.
  assert_eq!(unsafe { pipe(pipe_fd.as_mut_ptr()) }, 0);
  // SAFETY: fresh pipe fds.
  let rd = unsafe { OwnedFd::from_raw_fd(pipe_fd[0]) };
  // SAFETY: fresh pipe fds.
  let wr = unsafe { OwnedFd::from_raw_fd(pipe_fd[1]) };
  for fd in [rd.as_raw_fd(), wr.as_raw_fd()] {
    // SAFETY: live pipe fd.
    unsafe {
      assert!(fcntl(fd, F_SETFD, FD_CLOEXEC) >= 0);
      assert!(fcntl(fd, F_SETFL, O_NONBLOCK) >= 0);
    }
  }
  (rd, wr)
}

fn make_socketpair() -> (OwnedFd, OwnedFd) {
  let mut fds = [0; 2];
  // SAFETY: `fds` holds two writable slots and the arguments name a stream pair.
  let rc = unsafe { socketpair(AF_UNIX, SOCK_STREAM, 0, fds.as_mut_ptr()) };
  assert_eq!(rc, 0);
  // SAFETY: `socketpair` returned two fresh descriptors.
  unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) }
}

#[test]
fn proc_wait_exit_code_sigkill_and_esrch_race() {
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  exec.block_on(async {
    // 1. Clean non-zero exit code.
    let mut child = Command::new("/bin/sh")
      .args(["-c", "exit 42"])
      .stdout(Stdio::null())
      .stderr(Stdio::null())
      .spawn()
      .expect("spawn exit 42");
    let st = exec
      .driver()
      .proc_wait_exit(child.id())
      .await
      .expect("wait exit 42");
    let _ = child.wait();
    assert_eq!(st, ProcExitStatus::Exited(42));

    // 2. Terminated via SIGKILL -> Signaled(9).
    let mut sleeper = Command::new("/bin/sleep")
      .arg("10")
      .stdout(Stdio::null())
      .stderr(Stdio::null())
      .spawn()
      .expect("spawn sleep");
    let spid = sleeper.id();
    let driver_ref = exec.driver();
    let wait_fut = driver_ref.proc_wait_exit(spid);
    exec.spawn(async move {
      sleep(Duration::from_millis(20)).await;
      // SAFETY: killing child spawned in this test.
      unsafe {
        let _ = kill(spid as libc::pid_t, SIGKILL);
      }
    });
    let st2 = wait_fut.await.expect("wait sigkill");
    let _ = sleeper.wait();
    assert_eq!(st2, ProcExitStatus::Signaled(SIGKILL));

    // 3. Process exits BEFORE kevent64(EVFILT_PROC) registration -> ESRCH fallback reaps it.
    let mut fast = Command::new("/usr/bin/true")
      .stdout(Stdio::null())
      .stderr(Stdio::null())
      .spawn()
      .expect("spawn true");
    let fpid = fast.id();
    thread::sleep(Duration::from_millis(120));
    let st3 = exec
      .driver()
      .proc_wait_exit(fpid)
      .await
      .expect("wait pre-exited race");
    let _ = fast.wait();
    assert_eq!(st3, ProcExitStatus::Exited(0));
  });
}

#[test]
fn dir_watch_vnode_dirty() {
  let tmp = TempDir::new("dir");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  exec.block_on(async {
    let watch = exec
      .driver()
      .dir_watch_open(vp(&tmp.dir), WatchFilter::ALL)
      .expect("open dir watch");
    let file_path = tmp.dir.join("hello.txt");
    let fp_clone = file_path.clone();
    thread::spawn(move || {
      thread::sleep(Duration::from_millis(25));
      fs::write(&fp_clone, b"abc").expect("write file");
    });

    let mut ev_li = Vec::new();
    let cnt = exec
      .driver()
      .dir_watch_next(&watch, &mut ev_li)
      .await
      .expect("dir watch next");
    assert!(cnt >= 1);
    assert!(ev_li.iter().all(|e| e.name.is_empty()));
    exec.driver().dir_watch_close(watch).expect("close watch");
  });
}

/// A rename-only filter still sees a rename of an entry inside the watched
/// directory, which XNU reports as `NOTE_WRITE` on the directory.
#[test]
fn rename_only_watch_sees_entry_rename() {
  let tmp = TempDir::new("rename");
  let from = tmp.dir.join("before.txt");
  let to = tmp.dir.join("after.txt");
  fs::write(&from, b"abc").expect("create the file to rename");

  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  exec.block_on(async {
    let watch = exec
      .driver()
      .dir_watch_open(vp(&tmp.dir), WatchFilter::RENAME)
      .expect("open dir watch");
    thread::spawn(move || {
      thread::sleep(Duration::from_millis(25));
      fs::rename(&from, &to).expect("rename the watched entry");
    });

    let mut ev_li = Vec::new();
    let cnt = exec
      .driver()
      .dir_watch_next(&watch, &mut ev_li)
      .await
      .expect("dir watch next");
    assert!(cnt >= 1, "the rename must produce a rescan hint");
    assert!(
      ev_li
        .iter()
        .any(|e| e.kind == DirEventKind::RenameTo && e.name.is_empty()),
      "a rename-only watch reports an empty-name RenameTo"
    );
    exec.driver().dir_watch_close(watch).expect("close watch");
  });
}

/// Wakes a parked task and counts the calls.
struct CountWake(Arc<AtomicUsize>);

impl Wake for CountWake {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

/// Parks two waits on one directory watch, cancels one of them, and proves the
/// survivor is woken by the next kernel report and consumes it.
///
/// `shared` makes both waits use one wake target (the same task waiting twice),
/// while `cancel_first` selects which waiter is dropped.
fn assert_survivor_wakes(shared: bool, cancel_first: bool) {
  let tmp = TempDir::new("concurrent");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let watch = driver
    .dir_watch_open(vp(&tmp.dir), WatchFilter::ALL)
    .expect("open dir watch");

  let a_cnt = Arc::new(AtomicUsize::new(0));
  let b_cnt = Arc::new(AtomicUsize::new(0));
  let a_waker = Waker::from(Arc::new(CountWake(Arc::clone(&a_cnt))));
  let b_waker = if shared {
    Waker::from(Arc::new(CountWake(Arc::clone(&a_cnt))))
  } else {
    Waker::from(Arc::new(CountWake(Arc::clone(&b_cnt))))
  };
  let mut a_cx = Context::from_waker(&a_waker);
  let mut b_cx = Context::from_waker(&b_waker);
  let mut out_a = Vec::new();
  let mut out_b = Vec::new();
  let mut first = Box::pin(driver.dir_watch_next(&watch, &mut out_a));
  let mut second = Box::pin(driver.dir_watch_next(&watch, &mut out_b));
  assert!(first.as_mut().poll(&mut a_cx).is_pending());
  assert!(second.as_mut().poll(&mut b_cx).is_pending());

  let (mut survivor, survivor_cx, survivor_cnt) = if cancel_first {
    drop(first);
    (second, &mut b_cx, if shared { &a_cnt } else { &b_cnt })
  } else {
    drop(second);
    (first, &mut a_cx, &a_cnt)
  };
  fs::write(tmp.dir.join("seen"), b"x").expect("write the watched file");

  let deadline = Instant::now() + Duration::from_secs(2);
  while survivor_cnt.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
    driver
      .submit_wait(Some(Duration::from_millis(20)))
      .expect("drive the macOS loop");
  }
  assert!(
    survivor_cnt.load(Ordering::Relaxed) > 0,
    "the surviving wait must still be woken after its peer was cancelled"
  );
  assert!(
    matches!(survivor.as_mut().poll(survivor_cx), Poll::Ready(Ok(cnt)) if cnt >= 1),
    "the surviving wait observes the directory change"
  );
  drop(survivor);
  driver.dir_watch_close(watch).expect("close dir watch");
}

#[test]
fn cancelled_first_concurrent_dir_wait_keeps_the_other_waker() {
  assert_survivor_wakes(true, true);
}

#[test]
fn cancelled_second_concurrent_dir_wait_keeps_the_other_waker() {
  assert_survivor_wakes(true, false);
}

#[test]
fn cancelled_first_distinct_waker_keeps_the_other_waker() {
  assert_survivor_wakes(false, true);
}

#[test]
fn cancelled_second_distinct_waker_keeps_the_other_waker() {
  assert_survivor_wakes(false, false);
}

/// An event that already drained and woke both waits still leaves the pending
/// change for the surviving wait after its peer is cancelled.
#[test]
fn cancelling_after_the_event_keeps_the_pending_change() {
  let tmp = TempDir::new("after_event");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let watch = driver
    .dir_watch_open(vp(&tmp.dir), WatchFilter::ALL)
    .expect("open dir watch");

  let a_cnt = Arc::new(AtomicUsize::new(0));
  let b_cnt = Arc::new(AtomicUsize::new(0));
  let a_waker = Waker::from(Arc::new(CountWake(Arc::clone(&a_cnt))));
  let b_waker = Waker::from(Arc::new(CountWake(Arc::clone(&b_cnt))));
  let mut a_cx = Context::from_waker(&a_waker);
  let mut b_cx = Context::from_waker(&b_waker);
  let mut out_a = Vec::new();
  let mut out_b = Vec::new();
  let mut first = Box::pin(driver.dir_watch_next(&watch, &mut out_a));
  let mut second = Box::pin(driver.dir_watch_next(&watch, &mut out_b));
  assert!(first.as_mut().poll(&mut a_cx).is_pending());
  assert!(second.as_mut().poll(&mut b_cx).is_pending());

  fs::write(tmp.dir.join("seen"), b"x").expect("write the watched file");
  let deadline = Instant::now() + Duration::from_secs(2);
  while (a_cnt.load(Ordering::Relaxed) == 0 || b_cnt.load(Ordering::Relaxed) == 0)
    && Instant::now() < deadline
  {
    driver
      .submit_wait(Some(Duration::from_millis(20)))
      .expect("drive the macOS loop");
  }
  assert!(
    a_cnt.load(Ordering::Relaxed) > 0 && b_cnt.load(Ordering::Relaxed) > 0,
    "the event wakes every parked wait"
  );

  // The pending flag is untouched by a cancellation, so the survivor still
  // consumes it even though its registration was drained by the event.
  drop(first);
  assert!(matches!(
    second.as_mut().poll(&mut b_cx),
    Poll::Ready(Ok(cnt)) if cnt >= 1
  ));
  drop(second);
  driver.dir_watch_close(watch).expect("close dir watch");
}

/// A close through another loop is rejected, and the consumed handle is
/// released by its owning loop on drop so the owner can register again.
#[test]
fn foreign_dir_watch_close_is_rejected() {
  let tmp = TempDir::new("foreign");
  let (owner, _owner_wake) = MacDriver::new(&DriverCfg::new()).expect("owner driver");
  let (other, _other_wake) = MacDriver::new(&DriverCfg::new()).expect("other driver");
  let watch = owner
    .dir_watch_open(vp(&tmp.dir), WatchFilter::ALL)
    .expect("open dir watch");
  let err = other
    .dir_watch_close(watch)
    .expect_err("a foreign close must be rejected");
  assert_eq!(
    err.kind(),
    io::ErrorKind::InvalidInput,
    "a foreign close reports InvalidInput"
  );
  let again = owner
    .dir_watch_open(vp(&tmp.dir), WatchFilter::ALL)
    .expect("reopen on the owning driver");
  owner.dir_watch_close(again).expect("close the new watch");
}

#[test]
fn raw_fd_wait_pipe_rw_and_hup() {
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  exec.block_on(async {
    let (rd, wr) = make_nonblock_pipe();
    let rd_raw = rd.as_raw_fd();
    let wr_raw = wr.as_raw_fd();

    let w_ready = exec
      .driver()
      .raw_fd_wait(wr_raw, RawPollKind::Write)
      .await
      .expect("wait write");
    assert!(w_ready.writable);

    let t = thread::spawn(move || {
      thread::sleep(Duration::from_millis(25));
      let msg = b"ping";
      // SAFETY: `msg` is 4 readable bytes and `wr` stays live across write.
      let wrote = unsafe { write(wr.as_raw_fd(), msg.as_ptr().cast(), msg.len()) };
      assert_eq!(wrote, 4);
      thread::sleep(Duration::from_millis(40));
      drop(wr);
    });

    let r_ready = exec
      .driver()
      .raw_fd_wait(rd_raw, RawPollKind::Read)
      .await
      .expect("wait read");
    assert!(r_ready.readable);

    // Ensure `raw_fd_wait` did not consume any bytes from the pipe.
    let mut buf = [0u8; 4];
    // SAFETY: `buf` is 4 writable bytes on live `rd_raw`.
    let n = unsafe { read(rd_raw, buf.as_mut_ptr().cast(), buf.len()) };
    assert_eq!(n, 4);
    assert_eq!(&buf, b"ping");

    let hup_ready = exec
      .driver()
      .raw_fd_wait(rd_raw, RawPollKind::ReadWrite)
      .await
      .expect("wait hup");
    assert!(hup_ready.hup);
    t.join().expect("writer join");
  });
}

/// Which of two concurrent waits is dropped before readiness is triggered.
#[derive(Clone, Copy)]
enum Cancel {
  None,
  First,
  Second,
}

fn counted_waker(cnt: &Arc<AtomicUsize>) -> Waker {
  Waker::from(Arc::new(CountWake(Arc::clone(cnt))))
}

/// Drives the shared loop until `ready` holds or `deadline` passes.
fn drive_until(driver: &MacDriver, deadline: Instant, ready: impl Fn() -> bool) {
  while !ready() && Instant::now() < deadline {
    driver
      .submit_wait(Some(Duration::from_millis(20)))
      .expect("drive the macOS loop");
  }
}

/// Fills a non-blocking pipe write end until the kernel refuses more bytes.
fn fill_pipe(fd: RawFd) {
  let chunk = [0u8; 4096];
  loop {
    // SAFETY: `chunk` is readable for its whole length and `fd` is a live
    // non-blocking write end for the duration of the call.
    let n = unsafe { write(fd, chunk.as_ptr().cast(), chunk.len()) };
    if n >= 0 {
      continue;
    }
    let err = io::Error::last_os_error();
    assert_eq!(
      err.kind(),
      io::ErrorKind::WouldBlock,
      "a full pipe refuses a non-blocking write"
    );
    return;
  }
}

/// Drains a non-blocking pipe read end until no buffered byte remains.
fn drain_pipe(fd: RawFd) {
  let mut buf = [0u8; 4096];
  loop {
    // SAFETY: `buf` is writable for its whole length and `fd` is a live
    // non-blocking read end for the duration of the call.
    let n = unsafe { read(fd, buf.as_mut_ptr().cast(), buf.len()) };
    if n >= 0 {
      continue;
    }
    let err = io::Error::last_os_error();
    assert_eq!(
      err.kind(),
      io::ErrorKind::WouldBlock,
      "a drained pipe has no byte left to read"
    );
    return;
  }
}

/// Two reads on one empty pipe each keep their own kernel registration: both
/// survive until readiness, and cancelling either one leaves the other armed.
fn assert_concurrent_read_waits(cancel: Cancel) {
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let (rd, wr) = make_nonblock_pipe();
  let rd_raw = rd.as_raw_fd();
  let a_cnt = Arc::new(AtomicUsize::new(0));
  let b_cnt = Arc::new(AtomicUsize::new(0));
  let a_waker = counted_waker(&a_cnt);
  let b_waker = counted_waker(&b_cnt);
  let mut a_cx = Context::from_waker(&a_waker);
  let mut b_cx = Context::from_waker(&b_waker);
  let mut a = Some(Box::pin(driver.raw_fd_wait(rd_raw, RawPollKind::Read)));
  let mut b = Some(Box::pin(driver.raw_fd_wait(rd_raw, RawPollKind::Read)));
  assert!(
    a.as_mut()
      .expect("armed")
      .as_mut()
      .poll(&mut a_cx)
      .is_pending()
  );
  assert!(
    b.as_mut()
      .expect("armed")
      .as_mut()
      .poll(&mut b_cx)
      .is_pending()
  );

  match cancel {
    Cancel::None => {}
    Cancel::First => drop(a.take()),
    Cancel::Second => drop(b.take()),
  }

  // SAFETY: `b"x"` is one readable byte and `wr` stays live across the call.
  let written = unsafe { write(wr.as_raw_fd(), b"x".as_ptr().cast(), 1) };
  assert_eq!(written, 1);
  let deadline = Instant::now() + Duration::from_secs(2);
  drive_until(&driver, deadline, || {
    (a.is_none() || a_cnt.load(Ordering::Relaxed) > 0)
      && (b.is_none() || b_cnt.load(Ordering::Relaxed) > 0)
  });

  assert!(
    a_cnt.load(Ordering::Relaxed) > 0 || a.is_none(),
    "every live read wait is woken"
  );
  assert!(
    b_cnt.load(Ordering::Relaxed) > 0 || b.is_none(),
    "every live read wait is woken"
  );
  if let Some(mut fut) = a {
    assert!(
      matches!(fut.as_mut().poll(&mut a_cx), Poll::Ready(Ok(r)) if r.readable && !r.err),
      "the first read wait observes the byte written to the pipe"
    );
  }
  if let Some(mut fut) = b {
    assert!(
      matches!(fut.as_mut().poll(&mut b_cx), Poll::Ready(Ok(r)) if r.readable && !r.err),
      "the second read wait observes the byte written to the pipe"
    );
  }
}

#[test]
fn concurrent_read_waits_keep_both() {
  assert_concurrent_read_waits(Cancel::None);
}

#[test]
fn concurrent_read_waits_survive_cancelling_first() {
  assert_concurrent_read_waits(Cancel::First);
}

#[test]
fn concurrent_read_waits_survive_cancelling_second() {
  assert_concurrent_read_waits(Cancel::Second);
}

/// Two writes on one full pipe each keep their own kernel registration.
fn assert_concurrent_write_waits(cancel: Cancel) {
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let (rd, wr) = make_nonblock_pipe();
  let wr_raw = wr.as_raw_fd();
  fill_pipe(wr_raw);
  let a_cnt = Arc::new(AtomicUsize::new(0));
  let b_cnt = Arc::new(AtomicUsize::new(0));
  let a_waker = counted_waker(&a_cnt);
  let b_waker = counted_waker(&b_cnt);
  let mut a_cx = Context::from_waker(&a_waker);
  let mut b_cx = Context::from_waker(&b_waker);
  let mut a = Some(Box::pin(driver.raw_fd_wait(wr_raw, RawPollKind::Write)));
  let mut b = Some(Box::pin(driver.raw_fd_wait(wr_raw, RawPollKind::Write)));
  assert!(
    a.as_mut()
      .expect("armed")
      .as_mut()
      .poll(&mut a_cx)
      .is_pending()
  );
  assert!(
    b.as_mut()
      .expect("armed")
      .as_mut()
      .poll(&mut b_cx)
      .is_pending()
  );

  match cancel {
    Cancel::None => {}
    Cancel::First => drop(a.take()),
    Cancel::Second => drop(b.take()),
  }

  drain_pipe(rd.as_raw_fd());
  let deadline = Instant::now() + Duration::from_secs(2);
  drive_until(&driver, deadline, || {
    (a.is_none() || a_cnt.load(Ordering::Relaxed) > 0)
      && (b.is_none() || b_cnt.load(Ordering::Relaxed) > 0)
  });

  if let Some(mut fut) = a {
    assert!(
      matches!(fut.as_mut().poll(&mut a_cx), Poll::Ready(Ok(r)) if r.writable && !r.err),
      "the first write wait observes the drained pipe"
    );
  }
  if let Some(mut fut) = b {
    assert!(
      matches!(fut.as_mut().poll(&mut b_cx), Poll::Ready(Ok(r)) if r.writable && !r.err),
      "the second write wait observes the drained pipe"
    );
  }
}

#[test]
fn concurrent_write_waits_keep_both() {
  assert_concurrent_write_waits(Cancel::None);
}

#[test]
fn concurrent_write_waits_survive_cancelling_first() {
  assert_concurrent_write_waits(Cancel::First);
}

#[test]
fn concurrent_write_waits_survive_cancelling_second() {
  assert_concurrent_write_waits(Cancel::Second);
}

/// Two exit waits on one live child each keep their own `EVFILT_PROC` knote.
fn assert_concurrent_proc_waits(cancel: Cancel) {
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let mut child = Command::new("/bin/sleep")
    .arg("10")
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .spawn()
    .expect("spawn sleep");
  let pid = child.id();
  let a_cnt = Arc::new(AtomicUsize::new(0));
  let b_cnt = Arc::new(AtomicUsize::new(0));
  let a_waker = counted_waker(&a_cnt);
  let b_waker = counted_waker(&b_cnt);
  let mut a_cx = Context::from_waker(&a_waker);
  let mut b_cx = Context::from_waker(&b_waker);
  let mut a = Some(Box::pin(driver.proc_wait_exit(pid)));
  let mut b = Some(Box::pin(driver.proc_wait_exit(pid)));
  assert!(
    a.as_mut()
      .expect("armed")
      .as_mut()
      .poll(&mut a_cx)
      .is_pending()
  );
  assert!(
    b.as_mut()
      .expect("armed")
      .as_mut()
      .poll(&mut b_cx)
      .is_pending()
  );

  match cancel {
    Cancel::None => {}
    Cancel::First => drop(a.take()),
    Cancel::Second => drop(b.take()),
  }

  // SAFETY: `pid` names the live child spawned above in this process.
  assert_eq!(unsafe { kill(pid as libc::pid_t, SIGKILL) }, 0);
  let deadline = Instant::now() + Duration::from_secs(5);
  drive_until(&driver, deadline, || {
    (a.is_none() || a_cnt.load(Ordering::Relaxed) > 0)
      && (b.is_none() || b_cnt.load(Ordering::Relaxed) > 0)
  });

  if let Some(mut fut) = a {
    assert!(
      matches!(
        fut.as_mut().poll(&mut a_cx),
        Poll::Ready(Ok(ProcExitStatus::Signaled(SIGKILL)))
      ),
      "the first exit wait observes the signal"
    );
  }
  if let Some(mut fut) = b {
    assert!(
      matches!(
        fut.as_mut().poll(&mut b_cx),
        Poll::Ready(Ok(ProcExitStatus::Signaled(SIGKILL)))
      ),
      "the second exit wait observes the signal"
    );
  }
  let _ = child.wait();
}

#[test]
fn concurrent_proc_waits_keep_both() {
  assert_concurrent_proc_waits(Cancel::None);
}

#[test]
fn concurrent_proc_waits_survive_cancelling_first() {
  assert_concurrent_proc_waits(Cancel::First);
}

#[test]
fn concurrent_proc_waits_survive_cancelling_second() {
  assert_concurrent_proc_waits(Cancel::Second);
}

use std::path::Path as StdPath;

use hio_trait::PathView;

/// Borrows `path` as the contract view.
fn vp<T: AsRef<StdPath> + ?Sized>(path: &T) -> PathView<'_> {
  PathView::from(path.as_ref())
}

#[test]
fn proc_wait_exit_esrch_does_not_block_fs_pool() {
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);
  exec.block_on(Box::pin(async {
    // Wait on an already-exited child (triggers EVFILT_PROC ESRCH branch).
    let mut fast = Command::new("/usr/bin/true")
      .stdout(Stdio::null())
      .stderr(Stdio::null())
      .spawn()
      .expect("spawn true");
    let fpid = fast.id();
    thread::sleep(Duration::from_millis(80));
    let st = exec
      .driver()
      .proc_wait_exit(fpid)
      .await
      .expect("wait pre-exited child");
    let _ = fast.wait();
    assert_eq!(st, ProcExitStatus::Exited(0));
    assert!(
      !exec.driver().fs_pool_started(),
      "proc_wait_exit ESRCH path must not start or touch hio-mac-fs"
    );
  }));
}

#[path = "watch/raw_fd.rs"]
mod raw_fd;
