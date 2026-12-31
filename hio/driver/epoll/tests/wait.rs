#![cfg(all(target_os = "linux", feature = "net"))]
#![cfg(not(miri))]

//! Integration tests of the `epoll` loop's wait, interest and release paths.
//!
//! Every test opens a real socket and drives the loop through the public
//! driver contract, so the kernel-reported behavior is checked end to end.

use std::{
  cell::Cell,
  mem,
  os::fd::RawFd,
  task::{Context, Poll, Waker},
  time::Duration,
};
#[cfg(feature = "tcp")]
use std::{
  io::Write as _,
  net::{TcpListener, TcpStream},
};

use hio_epoll::{EpollDriver, EpollPlatform};
#[cfg(feature = "tcp")]
use hio_reactor::{RD_READY, net::sock_from_std_tcp};
use hio_reactor::{
  READ_KERNEL_MASK, READ_MASK, ReactorHost, ReadyEvent, Sock,
  net::{sock_adopt, sock_open},
};
use hio_trait::{Domain, DriverCfg, IoDriver, Platform, SockCfg, SockType};
#[cfg(feature = "tcp")]
use libc::recv;
use libc::{fstat, stat};

/// Adopts one fresh TCP socket into `driver`.
fn adopt_sock(driver: &EpollDriver) -> Sock<EpollDriver> {
  let unbound =
    sock_open(Domain::V4, SockType::Stream, &SockCfg::new()).expect("open a socket for a loop");
  sock_adopt(driver, unbound).expect("adopt the socket")
}

/// Identity of one open descriptor, stable for as long as the file is open.
///
/// Tests of this binary run on parallel threads of one process, so a closed
/// descriptor number can be handed to a file another test opens at the same
/// moment. The device and inode pair tells the original file from a reused
/// number, which a bare `fcntl(F_GETFD)` probe cannot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileId {
  /// Device holding the file.
  dev: u64,
  /// Inode of the file on that device.
  ino: u64,
}

/// Records the identity of the open descriptor `fd`.
fn file_id(fd: RawFd) -> FileId {
  // SAFETY: `fstat` only writes a plain `stat` buffer for a live descriptor.
  let st = unsafe {
    let mut st: stat = mem::zeroed();
    assert_eq!(fstat(fd, &raw mut st), 0, "the descriptor must be open");
    st
  };
  FileId {
    // `st_dev` and `st_ino` are unsigned on every Linux ABI.
    dev: st.st_dev as u64,
    ino: st.st_ino as u64,
  }
}

/// Reports whether `fd` still names the very file `id` was taken from.
fn fd_names(fd: RawFd, id: FileId) -> bool {
  // SAFETY: `fstat` only writes a plain `stat` buffer and fails on a closed
  // descriptor instead of touching memory beyond it.
  let st = unsafe {
    let mut st: stat = mem::zeroed();
    fstat(fd, &raw mut st)
  };
  st == 0 && file_id(fd) == id
}

#[test]
fn rejected_interest_change_clears_cached_readiness() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("loop");
  let sock = adopt_sock(&driver);
  let ready = sock.ready();
  let mut waker_li = Vec::new();
  ready.on_event(
    ReadyEvent {
      readable: true,
      writable: true,
      eof: false,
      err: false,
      hint: None,
    },
    EpollDriver::WRITE_MASK,
    &mut waker_li,
  );
  assert!(ready.has(READ_MASK), "the report must be cached");
  // A descriptor the loop never registered cannot be modified, which drives
  // the same rejection path as a failed interest change.
  let err = {
    let inner_rc = driver.inner_rc();
    let mut inner = inner_rc.borrow_mut();
    <EpollDriver as ReactorHost>::set_write_interest(&mut inner, ready.key(), -1)
      .expect_err("a foreign descriptor must be rejected")
  };
  ready.note_interest_error(err.raw_os_error().unwrap_or(libc::EBADF), &mut waker_li);
  assert!(waker_li.is_empty(), "no waiter was parked");
  assert!(
    !ready.has(READ_MASK),
    "a rejected change must drop every cached ready bit"
  );
  let mut cx = Context::from_waker(Waker::noop());
  match ready.poll_read(&mut cx, READ_MASK) {
    Poll::Ready(Err(got)) => {
      assert_eq!(got.raw_os_error(), err.raw_os_error());
    }
    _ => panic!("the next wait must report the rejected change"),
  }
}

/// A full managed read that follows a real kernel report must keep the cached
/// read bit: an edge-triggered socket with bytes still queued reports no
/// second edge, so dropping the bit here would park the next receive.
#[cfg(feature = "tcp")]
#[test]
fn full_read_after_a_kernel_report_keeps_the_read_bit() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("loop");
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
  let mut peer = TcpStream::connect(listener.local_addr().expect("addr")).expect("connect");
  let (stream, _) = listener.accept().expect("accept");
  let sock = sock_from_std_tcp(&*driver, stream).expect("adopt the stream");
  peer.write_all(b"12345678").expect("peer write");
  // A real turn dispatches the kernel report into the readiness cache through
  // the same event mapping the loop uses in production.
  driver
    .submit_wait(Some(Duration::from_secs(1)))
    .expect("turn of the loop");
  let ready = sock.ready();
  assert!(
    ready.has(RD_READY),
    "the kernel report must cache readability"
  );
  let mut buf = [0u8; 4];
  // SAFETY: the descriptor is the live adopted socket and `buf` owns the
  // four bytes the kernel may write.
  let read = unsafe { recv(ready.raw_fd(), buf.as_mut_ptr().cast(), buf.len(), 0) };
  assert_eq!(read, 4, "the first read must fill its whole block");
  assert_eq!(&buf[..], b"1234");
}

/// A release queued inside one loop must reach no other loop of the thread.
#[test]
fn deferred_release_stays_with_its_own_loop() {
  let (first, _first_wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("first loop");
  let (second, _second_wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("second loop");
  let first_sock = adopt_sock(&first);
  let second_sock = adopt_sock(&second);
  let held_fd = first_sock.raw_fd();
  let held_id = file_id(held_fd);
  // A handle dropped while its loop is borrowed can only queue its release;
  // holding the cell borrow stands in for a drop from inside a callback.
  {
    let _hold = first.inner_rc().borrow_mut();
    drop(first_sock);
  }
  assert_eq!(
    first.live_slot_cnt(),
    1,
    "a release queued from inside the loop must not run inline"
  );
  // The descriptor stays open in the queue, so no later adoption can reuse
  // its number while the stale interest is still registered with the kernel.
  assert!(
    fd_names(held_fd, held_id),
    "the queued release must keep the descriptor open"
  );
  // Both loops share this thread, but a turn of the other loop must leave the
  // entry for its owner.
  second
    .submit_wait(Some(Duration::ZERO))
    .expect("turn of the second loop");
  assert_eq!(
    first.live_slot_cnt(),
    1,
    "a foreign loop must not release another loop's slot"
  );
  // The owning loop drains the entry, then drops the descriptor it kept open.
  first
    .submit_wait(Some(Duration::ZERO))
    .expect("turn of the first loop");
  assert_eq!(
    first.live_slot_cnt(),
    0,
    "the owning loop must release the queued slot"
  );
  assert!(
    !fd_names(held_fd, held_id),
    "the drained release must close the descriptor"
  );
  assert_eq!(
    second.live_slot_cnt(),
    1,
    "the other loop keeps its own socket"
  );
  drop(second_sock);
  assert_eq!(
    second.live_slot_cnt(),
    0,
    "a release outside a turn runs inline"
  );
}

/// A loop that goes away is the only one that could drain its queue.
#[test]
fn dropping_a_loop_purges_its_queued_release() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("loop");
  let sock = adopt_sock(&driver);
  let held_fd = sock.raw_fd();
  let held_id = file_id(held_fd);
  {
    let _hold = driver.inner_rc().borrow_mut();
    drop(sock);
  }
  // The queue still holds the descriptor, and only this loop could ever
  // release it, so dropping the loop must purge the entry and close it.
  assert!(
    fd_names(held_fd, held_id),
    "the queued release must keep the descriptor open"
  );
  drop(driver);
  assert!(
    !fd_names(held_fd, held_id),
    "a dropped loop must close the descriptors its queue kept open"
  );
}

/// Waker vtable whose only effect is to bump the counter it points at.
///
/// A shared `Arc<Wake>` is unavailable here: the workspace bans `Arc` and
/// atomics outside the cross-core crates, and this test parks on one thread.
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

/// Dropping a loop must wake every parked waiter instead of just dropping its
/// waker: only a wake drives the task to poll again, and that poll is what
/// observes the closed handle and its `EBADF`.
#[test]
fn dropping_a_loop_wakes_the_parked_waiters() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("loop");
  let sock = adopt_sock(&driver);
  let ready = sock.ready();
  let cnt = Cell::new(0usize);
  let waker = count_wake::waker_of(&cnt);
  let mut cx = Context::from_waker(&waker);
  assert!(
    ready.poll_read(&mut cx, READ_KERNEL_MASK).is_pending(),
    "an idle socket must park its reader"
  );
  drop(driver);
  assert_eq!(cnt.get(), 1, "the drop must wake the parked reader");
  match ready.poll_read(&mut cx, READ_KERNEL_MASK) {
    Poll::Ready(Err(err)) => assert_eq!(
      err.raw_os_error(),
      Some(libc::EBADF),
      "the woken task must observe the closed handle"
    ),
    _ => panic!("a woken waiter must fail on the dead loop"),
  }
}

#[test]
fn invalid_configuration_is_rejected() {
  use hio_trait::{ErrorKind, PollMode};

  let case_li = [
    DriverCfg::new().with_sq_cap(0),
    DriverCfg::new().with_cq_mult(0),
    DriverCfg::new().with_poll_mode(PollMode::BusyPoll { us: 0 }),
    DriverCfg::new().with_poll_mode(PollMode::SqPoll { idle_us: 0 }),
    DriverCfg::new()
      .with_poll_mode(PollMode::IoPoll)
      .with_napi(true),
  ];
  for cfg in case_li {
    let err = EpollPlatform::new_driver(&cfg)
      .err()
      .expect("a configuration the backend cannot honour must be rejected");
    assert_eq!(
      err.kind(),
      ErrorKind::InvalidInput,
      "wrong error for {cfg:?}: {err:?}"
    );
  }
}

#[test]
fn unsupported_poll_modes_fall_back_to_interrupt() {
  use hio_trait::{PollMode, SetupTier};

  let base = DriverCfg::new()
    .with_net_busy_poll_us(50)
    .with_setup_tier(SetupTier::Portable);
  let case_li = [
    base
      .with_poll_mode(PollMode::SqPoll { idle_us: 10 })
      .with_napi(true),
    base.with_poll_mode(PollMode::IoPoll),
  ];
  for cfg in case_li {
    let (driver, _wake) = EpollPlatform::new_driver(&cfg).expect("loop");
    let eff = driver.cfg();
    assert_eq!(eff.poll_mode, PollMode::Interrupt);
    assert!(!eff.napi);
  }
}

#[test]
fn supported_busy_poll_survives_normalization() {
  use hio_trait::PollMode;

  let cfg = DriverCfg::new()
    .with_poll_mode(PollMode::BusyPoll { us: 20 })
    .with_net_busy_poll_us(50);
  let (driver, _wake) = EpollPlatform::new_driver(&cfg).expect("loop");
  assert_eq!(driver.cfg().poll_mode, PollMode::BusyPoll { us: 20 });
}

#[test]
fn capability_reports_ktls_with_the_stream_feature() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("loop");
  assert_eq!(
    driver.cap().ktls,
    cfg!(all(feature = "tcp", feature = "ktls"))
  );
}

#[test]
fn a_polling_turn_leaves_the_awake_flag_alone() {
  use std::rc::{Rc, Weak};

  use hio_epoll::EpollWake;
  use hio_trait::{AuxDrain, RemoteWake};

  struct WakeOnce {
    wake: EpollWake,
    fired: Cell<bool>,
  }

  impl AuxDrain for WakeOnce {
    fn drain(&self) -> usize {
      if self.fired.replace(true) {
        return 0;
      }
      self.wake.wake().expect("wake");
      1
    }
  }

  let (driver, wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("loop");
  let hook = Rc::new(WakeOnce {
    wake: wake.clone(),
    fired: Cell::new(false),
  });
  driver.register_aux_drain(Rc::downgrade(&hook) as Weak<dyn AuxDrain>);

  let n = driver
    .submit_wait(Some(Duration::ZERO))
    .expect("a zero-timeout turn completes");
  assert_eq!(
    n, 0,
    "a polling turn must not consume the wake descriptor it never waited on"
  );
  assert!(
    driver.submit_wait(Some(Duration::from_millis(5))).is_ok(),
    "pending wake completes the next blocking wait"
  );
}

#[test]
fn peer_half_close_keeps_a_writer_parked() {
  use hio_reactor::{RD_EOF, SockReady, WR_READY};

  let ready = SockReady::detached(Domain::V4, SockType::Stream);
  ready.clear(WR_READY);
  let mut cx = Context::from_waker(Waker::noop());
  assert!(
    ready
      .poll_write(&mut cx, EpollDriver::WRITE_MASK)
      .is_pending()
  );
  let mut waker_li = Vec::new();
  ready.on_event(
    ReadyEvent {
      readable: false,
      writable: false,
      eof: true,
      err: false,
      hint: None,
    },
    EpollDriver::WRITE_MASK,
    &mut waker_li,
  );
  assert!(ready.has(RD_EOF), "the half-close was not cached");
  assert!(
    !ready.has(EpollDriver::WRITE_MASK),
    "a half-close satisfied a write"
  );
  assert!(waker_li.is_empty(), "a half-close woke a writer");
  assert!(
    ready
      .poll_write(&mut cx, EpollDriver::WRITE_MASK)
      .is_pending(),
    "the writer was unparked by a half-close"
  );
}

#[test]
fn clear_mask_keeps_half_close_and_drops_stale_error() {
  use hio_reactor::{RD_ASSUMED, RD_EOF, RD_ERR, RD_READY, SockReady, WR_READY};

  let ready = SockReady::detached(Domain::V4, SockType::Stream);
  let mut waker_li = Vec::new();
  ready.on_event(
    ReadyEvent {
      readable: true,
      writable: true,
      eof: true,
      err: true,
      hint: None,
    },
    EpollDriver::WRITE_MASK,
    &mut waker_li,
  );
  ready.clear(EpollDriver::CLEAR_READ);
  assert!(ready.has(WR_READY), "the write bit must stay");
  assert!(ready.has(RD_EOF), "the half-close must stay");
  assert!(
    !ready.has(RD_READY | RD_ASSUMED | RD_ERR),
    "a read retry must drop the read bits and the stale error"
  );
  ready.on_event(
    ReadyEvent {
      readable: true,
      writable: true,
      eof: true,
      err: true,
      hint: None,
    },
    EpollDriver::WRITE_MASK,
    &mut waker_li,
  );
  ready.clear(EpollDriver::CLEAR_WRITE);
  assert!(ready.has(RD_EOF), "the half-close must stay");
  assert!(
    !ready.has(WR_READY | RD_ERR),
    "a write retry must drop the write bit and the stale error"
  );
}

#[test]
fn foreign_park_operations_are_rejected() {
  use std::io;

  use hio_trait::NetDriver;

  let (owner, _owner_wake) =
    EpollPlatform::new_driver(&DriverCfg::new()).expect("create the owner driver");
  let (other, _other_wake) =
    EpollPlatform::new_driver(&DriverCfg::new()).expect("create the other driver");
  let unbound = owner
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open a socket");
  let sock = owner.sock_adopt(unbound).expect("adopt the socket");
  let (sock, err) = match other.suspend_sock(sock) {
    Ok(_) => panic!("a foreign suspend must be rejected"),
    Err(rejected) => rejected,
  };
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let sock = owner
    .resume_sock(sock)
    .expect("the owning loop still resumes the handle");
  let err = match other.resume_sock(sock) {
    Ok(_) => panic!("a foreign resume must be rejected"),
    Err(err) => err,
  };
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
}
