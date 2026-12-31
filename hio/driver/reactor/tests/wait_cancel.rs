//! Cancelling a readiness wait must remove its parked waker at once.
#![cfg(all(unix, feature = "tcp"))]
#![expect(
  clippy::disallowed_types,
  reason = "a counting test waker must be shared through an Arc, which is the only way to build a stable Waker identity"
)]

use std::{
  cell::RefCell,
  future::Future,
  net::TcpListener,
  os::fd::{FromRawFd, IntoRawFd, OwnedFd, RawFd},
  pin::pin,
  rc::{Rc, Weak},
  sync::Arc,
  task::{Context, Poll},
};

use hio_reactor::{
  RD_ASSUMED, RD_ERR, RD_READY, READ_KERNEL_MASK, ReactorHost, ReactorInner, ReadyEvent, Sock,
  SockReady, WR_READY,
  net::{UnboundSock, sock_adopt, wait_read},
  tcp::tcp_accept_unbound,
};
use hio_slab::ReadyKey;
use hio_test_support::CountWake;
use hio_trait::{Domain, IoResult, ReclaimHook, SockType};
use libc::{MSG_DONTWAIT, c_int};

/// Loop state of the stand-in host: the shared readiness table, nothing else.
struct MockInner {
  reactor: ReactorInner,
}

/// Minimal [`ReactorHost`] that registers handles without a kernel loop.
struct MockHost {
  inner: Rc<RefCell<MockInner>>,
}

impl ReactorHost for MockHost {
  type Inner = MockInner;

  fn inner_rc(&self) -> &Rc<RefCell<MockInner>> {
    &self.inner
  }

  fn register_sock(inner: &mut MockInner, _fd: RawFd, ready: &Rc<SockReady>) -> IoResult<ReadyKey> {
    Ok(inner.reactor.ready.register(Rc::downgrade(ready)))
  }

  fn unregister_sock(inner: &mut MockInner, key: ReadyKey, _fd: Option<RawFd>, _registered: bool) {
    inner.reactor.ready.unregister(key);
  }

  fn defer_unregister(_owner: &Weak<RefCell<MockInner>>, _key: ReadyKey, _fd: OwnedFd) {}

  fn set_write_interest(_inner: &mut MockInner, _key: ReadyKey, _fd: RawFd) -> IoResult<()> {
    Ok(())
  }

  fn defer_write_interest(_owner: &Weak<RefCell<MockInner>>, _key: ReadyKey) {}

  fn add_reclaim(_inner: &mut MockInner, _hook: Weak<dyn ReclaimHook>) {}

  const WRITE_MASK: u8 = WR_READY;
  const CLEAR_READ: u8 = RD_READY | RD_ASSUMED | RD_ERR;
  const CLEAR_READ_KERNEL: u8 = RD_READY | RD_ASSUMED | RD_ERR;
  const CLEAR_WRITE: u8 = WR_READY;
  #[cfg(target_os = "linux")]
  const SEND_FLAG: c_int = MSG_DONTWAIT | libc::MSG_NOSIGNAL;
  #[cfg(not(target_os = "linux"))]
  const SEND_FLAG: c_int = MSG_DONTWAIT;
  const RECV_FLAG: c_int = MSG_DONTWAIT;
}

/// Builds the mock loop.
fn new_host() -> MockHost {
  MockHost {
    inner: Rc::new(RefCell::new(MockInner {
      reactor: ReactorInner::new(),
    })),
  }
}

/// Binds an idle listener and adopts it into the mock loop.
fn idle_listener(host: &MockHost) -> Sock<MockHost> {
  let std_listener = TcpListener::bind("127.0.0.1:0").expect("bind an idle listener");
  std_listener
    .set_nonblocking(true)
    .expect("the listener must be non-blocking");
  let raw = std_listener.into_raw_fd();
  // SAFETY: `into_raw_fd` hands over the only owner of this live descriptor.
  let fd = unsafe { OwnedFd::from_raw_fd(raw) };
  sock_adopt(
    host,
    UnboundSock::from_raw(fd, Domain::V4, SockType::Stream),
  )
  .expect("the mock accepts every handle")
}

/// Sequential cancellations on an idle listener must release every waker.
#[test]
fn cancelled_accept_waits_release_their_wakers() {
  let host = new_host();
  let listener = idle_listener(&host);
  let count = Arc::new(CountWake::new());
  let waker = count.waker();
  let mut cx = Context::from_waker(&waker);
  for _ in 0..4096 {
    {
      let mut fut = pin!(tcp_accept_unbound(&host, &listener));
      assert!(
        fut.as_mut().poll(&mut cx).is_pending(),
        "an idle listener must park its accept"
      );
      assert_eq!(
        Arc::strong_count(&count),
        3,
        "the parked wait must hold one waker clone"
      );
    }
    assert_eq!(
      Arc::strong_count(&count),
      2,
      "cancelling the wait must release the parked waker"
    );
  }
}

/// One readiness event wakes both live readers and never the cancelled one.
#[test]
fn event_wakes_only_live_readers() {
  let host = new_host();
  let listener = idle_listener(&host);
  let ready = listener.ready();
  let first = Arc::new(CountWake::new());
  let second = Arc::new(CountWake::new());
  let cancelled = Arc::new(CountWake::new());
  let (w1, w2, w3) = (first.waker(), second.waker(), cancelled.waker());
  let (mut cx1, mut cx2, mut cx3) = (
    Context::from_waker(&w1),
    Context::from_waker(&w2),
    Context::from_waker(&w3),
  );
  let mut live1 = pin!(wait_read(&listener, READ_KERNEL_MASK));
  let mut live2 = pin!(wait_read(&listener, READ_KERNEL_MASK));
  assert!(live1.as_mut().poll(&mut cx1).is_pending());
  assert!(live2.as_mut().poll(&mut cx2).is_pending());
  {
    let mut cancelled_wait = pin!(wait_read(&listener, READ_KERNEL_MASK));
    assert!(cancelled_wait.as_mut().poll(&mut cx3).is_pending());
    assert_eq!(Arc::strong_count(&cancelled), 3);
  }
  assert_eq!(Arc::strong_count(&cancelled), 2);
  drop(w3);
  assert_eq!(
    Arc::strong_count(&cancelled),
    1,
    "the cancelled wait must hold no waker clone"
  );
  let mut out = Vec::new();
  ready.on_event(
    ReadyEvent {
      readable: true,
      writable: false,
      eof: false,
      err: false,
      hint: None,
    },
    MockHost::WRITE_MASK,
    &mut out,
  );
  assert_eq!(out.len(), 2, "only the two live readers may be released");
  for waker in out {
    waker.wake();
  }
  assert_eq!(first.cnt(), 1);
  assert_eq!(second.cnt(), 1);
  assert_eq!(cancelled.cnt(), 0, "a cancelled reader must not be woken");
}

/// Cancelling one wait must leave another wait of the same task able to fire.
#[test]
fn same_task_keeps_its_other_wait() {
  let host = new_host();
  let listener = idle_listener(&host);
  let ready = listener.ready();
  let count = Arc::new(CountWake::new());
  let waker = count.waker();
  let mut cx = Context::from_waker(&waker);
  let mut live = pin!(wait_read(&listener, READ_KERNEL_MASK));
  assert!(live.as_mut().poll(&mut cx).is_pending());
  {
    let mut cancelled = pin!(wait_read(&listener, READ_KERNEL_MASK));
    assert!(cancelled.as_mut().poll(&mut cx).is_pending());
  }
  let mut out = Vec::new();
  ready.on_event(
    ReadyEvent {
      readable: true,
      writable: false,
      eof: false,
      err: false,
      hint: None,
    },
    MockHost::WRITE_MASK,
    &mut out,
  );
  assert_eq!(
    out.len(),
    1,
    "the surviving wait of the task must keep its wake"
  );
  for waker in out {
    waker.wake();
  }
  assert_eq!(count.cnt(), 1, "the task wakes once for its live wait");
  match live.as_mut().poll(&mut cx) {
    Poll::Ready(Ok(_)) => {}
    _ => panic!("the surviving wait must observe the cached readiness"),
  }
}
