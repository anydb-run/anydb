//! Managed stream receive drops a stale end-of-stream bit on `EAGAIN`.
#![cfg(all(unix, feature = "tcp"))]

use std::{
  cell::RefCell,
  future::Future,
  io::Write,
  os::{
    fd::{OwnedFd, RawFd},
    unix::net::UnixStream,
  },
  pin::pin,
  rc::{Rc, Weak},
  task::{Context, Poll, Waker},
};

use hio_buf::{BufPool, ManagedBufPool, SizeClass};
use hio_reactor::{
  RD_ASSUMED, RD_EOF, RD_ERR, RD_READY, READ_KERNEL_MASK, ReactorHost, ReactorInner, ReadyEvent,
  Sock, SockReady, WR_READY,
  net::{UnboundSock, sock_adopt},
  tcp::tcp_recv_managed,
};
use hio_slab::ReadyKey;
use hio_trait::{Domain, IoResult, ReclaimHook, SockType};
use libc::{MSG_DONTWAIT, c_int};

/// Loop state of the stand-in host: the shared readiness table, nothing else.
struct MockInner {
  reactor: ReactorInner,
}

/// Minimal [`ReactorHost`] whose retry mask matches the Linux epoll backend.
///
/// `CLEAR_READ_KERNEL` deliberately keeps `RD_EOF`, so the test fails on the
/// old `clear` call and only passes when the receive drops the bit itself.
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

/// Adopts the read end of a connected non-blocking socket pair.
fn adopt(host: &MockHost, read: OwnedFd) -> Sock<MockHost> {
  sock_adopt(
    host,
    UnboundSock::from_raw(read, Domain::V4, SockType::Stream),
  )
  .expect("the mock accepts every handle")
}

/// Injects one kernel report and returns the wakers it released.
fn inject(ready: &SockReady, ev: ReadyEvent) -> Vec<Waker> {
  let mut waker_li = Vec::new();
  ready.on_event(ev, MockHost::WRITE_MASK, &mut waker_li);
  waker_li
}

/// An `EAGAIN` after a cached `RD_EOF` must drop the bit and park, then a
/// later readable report must resume the receive.
#[test]
fn stale_eof_is_cleared_on_eagain_and_receive_resumes() {
  let host = new_host();
  let (read, mut peer) = UnixStream::pair().expect("the test needs a socket pair");
  read
    .set_nonblocking(true)
    .expect("the read end must be non-blocking");
  let sock = adopt(&host, read.into());
  let ready = sock.ready();
  let pool = ManagedBufPool::try_new(BufPool::new(), 4, SizeClass::K1.block_size() as u32)
    .expect("a valid pool config");

  // A stale end-of-stream bit is cached even though the socket holds no byte.
  inject(
    ready,
    ReadyEvent {
      readable: false,
      writable: false,
      eof: true,
      err: false,
      hint: None,
    },
  );
  assert!(ready.has(RD_EOF), "the test must start with a cached EOF");

  let mut fut = pin!(tcp_recv_managed(&host, &sock, &pool));
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Pending => {}
    Poll::Ready(_) => panic!("an empty socket must park"),
  }
  assert!(
    !ready.has(RD_EOF),
    "the retry must drop the stale end-of-stream bit before parking"
  );
  assert!(
    !ready.has(READ_KERNEL_MASK),
    "no kernel read bit may remain to satisfy the next probe"
  );

  // The peer writes, the loop reports readable, and the receive completes.
  peer.write_all(b"hello").expect("the peer must be writable");
  let waker_li = inject(
    ready,
    ReadyEvent {
      readable: true,
      writable: false,
      eof: false,
      err: false,
      hint: Some(5),
    },
  );
  assert!(
    !waker_li.is_empty(),
    "the readable report must wake the parked reader"
  );
  drop(waker_li);
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(Ok(buf)) => {
      assert_eq!(buf.as_slice(), b"hello", "the parked read resumes");
      assert_eq!(buf.len(), 5);
    }
    Poll::Ready(Err(err)) => panic!("the readable report must resume the receive: {err}"),
    Poll::Pending => panic!("the readable report must wake the receive"),
  }
}
