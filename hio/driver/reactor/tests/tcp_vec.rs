//! Scatter/gather stream calls reject tables wider than the kernel cap.

#![cfg(all(unix, feature = "tcp"))]

use std::{
  cell::RefCell,
  future::Future,
  os::fd::{OwnedFd, RawFd},
  pin::pin,
  rc::{Rc, Weak},
  task::{Context, Poll, Waker},
};

use hio_posix::MAX_IOV_CNT;
use hio_reactor::{
  ReactorHost, ReactorInner, Sock, SockReady, WR_READY,
  net::{sock_adopt, sock_open},
  tcp::{StreamVecHost, tcp_recv_vec, tcp_send_vec},
};
use hio_slab::ReadyKey;
use hio_trait::{Domain, ErrorKind, IoResult, IoSliceRaw, ReclaimHook, SockCfg, SockType};
use libc::{MSG_DONTWAIT, c_int};

/// Loop state of the stand-in host: the shared readiness table, nothing else.
struct MockInner {
  reactor: ReactorInner,
}

/// Minimal [`ReactorHost`] that registers handles in a bare [`ReactorInner`].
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
  const CLEAR_READ: u8 = 0;
  const CLEAR_READ_KERNEL: u8 = 0;
  const CLEAR_WRITE: u8 = 0;
  #[cfg(target_os = "linux")]
  const SEND_FLAG: c_int = MSG_DONTWAIT | libc::MSG_NOSIGNAL;
  #[cfg(not(target_os = "linux"))]
  const SEND_FLAG: c_int = MSG_DONTWAIT;
  const RECV_FLAG: c_int = MSG_DONTWAIT;
}

impl StreamVecHost for MockHost {
  fn send_vec(fd: RawFd, iov: &[IoSliceRaw]) -> isize {
    // SAFETY: `iov` names as many entries as its length, each pointing at
    // readable storage the caller keeps alive for the whole call, and `fd` is a
    // live connected socket.
    unsafe { libc::writev(fd, iov.as_ptr().cast(), iov.len() as c_int) as isize }
  }
}

/// Builds the mock loop.
fn new_host() -> MockHost {
  MockHost {
    inner: Rc::new(RefCell::new(MockInner {
      reactor: ReactorInner::new(),
    })),
  }
}

/// Adopts one unconnected stream socket of the mock loop.
fn adopt(host: &MockHost) -> Sock<MockHost> {
  let unbound =
    sock_open(Domain::V4, SockType::Stream, &SockCfg::new()).expect("the test needs a socket");
  sock_adopt(host, unbound).expect("the mock accepts every handle")
}

/// Polls a future that must resolve before it ever waits.
fn run<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  match fut.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("the cap guard must resolve without waiting"),
  }
}

/// A table wider than `IOV_MAX` is rejected before any allocation or syscall.
#[test]
fn a_vector_wider_than_the_kernel_cap_is_rejected() {
  let host = new_host();
  let sock = adopt(&host);
  let seg_cnt = MAX_IOV_CNT + 1;

  let buf = vec![Vec::<u8>::new(); seg_cnt];
  let (res, buf) = run(tcp_recv_vec(&host, &sock, buf));
  assert_eq!(
    res
      .expect_err("an oversized receive table must fail")
      .kind(),
    ErrorKind::InvalidInput
  );
  assert_eq!(buf.len(), seg_cnt, "the buffer comes back intact");

  let buf = vec![Vec::<u8>::new(); seg_cnt];
  let (res, buf) = run(tcp_send_vec(&host, &sock, buf));
  assert_eq!(
    res.expect_err("an oversized send table must fail").kind(),
    ErrorKind::InvalidInput
  );
  assert_eq!(buf.len(), seg_cnt, "the buffer comes back intact");
}
