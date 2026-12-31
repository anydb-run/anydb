//! Behaviour of the cross-core accept handoff route.
//!
//! One route keeps its consecutive accept failures across rounds, so a resource
//! shortage widens the backoff window instead of restarting it, a local accept
//! resets the sequence, and a permanent listener failure ends the route at once.

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  net::{Ipv4Addr, SocketAddr},
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{collections::VecDeque, rc::Rc};

use hio_exec::Executor;
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_tcp::{AcceptRoute, TcpListener, TcpSock};
use hio_trait::{
  BufResult, Cap, Clock, Domain, DriverCfg, ErrorKind, IoBuf, IoBufMut, IoDriver, IoError,
  IoResult, IoVecBuf, IoVecBufMut, NetDriver, Shutdown, SockCfg, SockType, TcpDriver,
};

/// Inclusive nanosecond bounds of the consecutive accept backoff windows.
const BACKOFF_WINDOW_NS: [(u64, u64); 3] = [
  (10_000_000, 20_000_000),
  (20_000_000, 40_000_000),
  (40_000_000, 80_000_000),
];

/// Mock backend that scripts accept failures and records every accept attempt.
struct SpyDriver {
  /// Backend serving every non-scripted operation.
  inner: Rc<MockDriver>,
  /// Failures handed out to the polled accept attempts, in order.
  err_li: RefCell<VecDeque<IoError>>,
  /// Timestamp of every created accept attempt.
  create_ns: RefCell<Vec<u64>>,
  /// Timestamp of every resolved accept attempt.
  ready_ns: RefCell<Vec<u64>>,
}

impl SpyDriver {
  /// Wraps `inner` with an empty failure script.
  fn new(inner: Rc<MockDriver>) -> Rc<Self> {
    Rc::new(Self {
      inner,
      err_li: RefCell::new(VecDeque::new()),
      create_ns: RefCell::new(Vec::new()),
      ready_ns: RefCell::new(Vec::new()),
    })
  }

  /// Schedules `kind_li` as the failures of the next accepts.
  fn fail(&self, kind_li: impl IntoIterator<Item = ErrorKind>) {
    self
      .err_li
      .borrow_mut()
      .extend(kind_li.into_iter().map(IoError::new));
  }

  /// Copies the timestamp of every created accept attempt so far.
  fn create_times(&self) -> Vec<u64> {
    self.create_ns.borrow().clone()
  }

  /// Copies the timestamp of every resolved accept attempt so far.
  fn ready_times(&self) -> Vec<u64> {
    self.ready_ns.borrow().clone()
  }
}

impl Clock for SpyDriver {
  fn now_ns(&self) -> u64 {
    self.inner.now_ns()
  }
}

impl IoDriver for SpyDriver {
  type Wake = <MockDriver as IoDriver>::Wake;

  const CAP: Cap = <MockDriver as IoDriver>::CAP;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn reclaim_idle(&self) {
    self.inner.reclaim_idle();
  }

  fn has_dirty_reclaim(&self) -> bool {
    self.inner.has_dirty_reclaim()
  }
}

impl NetDriver for SpyDriver {
  type UnboundSock = <MockDriver as NetDriver>::UnboundSock;
  type Sock = <MockDriver as NetDriver>::Sock;
  type BufPool = <MockDriver as NetDriver>::BufPool;
  type ManagedBuf = <MockDriver as NetDriver>::ManagedBuf;

  fn sock_open(&self, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<Self::UnboundSock> {
    self.inner.sock_open(domain, ty, cfg)
  }

  fn sock_adopt(&self, unbound: Self::UnboundSock) -> IoResult<Self::Sock> {
    self.inner.sock_adopt(unbound)
  }

  fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> IoResult<Self::BufPool> {
    self.inner.buf_pool_new(buf_cap, buf_len)
  }

  fn buf_acquire(&self, pool: &Self::BufPool) -> IoResult<Self::ManagedBuf> {
    self.inner.buf_acquire(pool)
  }

  fn sock_close<'a>(&'a self, sock: Self::Sock) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.sock_close(sock)
  }

  fn sock_drop(&self, sock: Self::Sock) {
    self.inner.sock_drop(sock);
  }
}

impl TcpDriver for SpyDriver {
  fn tcp_bind(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    self.inner.tcp_bind(sock, addr)
  }

  fn tcp_listen(&self, sock: &Self::Sock, backlog: i32) -> IoResult<()> {
    self.inner.tcp_listen(sock, backlog)
  }

  fn tcp_local_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    self.inner.tcp_local_addr(sock)
  }

  fn tcp_peer_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    self.inner.tcp_peer_addr(sock)
  }

  fn tcp_set_nodelay(&self, sock: &Self::Sock, nodelay: bool) -> IoResult<()> {
    self.inner.tcp_set_nodelay(sock, nodelay)
  }

  async fn tcp_accept_unbound(
    &self,
    listener: &Self::Sock,
  ) -> IoResult<(Self::UnboundSock, SocketAddr)> {
    self.create_ns.borrow_mut().push(self.now_ns());
    let mut inner = pin!(self.inner.tcp_accept_unbound(listener));
    // The scripted failure wins over a queued connection on every poll, so a
    // test may script a shortage while the loop already waits for a client.
    let res = poll_fn(|cx| {
      if let Some(err) = self.err_li.borrow_mut().pop_front() {
        return Poll::Ready(Err(err));
      }
      inner.as_mut().poll(cx)
    })
    .await;
    self.ready_ns.borrow_mut().push(self.now_ns());
    res
  }

  fn tcp_connect<'a>(
    &'a self,
    sock: &'a Self::Sock,
    addr: SocketAddr,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.tcp_connect(sock, addr)
  }

  fn tcp_connect_with<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    addr: SocketAddr,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_connect_with(sock, addr, buf)
  }

  fn tcp_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_recv(sock, buf)
  }

  fn tcp_recv_managed<'a>(
    &'a self,
    sock: &'a Self::Sock,
    pool: &'a Self::BufPool,
  ) -> impl Future<Output = IoResult<Self::ManagedBuf>> + use<'a> {
    self.inner.tcp_recv_managed(sock, pool)
  }

  fn tcp_recv_vec<'a, B: IoVecBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_recv_vec(sock, buf)
  }

  fn tcp_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_send(sock, buf)
  }

  fn tcp_send_zc<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_send_zc(sock, buf)
  }

  fn tcp_send_vec<'a, B: IoVecBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_send_vec(sock, buf)
  }

  fn tcp_shutdown<'a>(
    &'a self,
    sock: &'a Self::Sock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.tcp_shutdown(sock, how)
  }
}

#[test]
fn handoff_route_grows_consecutive_accept_failures_and_resets_after_success() {
  let (mock, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let spy = SpyDriver::new(mock);
  let core = NetCore::new(Rc::clone(&spy));
  let exec = Executor::with_driver_clock(Rc::clone(&spy));
  exec.block_on(async move {
    let listener = TcpListener::bind(core.clone(), (Ipv4Addr::LOCALHOST, 0)).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let mut routes = AcceptRoute::<SpyDriver>::plan(1);
    let mut route = routes.next().expect("single route");

    // Three consecutive resource shortages must keep widening the backoff.
    let _client = TcpSock::new_v4(core.clone())
      .connect(addr)
      .await
      .expect("first client");
    spy.fail([
      ErrorKind::WouldBlock,
      ErrorKind::OutOfMemory,
      ErrorKind::WouldBlock,
    ]);
    let accepted = route.accept(&listener, false).await.expect("looped accept");
    assert!(
      accepted.is_some(),
      "the looping route must adopt the queued client"
    );
    let created = spy.create_times();
    let ready = spy.ready_times();
    assert_eq!(created.len(), 4, "three failures and one accept attempt");
    assert_eq!(ready.len(), 4, "every accept attempt resolved");
    for (idx, (floor, ceil)) in BACKOFF_WINDOW_NS.iter().enumerate() {
      let delay = created[idx + 1].saturating_sub(ready[idx]);
      assert!(
        (*floor..=*ceil).contains(&delay),
        "accept backoff {} left its jitter window ({delay}ns)",
        idx + 1
      );
    }

    // A successful local accept resets the sequence to the first window.
    let _client = TcpSock::new_v4(core.clone())
      .connect(addr)
      .await
      .expect("second client");
    spy.fail([ErrorKind::WouldBlock]);
    let accepted = route
      .accept(&listener, false)
      .await
      .expect("accept after reset");
    assert!(
      accepted.is_some(),
      "the reset route must adopt the next client"
    );
    let created = spy.create_times();
    let ready = spy.ready_times();
    assert_eq!(
      created.len(),
      6,
      "one failure and one accept attempt after reset"
    );
    assert_eq!(ready.len(), 6, "every accept attempt resolved");
    let (first_floor, first_ceil) = BACKOFF_WINDOW_NS[0];
    let delay = created[5].saturating_sub(ready[4]);
    assert!(
      (first_floor..=first_ceil).contains(&delay),
      "a successful accept must restart the first window ({delay}ns)"
    );

    // A permanent listener failure ends the route without waiting out a window.
    spy.fail([ErrorKind::PermissionDenied]);
    let before = spy.now_ns();
    let Err(err) = route.accept(&listener, false).await else {
      panic!("a permanent accept failure must end the route");
    };
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    let fatal_delay = spy.now_ns().saturating_sub(before);
    assert!(
      fatal_delay < first_floor,
      "a permanent accept failure must not back off ({fatal_delay}ns)"
    );
  });
}

#[test]
fn handoff_route_takes_a_handoff_during_backoff_without_resetting_it() {
  let (mock, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let spy = SpyDriver::new(mock);
  let core = NetCore::new(Rc::clone(&spy));
  let exec = Executor::with_driver_clock(Rc::clone(&spy));
  exec.block_on(async move {
    let listener = TcpListener::bind(core.clone(), (Ipv4Addr::LOCALHOST, 0)).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let mut routes = AcceptRoute::<SpyDriver>::plan(2);
    let mut route0 = routes.next().expect("route 0");
    let mut route1 = routes.next().expect("route 1");

    // Route 0 adopts the first and the third client and hands the second one to route 1.
    let _client0 = TcpSock::new_v4(core.clone())
      .connect(addr)
      .await
      .expect("client 0");
    let _client1 = TcpSock::new_v4(core.clone())
      .connect(addr)
      .await
      .expect("client 1");
    let _client2 = TcpSock::new_v4(core.clone())
      .connect(addr)
      .await
      .expect("client 2");

    // Route 1 fails once and parks inside its first backoff window.
    spy.fail([ErrorKind::WouldBlock]);
    let mut cx = Context::from_waker(Waker::noop());
    let (_, handoff_delay) = {
      let mut backoff_accept = pin!(route1.accept(&listener, false));
      assert!(
        backoff_accept.as_mut().poll(&mut cx).is_pending(),
        "route 1 must park inside the first backoff"
      );
      let backoff_start = spy.create_times()[0];

      let local = route0
        .accept(&listener, false)
        .await
        .expect("route 0 local accept");
      assert!(local.is_some(), "route 0 must adopt its own client");
      let handed = route0
        .accept(&listener, false)
        .await
        .expect("route 0 handoff round");
      assert!(handed.is_some(), "route 0 must adopt the third client");

      // The handoff must reach route 1 before its backoff window expires.
      let Poll::Ready(Ok(Some((stream, _peer)))) = backoff_accept.as_mut().poll(&mut cx) else {
        panic!("route 1 must receive the handoff while backing off");
      };
      drop(stream);
      (backoff_start, spy.now_ns().saturating_sub(backoff_start))
    };
    assert!(
      handoff_delay < BACKOFF_WINDOW_NS[0].0,
      "a handoff must be received during the backoff ({handoff_delay}ns)"
    );

    // The handoff left the failure sequence intact, so the next failure uses
    // the second window instead of restarting at the first.
    let _client3 = TcpSock::new_v4(core.clone())
      .connect(addr)
      .await
      .expect("client 3");
    spy.fail([ErrorKind::OutOfMemory]);
    let accepted = route1
      .accept(&listener, false)
      .await
      .expect("route 1 local accept");
    assert!(
      accepted.is_some(),
      "route 1 must adopt the queued client after the handoff"
    );
    let created = spy.create_times();
    let ready = spy.ready_times();
    assert_eq!(
      created.len(),
      6,
      "one failure and one accept attempt after the handoff"
    );
    assert_eq!(ready.len(), 6, "every accept attempt resolved");
    let (second_floor, second_ceil) = BACKOFF_WINDOW_NS[1];
    let delay = created[5].saturating_sub(ready[4]);
    assert!(
      (second_floor..=second_ceil).contains(&delay),
      "a received handoff must not reset the backoff sequence ({delay}ns)"
    );
  });
}
