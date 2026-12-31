//! Regression tests for RL2_08: SMTP accept retry backoff and O(1) executor
//! scheduling without O(N) idle-connection polling.

#![cfg(feature = "recv")]

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  net::SocketAddr,
  pin::{Pin, pin},
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
  time::Duration,
};
use std::{collections::VecDeque, rc::Rc};

use hio_buf::{BufPool, LocalBufMut, WriteRentExt};
use hio_exec::{Executor, spawn_local, yield_now};
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_smtp::{
  DeliverReply, EnvelopeVerdict, InboundMeta, RouteDecision, SmtpDeliverSpi, SmtpError,
  SmtpRouteSpi, SmtpServer, SmtpServerCfg, parse_reply_code,
};
use hio_sync::AbortSource;
use hio_tcp::{TcpListener, TcpStream};
use hio_trait::{
  AsyncReadRent, BufResult, Cap, Domain, DriverCfg, ErrorKind, IoBuf, IoBufMut, IoDriver, IoError,
  IoResult, IoVecBuf, IoVecBufMut, NetDriver, Shutdown, SockCfg, SockType, TcpDriver,
};

/// Inclusive nanosecond bounds of the consecutive accept backoff windows.
const BACKOFF_WINDOW_NS: [(u64, u64); 3] = [
  (10_000_000, 20_000_000),
  (20_000_000, 40_000_000),
  (40_000_000, 80_000_000),
];

struct TrackWake {
  fired: Cell<bool>,
  inner: Waker,
}

fn make_tracked_waker(state: &Rc<TrackWake>) -> Waker {
  unsafe fn clone_waker(ptr: *const ()) -> RawWaker {
    // SAFETY: `ptr` was produced by `Rc::into_raw` and remains valid until `drop_waker`.
    unsafe { Rc::increment_strong_count(ptr.cast::<TrackWake>()) };
    RawWaker::new(ptr, &VTABLE)
  }
  unsafe fn wake_waker(ptr: *const ()) {
    // SAFETY: `ptr` holds one strong reference owned by this `RawWaker`.
    let rc = unsafe { Rc::from_raw(ptr.cast::<TrackWake>()) };
    rc.fired.set(true);
    rc.inner.wake_by_ref();
  }
  unsafe fn wake_by_ref_waker(ptr: *const ()) {
    // SAFETY: `ptr` points to a live `TrackWake` whose refcount stays >= 1 during this call.
    let state = unsafe { &*ptr.cast::<TrackWake>() };
    state.fired.set(true);
    state.inner.wake_by_ref();
  }
  unsafe fn drop_waker(ptr: *const ()) {
    // SAFETY: `ptr` was produced by `Rc::into_raw` (or `increment_strong_count`).
    unsafe { drop(Rc::from_raw(ptr.cast::<TrackWake>())) };
  }
  static VTABLE: RawWakerVTable =
    RawWakerVTable::new(clone_waker, wake_waker, wake_by_ref_waker, drop_waker);
  let ptr = Rc::into_raw(Rc::clone(state)).cast::<()>();
  // SAFETY: `VTABLE` upholds every `RawWakerVTable` invariant for single-core `Rc<TrackWake>`.
  unsafe { Waker::from_raw(RawWaker::new(ptr, &VTABLE)) }
}

#[derive(Clone)]
struct CountingDriver {
  inner: Rc<MockDriver>,
  track_idle: Rc<Cell<bool>>,
  unwoken_idle_polls: Rc<Cell<usize>>,
  parked_cnt: Rc<Cell<usize>>,
  /// Failures handed out to the polled accept attempts, in order.
  accept_err_li: Rc<RefCell<VecDeque<IoError>>>,
  /// Timestamp of every created accept attempt.
  accept_create_ns: Rc<RefCell<Vec<u64>>>,
  /// Timestamp of every resolved accept attempt.
  accept_ready_ns: Rc<RefCell<Vec<u64>>>,
}

impl CountingDriver {
  /// Schedules `kind_li` as the failures of the next polled accepts.
  fn fail(&self, kind_li: impl IntoIterator<Item = ErrorKind>) {
    self
      .accept_err_li
      .borrow_mut()
      .extend(kind_li.into_iter().map(IoError::new));
  }
}

struct CountingReadable<'a, F> {
  fut: Pin<Box<F>>,
  is_idle_fut: bool,
  counted_park: bool,
  wake_state: Option<(Rc<TrackWake>, Waker)>,
  track_idle: &'a Cell<bool>,
  unwoken_idle_polls: &'a Cell<usize>,
  parked_cnt: &'a Cell<usize>,
}

impl<F: Future<Output = IoResult<()>>> Future for CountingReadable<'_, F> {
  type Output = IoResult<()>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if self.is_idle_fut && self.track_idle.get() {
      let unwoken = self
        .wake_state
        .as_ref()
        .is_some_and(|(state, _)| !state.fired.replace(false));
      if unwoken {
        self
          .unwoken_idle_polls
          .set(self.unwoken_idle_polls.get() + 1);
      }
    }
    let recreate = self
      .wake_state
      .as_ref()
      .is_none_or(|(state, _)| !state.inner.will_wake(cx.waker()));
    if recreate {
      let state = Rc::new(TrackWake {
        fired: Cell::new(false),
        inner: cx.waker().clone(),
      });
      let waker = make_tracked_waker(&state);
      self.wake_state = Some((state, waker));
    }
    let waker = self
      .wake_state
      .as_ref()
      .map(|(_, w)| w.clone())
      .expect("wake state initialized");
    let mut sub_cx = Context::from_waker(&waker);
    let out = self.fut.as_mut().poll(&mut sub_cx);
    if out.is_pending() && !self.counted_park {
      self.counted_park = true;
      self.parked_cnt.set(self.parked_cnt.get() + 1);
    }
    out
  }
}

impl IoDriver for CountingDriver {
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

impl NetDriver for CountingDriver {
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

impl TcpDriver for CountingDriver {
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

  fn tcp_accept_unbound<'a>(
    &'a self,
    listener: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<(Self::UnboundSock, SocketAddr)>> + use<'a> {
    async move {
      self.accept_create_ns.borrow_mut().push(self.inner.now_ns());
      let mut inner = pin!(self.inner.tcp_accept_unbound(listener));
      let res = poll_fn(|cx| {
        if let Some(err) = self.accept_err_li.borrow_mut().pop_front() {
          return Poll::Ready(Err(err));
        }
        inner.as_mut().poll(cx)
      })
      .await;
      self.accept_ready_ns.borrow_mut().push(self.inner.now_ns());
      res
    }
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

  fn tcp_readable<'a>(
    &'a self,
    sock: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let is_idle_fut = !self.track_idle.get();
    CountingReadable {
      fut: Box::pin(self.inner.tcp_readable(sock)),
      is_idle_fut,
      counted_park: false,
      wake_state: None,
      track_idle: &self.track_idle,
      unwoken_idle_polls: &self.unwoken_idle_polls,
      parked_cnt: &self.parked_cnt,
    }
  }
}

struct NoopRoute;

impl SmtpRouteSpi for NoopRoute {
  type RouteCtx = ();
  type Err = &'static str;

  async fn check_mail_from(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _sender: &str,
  ) -> Result<EnvelopeVerdict, Self::Err> {
    Ok(EnvelopeVerdict::Accept)
  }

  async fn check_rcpt_to(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _sender: &str,
    _rcpt: &str,
  ) -> Result<RouteDecision<Self::RouteCtx>, Self::Err> {
    Ok(RouteDecision::Accept(()))
  }
}

struct NoopDeliver;

impl SmtpDeliverSpi for NoopDeliver {
  type Tx = ();
  type Err = &'static str;
  type RouteCtx = ();
  type Principal = ();

  async fn begin_inbound(
    &self,
    _meta: &InboundMeta<Self::RouteCtx>,
  ) -> Result<Self::Tx, Self::Err> {
    Ok(())
  }

  async fn begin_submit(
    &self,
    _meta: &hio_smtp::SubmitMeta<Self::Principal>,
  ) -> Result<Self::Tx, Self::Err> {
    Ok(())
  }

  async fn write_chunk(&self, _tx: &mut Self::Tx, _chunk: &[u8]) -> Result<(), Self::Err> {
    Ok(())
  }

  async fn commit(&self, _tx: Self::Tx) -> Result<DeliverReply, Self::Err> {
    Ok(DeliverReply::queued("ok"))
  }

  async fn abort(&self, _tx: Self::Tx) {}
}

async fn read_reply<D: TcpDriver>(tcp: &mut TcpStream<D>, buf: &mut Vec<u8>) -> Option<u16> {
  loop {
    if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
      let line = String::from_utf8(buf[..=pos].to_vec()).expect("utf8");
      buf.drain(..=pos);
      let (code, more, _) = parse_reply_code(&line)?;
      if !more {
        return Some(code);
      }
      continue;
    }
    let rx = LocalBufMut::with_cap(1024);
    let (res, out) = tcp.read(rx).await;
    let n = res.ok()?;
    if n == 0 {
      return None;
    }
    buf.extend_from_slice(&out.as_slice()[..n]);
  }
}

async fn write_raw<D: TcpDriver>(tcp: &mut TcpStream<D>, data: &[u8]) {
  let mut tx = LocalBufMut::with_cap(data.len().max(1));
  tx.put_slice(data);
  tcp.write_all(tx.freeze()).await.0.expect("write");
}

#[test]
fn rl2_08_transient_accept_err_keeps_serving_and_fatal_err_stops() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(Box::pin(async {
    let core = NetCore::new(Rc::clone(&driver));
    let pool: Rc<BufPool> = core.shared_pool();
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("mx.retry.test"),
      pool,
    ));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      srv
        .serve_inbound_listener(listener, Rc::new(NoopRoute), Rc::new(NoopDeliver), &token)
        .await
    });

    // Transient ConnectionAborted and OutOfMemory must NOT terminate the SMTP listener.
    driver.inject_accept_err(ErrorKind::ConnectionAborted);
    driver.inject_accept_err(ErrorKind::OutOfMemory);
    let mut cli = TcpStream::connect(core, addr)
      .await
      .expect("connect after transient errs");
    let mut buf = Vec::new();
    assert_eq!(read_reply(&mut cli, &mut buf).await, Some(220));
    write_raw(&mut cli, b"QUIT\r\n").await;
    assert_eq!(read_reply(&mut cli, &mut buf).await, Some(221));

    // Fatal accept error must propagate SmtpError::Io with original ErrorKind.
    driver.inject_accept_err(ErrorKind::PermissionDenied);
    let err = srv_task
      .await
      .expect("srv task")
      .expect_err("fatal accept error must end listener");
    match err {
      SmtpError::Io(io_err) => assert_eq!(io_err.kind(), ErrorKind::PermissionDenied),
      other => panic!("expected SmtpError::Io(PermissionDenied), got {other:?}"),
    }
    abort.abort();
  }));

  // Stop signal must interrupt the accept backoff without waiting out the window.
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(Box::pin(async {
    let core = NetCore::new(Rc::clone(&driver));
    let pool = core.shared_pool();
    let listener = TcpListener::bind(core, "127.0.0.1:0").expect("bind");
    let srv = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("mx.backoff.test"),
      pool,
    ));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      srv
        .serve_inbound_listener(listener, Rc::new(NoopRoute), Rc::new(NoopDeliver), &token)
        .await
    });
    yield_now().await;
    driver.inject_accept_err(ErrorKind::OutOfMemory);
    let start_ns = driver.now_ns();
    while driver.now_ns() < start_ns + 2_000_000 {
      yield_now().await;
    }
    abort.abort();
    srv_task.await.expect("srv task").expect("shutdown cleanly");
    assert!(
      driver.now_ns() - start_ns < 10_000_000,
      "stop signal waited out the full accept backoff"
    );
  }));
}

#[test]
fn rl2_08_accept_backoff_keeps_consecutive_failures_and_resets() {
  let (mock, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let track_idle = Rc::new(Cell::new(false));
  let unwoken_idle_polls = Rc::new(Cell::new(0usize));
  let parked_cnt = Rc::new(Cell::new(0usize));
  let driver = Rc::new(CountingDriver {
    inner: Rc::clone(&mock),
    track_idle,
    unwoken_idle_polls,
    parked_cnt,
    accept_err_li: Rc::new(RefCell::new(VecDeque::new())),
    accept_create_ns: Rc::new(RefCell::new(Vec::new())),
    accept_ready_ns: Rc::new(RefCell::new(Vec::new())),
  });
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(Box::pin(async move {
    let core = NetCore::new(Rc::clone(&driver));
    let pool = core.shared_pool();
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("mx.backoff.test"),
      pool,
    ));
    let abort = AbortSource::new();
    let token = abort.token();
    // Three consecutive resource shortages must widen the accept backoff.
    driver.fail([
      ErrorKind::OutOfMemory,
      ErrorKind::OutOfMemory,
      ErrorKind::OutOfMemory,
    ]);
    let srv_task = spawn_local(async move {
      srv
        .serve_inbound_listener(listener, Rc::new(NoopRoute), Rc::new(NoopDeliver), &token)
        .await
    });

    let mut cli = TcpStream::connect(core.clone(), addr)
      .await
      .expect("first client");
    let mut buf = Vec::new();
    assert_eq!(read_reply(&mut cli, &mut buf).await, Some(220));
    write_raw(&mut cli, b"QUIT\r\n").await;
    assert_eq!(read_reply(&mut cli, &mut buf).await, Some(221));

    let created = driver.accept_create_ns.borrow().clone();
    let ready = driver.accept_ready_ns.borrow().clone();
    assert!(created.len() >= 4, "three failures and one accept attempt");
    assert!(ready.len() >= 4, "every failed accept attempt resolved");
    for (idx, (floor, ceil)) in BACKOFF_WINDOW_NS.iter().enumerate() {
      let delay = created[idx + 1].saturating_sub(ready[idx]);
      assert!(
        (*floor..=*ceil).contains(&delay),
        "accept backoff {} left its jitter window ({delay}ns)",
        idx + 1
      );
    }

    // A successful accept resets the listener back to the first window.
    driver.fail([ErrorKind::OutOfMemory]);
    let mut cli = TcpStream::connect(core.clone(), addr)
      .await
      .expect("second client");
    let mut buf = Vec::new();
    assert_eq!(read_reply(&mut cli, &mut buf).await, Some(220));
    write_raw(&mut cli, b"QUIT\r\n").await;
    assert_eq!(read_reply(&mut cli, &mut buf).await, Some(221));

    let created = driver.accept_create_ns.borrow().clone();
    let ready = driver.accept_ready_ns.borrow().clone();
    assert!(
      created.len() >= 6 && ready.len() >= 6,
      "one failure and one accept attempt after the reset"
    );
    let (first_floor, first_ceil) = BACKOFF_WINDOW_NS[0];
    let delay = created[5].saturating_sub(ready[4]);
    assert!(
      (first_floor..=first_ceil).contains(&delay),
      "a successful accept must restart the first window ({delay}ns)"
    );

    // A permanent listener failure ends the loop without another accept attempt.
    driver.fail([ErrorKind::PermissionDenied]);
    let attempt_before_fatal = driver.accept_create_ns.borrow().len();
    let mut cli = TcpStream::connect(core.clone(), addr)
      .await
      .expect("third client");
    let err = srv_task
      .await
      .expect("srv task")
      .expect_err("fatal accept error must end the listener");
    match err {
      SmtpError::Io(io_err) => assert_eq!(io_err.kind(), ErrorKind::PermissionDenied),
      other => panic!("expected SmtpError::Io(PermissionDenied), got {other:?}"),
    }
    assert_eq!(
      driver.accept_create_ns.borrow().len(),
      attempt_before_fatal,
      "a permanent accept failure must not retry"
    );
    drop(cli);
    abort.abort();
  }));
}

#[test]
fn rl2_08_thousand_idle_connections_cause_zero_redundant_idle_polls() {
  let (mock, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&mock));
  exec.block_on(Box::pin(async {
    let track_idle = Rc::new(Cell::new(false));
    let unwoken_idle_polls = Rc::new(Cell::new(0usize));
    let parked_cnt = Rc::new(Cell::new(0usize));
    let driver = Rc::new(CountingDriver {
      inner: Rc::clone(&mock),
      track_idle: Rc::clone(&track_idle),
      unwoken_idle_polls: Rc::clone(&unwoken_idle_polls),
      parked_cnt: Rc::clone(&parked_cnt),
      accept_err_li: Rc::new(RefCell::new(VecDeque::new())),
      accept_create_ns: Rc::new(RefCell::new(Vec::new())),
      accept_ready_ns: Rc::new(RefCell::new(Vec::new())),
    });
    let core = NetCore::new(driver);
    let pool = core.shared_pool();
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let mut cfg = SmtpServerCfg::inbound("mx.scale.test");
    cfg.max_conn = 2048;
    cfg.max_conn_per_ip = 2048;
    cfg.io_timeout = Duration::from_secs(30);
    cfg.session_timeout = Duration::from_secs(60);
    let srv = Rc::new(SmtpServer::plaintext(cfg, pool));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      srv
        .serve_inbound_listener(listener, Rc::new(NoopRoute), Rc::new(NoopDeliver), &token)
        .await
    });

    // Establish 1,000 concurrent idle SMTP connections and read their 220 greetings.
    let mut idle_clients = Vec::with_capacity(1000);
    for _ in 0..1000 {
      let mut cli = TcpStream::connect(core.clone(), addr)
        .await
        .expect("connect idle");
      let mut buf = Vec::new();
      assert_eq!(read_reply(&mut cli, &mut buf).await, Some(220));
      idle_clients.push(cli);
    }
    // Let all 1,000 server tasks park in `tcp_readable`.
    while parked_cnt.get() < 1000 {
      yield_now().await;
    }

    // Arm tracking AFTER all 1,000 connections are parked in `tcp_readable`.
    unwoken_idle_polls.set(0);
    track_idle.set(true);

    // Trigger accept-loop wakeups AND accept client #1001 running full EHLO + QUIT.
    // With O(1) executor scheduling, zero parked idle connection tasks receive
    // un-woken O(N) polls from accept-loop activity (`0` vs `>= 1000`).
    mock.inject_accept_err(ErrorKind::ConnectionAborted);
    let mut active = TcpStream::connect(core, addr)
      .await
      .expect("connect active");
    let mut buf = Vec::new();
    assert_eq!(read_reply(&mut active, &mut buf).await, Some(220));
    write_raw(&mut active, b"EHLO active.test\r\n").await;
    assert_eq!(read_reply(&mut active, &mut buf).await, Some(250));
    write_raw(&mut active, b"QUIT\r\n").await;
    assert_eq!(read_reply(&mut active, &mut buf).await, Some(221));

    assert_eq!(
      unwoken_idle_polls.get(),
      0,
      "idle connections were redundantly polled {} times without being woken",
      unwoken_idle_polls.get()
    );

    abort.abort();
    srv_task.await.expect("srv task").expect("shutdown");
    drop(idle_clients);
  }));
}
