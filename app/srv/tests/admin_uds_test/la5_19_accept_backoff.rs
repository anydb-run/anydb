//! Admin UDS accept backoff keeps consecutive failures and resets after success (`LA5_19`).

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
  time::Duration,
};
use std::{collections::VecDeque, path::Path, rc::Rc};

use anydb_srv::server::admin_uds::accept_uds_step;
use hio::mock::MockDriver;
use hio_exec::Executor;
use hio_net::{AcceptBackoff, NetCore};
use hio_trait::{
  BufResult, Cap, Clock, Domain, DriverCfg, ErrorKind, IoBuf, IoBufMut, IoDriver, IoError,
  IoResult, NetDriver, PathView, Shutdown, SockCfg, SockType, UdsDriver,
};
use hio_uds::{UnixListener, UnixStream};

/// Inclusive nanosecond bounds of the consecutive accept backoff windows.
const BACKOFF_WINDOW_NS: [(u64, u64); 3] = [
  (10_000_000, 20_000_000),
  (20_000_000, 40_000_000),
  (40_000_000, 80_000_000),
];

/// Socket path served by the in-memory mock; no file is created.
const ADMIN_UDS_PATH: &str = "/tmp/anydb_admin_uds_backoff.sock";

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

  /// Schedules `kind_li` as the failures of the next polled accepts.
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

impl UdsDriver for SpyDriver {
  fn uds_bind(&self, path: PathView<'_>) -> IoResult<Self::Sock> {
    self.inner.uds_bind(path)
  }

  fn uds_listen(&self, sock: &Self::Sock, backlog: i32) -> IoResult<()> {
    self.inner.uds_listen(sock, backlog)
  }

  async fn uds_accept_unbound(&self, listener: &Self::Sock) -> IoResult<Self::UnboundSock> {
    self.create_ns.borrow_mut().push(self.now_ns());
    let mut inner = pin!(self.inner.uds_accept_unbound(listener));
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

  fn uds_connect<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Self::Sock>> + use<'a, 'b> {
    self.inner.uds_connect(path)
  }

  fn uds_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.uds_recv(sock, buf)
  }

  fn uds_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.uds_send(sock, buf)
  }

  fn uds_shutdown<'a>(
    &'a self,
    sock: &'a Self::Sock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.uds_shutdown(sock, how)
  }
}

#[test]
fn accept_uds_step_keeps_consecutive_failures_and_resets_after_success() {
  let (mock, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let spy = SpyDriver::new(mock);
  let core = NetCore::new(Rc::clone(&spy));
  let executor = Executor::with_driver_clock(Rc::clone(&spy));
  executor.block_on(async move {
    let path = Path::new(ADMIN_UDS_PATH);
    let listener = UnixListener::bind(core.clone(), path).expect("bind listener");
    let accept_backoff = AcceptBackoff::new();

    // Three consecutive resource shortages keep widening the backoff.
    let _client = UnixStream::connect(core.clone(), path)
      .await
      .expect("first client");
    spy.fail([
      ErrorKind::WouldBlock,
      ErrorKind::OutOfMemory,
      ErrorKind::WouldBlock,
    ]);
    accept_uds_step(&listener, &accept_backoff)
      .await
      .expect("looping accept");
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

    // A successful accept resets the sequence to the first window.
    let _client = UnixStream::connect(core.clone(), path)
      .await
      .expect("second client");
    spy.fail([ErrorKind::WouldBlock]);
    accept_uds_step(&listener, &accept_backoff)
      .await
      .expect("accept after reset");
    assert_eq!(
      accept_backoff.attempt(),
      0,
      "a successful accept must reset the sequence"
    );
    let created = spy.create_times();
    let ready = spy.ready_times();
    assert_eq!(created.len(), 6, "one failure and one accept after reset");
    assert_eq!(ready.len(), 6, "every accept attempt resolved");
    let (first_floor, first_ceil) = BACKOFF_WINDOW_NS[0];
    let delay = created[5].saturating_sub(ready[4]);
    assert!(
      (first_floor..=first_ceil).contains(&delay),
      "a successful accept must restart the first window ({delay}ns)"
    );

    // A permanent failure ends the step without waiting out a window.
    spy.fail([ErrorKind::PermissionDenied]);
    let before = spy.now_ns();
    let err = match accept_uds_step(&listener, &accept_backoff).await {
      Ok(_) => panic!("a permanent accept failure must end the step"),
      Err(err) => err,
    };
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    let fatal_delay = spy.now_ns().saturating_sub(before);
    assert!(
      fatal_delay < first_floor,
      "a permanent accept failure must not back off ({fatal_delay}ns)"
    );
  });
}
