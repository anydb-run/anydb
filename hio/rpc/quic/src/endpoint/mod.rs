//! Single-core endpoint: UDP batch receive, async `connect`/`accept`/`run`
//! loop, and connection lifecycle entry points.

pub mod demux;
pub mod flush;
pub mod inner;
pub mod set;
pub mod timer;
pub mod wake;

use std::{
  cell::RefCell,
  collections::VecDeque,
  net::SocketAddr,
  pin::pin,
  rc::Rc,
  time::{Duration, Instant},
};

pub(crate) use flush::recycle_buf;
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, now_instant, select, sleep};
use hio_net::NetCore;
use hio_signal::ShutdownFlag;
use hio_sync::AbortToken;
use hio_trait::UdpDriver;
use hio_udp::{BATCH_CAP, UdpRecvBatch, UdpSock};
pub use inner::Inner;
use inner::PENDING_QUEUE_CAP;
pub use wake::ConnNotify;

use crate::{
  config::{ClientCfg, ServerCfg, deadline_after},
  error::{Error, Result, code},
  handle::QuicConn,
};

/// Drops an undelivered client connection if [`Endpoint::connect`] is cancelled mid-handshake.
struct ConnectGuard<'a> {
  inner: &'a RefCell<Inner>,
  id: u64,
  armed: bool,
}

impl Drop for ConnectGuard<'_> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let now = now_instant();
    let mut inner = self.inner.borrow_mut();
    let mut need_sched = false;
    if let Some(entry) = inner.conn.get_mut(&self.id)
      && entry.conn.is_open()
    {
      entry
        .conn
        .close_app(code::NO_ERROR, b"connect cancelled", now);
      entry.notify.bump();
      need_sched = true;
    }
    if need_sched {
      inner.schedule(self.id, now);
      inner.notify.bump();
    }
  }
}

/// Consecutive receive failures before the endpoint gives up.
const RECV_FAIL_MAX: u32 = 10;

/// Initial backoff after a receive failure.
const RECV_BACKOFF_MIN: Duration = Duration::from_millis(1);

/// Longest backoff after repeated receive failures.
const RECV_BACKOFF_MAX: Duration = Duration::from_millis(64);

/// One thread-per-core QUIC endpoint.
pub struct Endpoint<D: UdpDriver> {
  /// Bound datagram socket.
  pub(super) sock: UdpSock<D>,
  /// Protocol state shared with handles.
  pub(super) inner: Rc<RefCell<Inner>>,
}

#[derive(Clone, Copy)]
enum StopSignal<'a> {
  Flag(&'a ShutdownFlag),
  Abort(&'a AbortToken),
}

impl StopSignal<'_> {
  #[inline]
  fn is_hit(self) -> bool {
    match self {
      Self::Flag(flag) => flag.hit(),
      Self::Abort(abort) => abort.is_aborted(),
    }
  }

  async fn wait(self) {
    match self {
      Self::Flag(flag) => flag.wait().await,
      Self::Abort(abort) => abort.aborted().await,
    }
  }
}

impl<D: UdpDriver> Endpoint<D> {
  /// Creates a server endpoint that accepts new connections.
  pub fn server(sock: UdpSock<D>, cfg: ServerCfg) -> Result<Self> {
    Ok(Self {
      sock,
      inner: Inner::new(cfg.cfg.clone(), None, Some(cfg))?,
    })
  }

  /// Creates a client endpoint that only dials out.
  pub fn client(sock: UdpSock<D>, cfg: ClientCfg) -> Result<Self> {
    Ok(Self {
      sock,
      inner: Inner::new(cfg.cfg.clone(), Some(cfg), None)?,
    })
  }

  /// Binds a datagram socket on `addr` using `core` and creates a server endpoint.
  pub fn bind_server(core: NetCore<D>, addr: SocketAddr, cfg: ServerCfg) -> Result<Self> {
    let sock = UdpSock::bind(core, addr)?;
    Self::server(sock, cfg)
  }

  /// Binds a datagram socket on `addr` using `core` and creates a client endpoint.
  pub fn bind_client(core: NetCore<D>, addr: SocketAddr, cfg: ClientCfg) -> Result<Self> {
    let sock = UdpSock::bind(core, addr)?;
    Self::client(sock, cfg)
  }

  /// Local address of the datagram socket.
  pub fn local_addr(&self) -> Result<SocketAddr> {
    Ok(self.sock.local_addr()?)
  }

  /// Signals graceful draining for new connections and wakes parked accept waiters.
  pub fn begin_drain(&self) {
    self.inner.borrow_mut().start_drain(now_instant());
  }

  /// Immediately drains, reclaims open connection state, and wakes all waiters.
  pub fn close_now(&self) {
    let now = now_instant();
    let mut inner = self.inner.borrow_mut();
    inner.start_drain(now);
    let closed: Vec<u64> = inner.conn.keys().copied().collect();
    inner.gc(&closed);
  }

  /// Number of pending entries in the endpoint timer heap, for test bounds.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn timer_len(&self) -> usize {
    self.inner.borrow().timers.len()
  }

  /// Number of tracked connections in the endpoint table, for test bounds.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn conn_len(&self) -> usize {
    self.inner.borrow().conn.len()
  }

  /// Number of tracked connection IDs in the endpoint map, for test bounds.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn cid_len(&self) -> usize {
    self.inner.borrow().cid.len()
  }

  /// Runs the event loop until `shutdown` drains the endpoint.
  ///
  /// The receive future is pinned across iterations and only ever raced by
  /// reference, so a timer or a handle command never drops an in-flight
  /// `UdpRecvBatch`: every wake-up either processes a published batch or leaves
  /// the pending receive untouched.
  pub async fn run(&self, shutdown: &ShutdownFlag) -> Result<()> {
    self.run_with_stop(StopSignal::Flag(shutdown)).await
  }

  /// Runs the event loop until `abort` triggers and drains the endpoint.
  pub async fn run_with_abort(&self, abort: &AbortToken) -> Result<()> {
    self.run_with_stop(StopSignal::Abort(abort)).await
  }

  async fn run_with_stop(&self, stop: StopSignal<'_>) -> Result<()> {
    let class = self.inner.borrow().udp_size_class;
    let recv = UdpRecvBatch::from_net_pool(self.sock.net_core().pool(), BATCH_CAP, class);
    let mut recv_fut = pin!(self.sock.recv_batch(recv));
    let mut parked_batch: Option<UdpRecvBatch> = None;
    let mut recv_retry_at: Option<Instant> = None;
    let mut pending: VecDeque<(SocketAddr, Vec<u8>)> = VecDeque::new();
    let mut out: Vec<(SocketAddr, Vec<u8>)> = Vec::new();
    let mut recv_fail = 0_u32;
    let policy = ExpBackoff::from_duration(RECV_BACKOFF_MIN, RECV_BACKOFF_MAX);
    let mut backoff = policy.state();
    loop {
      let now = now_instant();
      if let Some(until) = recv_retry_at
        && now >= until
        && let Some(batch) = parked_batch.take()
      {
        recv_retry_at = None;
        recv_fut.as_mut().set(self.sock.recv_batch(batch));
      }
      if stop.is_hit() {
        self.inner.borrow_mut().start_drain(now);
      }
      out.clear();
      self.poll_conn(now, &mut out);
      if !out.is_empty() {
        let mut inner = self.inner.borrow_mut();
        for (addr, buf) in out.drain(..) {
          if pending.len() < PENDING_QUEUE_CAP {
            pending.push_back((addr, buf));
          } else {
            recycle_buf(&mut inner.pool, buf);
          }
        }
      }
      if let Some((addr, rejected, err)) = self.flush(&mut pending) {
        self.on_send_failure(addr, rejected, err, &mut pending, now)?;
      }
      if self.inner.borrow().drain_done() {
        if !pending.is_empty() {
          let mut inner = self.inner.borrow_mut();
          for (_, buf) in pending.drain(..) {
            recycle_buf(&mut inner.pool, buf);
          }
        }
        return Ok(());
      }
      let draining = self.inner.borrow().draining;
      let mut wait = self
        .inner
        .borrow()
        .wait_hint(now_instant(), !pending.is_empty());
      if let Some(until) = recv_retry_at {
        let rem = until.saturating_duration_since(now_instant());
        wait = Some(wait.map_or(rem, |cur| cur.min(rem)));
      }
      let notify = Rc::clone(&self.inner.borrow().notify);
      let mut wait_fut = pin!(notify.notified());
      wait_fut.as_mut().enable();
      // Park with zero polling timers: handle commands wake via intrusive
      // `Notified`, datagrams wake via `recv_fut`, and `stop.wait()` wakes
      // immediately once the shutdown latch or abort token trips.
      let recv_ready = if recv_retry_at.is_none() {
        match (draining, wait) {
          (false, Some(dur)) => match select(
            select(recv_fut.as_mut(), wait_fut),
            select(stop.wait(), sleep(dur)),
          )
          .await
          {
            Either::Left(Either::Left(pkt)) => Some(pkt),
            _ => None,
          },
          (false, None) => match select(select(recv_fut.as_mut(), wait_fut), stop.wait()).await {
            Either::Left(Either::Left(pkt)) => Some(pkt),
            _ => None,
          },
          (true, Some(dur)) => {
            match select(select(recv_fut.as_mut(), wait_fut), sleep(dur)).await {
              Either::Left(Either::Left(pkt)) => Some(pkt),
              _ => None,
            }
          }
          (true, None) => match select(recv_fut.as_mut(), wait_fut).await {
            Either::Left(pkt) => Some(pkt),
            Either::Right(()) => None,
          },
        }
      } else {
        match (draining, wait) {
          (false, Some(dur)) => {
            let _ = select(wait_fut, select(stop.wait(), sleep(dur))).await;
          }
          (false, None) => {
            let _ = select(wait_fut, stop.wait()).await;
          }
          (true, Some(dur)) => {
            let _ = select(wait_fut, sleep(dur)).await;
          }
          (true, None) => wait_fut.await,
        }
        None
      };
      if let Some((res, mut batch)) = recv_ready {
        let now = now_instant();
        match res {
          Ok(cnt) => {
            recv_fail = 0;
            backoff.reset();
            let mut inner = self.inner.borrow_mut();
            for idx in 0..cnt {
              if let Some((data, meta)) = batch.pkt(idx) {
                inner.on_datagram(now, data, meta.addr);
              }
            }
            batch.reset();
            recv_fut.as_mut().set(self.sock.recv_batch(batch));
          }
          Err(err) => {
            recv_fail = recv_fail.saturating_add(1);
            if recv_fail >= RECV_FAIL_MAX {
              return Err(Error::from(err));
            }
            let delay = backoff.next_equal_jitter();
            batch.reset();
            parked_batch = Some(batch);
            recv_retry_at = Some(deadline_after(now, delay));
          }
        }
      }
    }
  }

  /// Polls state without holding the `RefCell` borrow across a statement.
  fn poll_conn(&self, now: Instant, out: &mut Vec<(SocketAddr, Vec<u8>)>) {
    self.inner.borrow_mut().poll(now, out);
  }

  /// Connects to `addr` and waits until the handshake is confirmed (`HANDSHAKE_DONE`).
  pub async fn connect(&self, addr: SocketAddr, server_name: &str) -> Result<QuicConn> {
    let now = now_instant();
    let (id, notify) = {
      let mut inner = self.inner.borrow_mut();
      let Some(cfg) = inner.client.clone() else {
        return Err(Error::Protocol("endpoint is not a client"));
      };
      inner.start_client(&cfg, now, addr, server_name)?
    };
    let mut guard = ConnectGuard {
      inner: &self.inner,
      id,
      armed: true,
    };
    let conn = QuicConn::new(Rc::clone(&self.inner), id, notify);
    loop {
      {
        let inner = self.inner.borrow();
        let Some(entry) = inner.conn.get(&id) else {
          guard.armed = false;
          return Err(Error::Closed);
        };
        if entry.conn.established() && entry.conn.handshake_confirmed {
          guard.armed = false;
          return Ok(conn);
        }
        if !entry.conn.is_open() {
          guard.armed = false;
          return Err(Error::Closed);
        }
      }
      conn.wait().await;
    }
  }

  /// Accepts the next server connection after its handshake completes.
  pub async fn accept(&self) -> Result<QuicConn> {
    loop {
      if let Some((id, notify)) = self.inner.borrow_mut().accept_pop() {
        return Ok(QuicConn::new(Rc::clone(&self.inner), id, notify));
      }
      if self.inner.borrow().draining {
        return Err(Error::Draining);
      }
      QuicConn::wait_notify(&self.inner).await;
    }
  }
}
