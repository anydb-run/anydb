//! Server listener, connection loop and graceful drain.
//!
//! One accepted connection is served by one local task. A plaintext connection
//! is first probed for the HTTP/2 preface and handed to the HTTP/2 connection
//! when it matches, while TLS dispatches on ALPN. Both protocols share the same
//! router, middleware, `Ctx`, `Response` and streaming body, and a graceful stop
//! drains in-flight requests on either one.

mod conn;
mod shutdown;

use core::{net::SocketAddr, pin::pin, time::Duration};
use std::rc::Rc;

use hio_exec::{Either, cold_pin, now_ns, select, spawn_local, timeout_at, yield_now};
use hio_net::{AcceptBackoff, NetCore, ToSockAddr};
use hio_signal::ShutdownFlag;
use hio_sync::{
  AbortToken, Gate, GateGuardOwned, MAX_PERMIT, Notify, OwnedSemaphorePermit, Semaphore,
};
use hio_tcp::{TcpListener, TcpStream};
#[cfg(feature = "tls")]
use hio_tls::TlsAcceptor;
use hio_trait::{AsKtlsFd, FsExtDriver, IoResult, SendFileDriver, SignalDriver, TcpDriver};

use self::conn::serve_one;
pub(crate) use self::shutdown::{GlobalConnLease, is_shutdown_hit, wait_shutdown};
#[cfg(any(
  feature = "compress-zstd",
  feature = "compress-br",
  feature = "compress-gzip"
))]
use crate::compress::CompressCfg;
use crate::{
  ctx::Ctx,
  h1::{DEFAULT_MAX_FIELD_CNT, DEFAULT_MAX_HEAD_LEN},
  layer::Service,
  response::Response,
  router::Router,
  write_file::{SendFileFut, SendFileHook, send_file_via_driver},
};

/// Default ceiling of one request body.
pub const DEFAULT_MAX_BODY_LEN: usize = 16 * 1024 * 1024;
/// Default maximum gap between reads.
pub const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Default maximum time one transport write may block.
pub const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
/// Default total budget for receiving a request body.
pub const DEFAULT_BODY_TIMEOUT: Duration = Duration::from_secs(60);
/// Maximum in-flight requests across all connections served by one router.
pub const DEFAULT_MAX_REQUEST: usize = 4096;
/// Default maximum concurrent connections accepted by one listener.
pub(crate) const DEFAULT_MAX_CONN: usize = 4096;
/// Default global concurrent connection ceiling shared across listeners on one core.
pub(crate) const DEFAULT_GLOBAL_MAX_CONN: usize = 8192;
/// Default drain window of a graceful stop.
pub const DEFAULT_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);
/// Default concurrent stream limit an HTTP/2 connection advertises.
pub const DEFAULT_MAX_STREAM_LIMIT: u32 = 128;
/// Default total budget for receiving one complete request head.
pub const DEFAULT_HEAD_TIMEOUT: Duration = Duration::from_secs(10);
/// Log target for connection-level timeouts and framing diagnostics.
pub(crate) const CONN_TARGET: &str = "hio_srv::conn";

/// Allow one queued handoff and one racing sender before polling the deadline.
const DRAIN_HANDOFF_BATCH: usize = 2;

/// Server tuning.
#[derive(Debug, Clone, Copy)]
pub struct SrvCfg {
  /// Largest accepted request head.
  pub max_head_len: usize,
  /// Largest accepted field count of one head or trailer section.
  pub max_header_cnt: usize,
  /// Largest accepted request body.
  pub max_body_len: usize,
  /// Total receive time after the head, independent of progress.
  pub body_timeout: Duration,
  /// Concurrent requests across all protocols, from head acceptance through response.
  pub max_request: usize,
  /// Maximum concurrent connections accepted by one listener.
  pub max_conn: usize,
  /// Maximum concurrent connections shared globally across listeners on one core.
  pub global_max_conn: usize,
  /// Whether a request that allows persistence keeps the connection open.
  pub keep_alive: bool,
  /// Per-read idle timeout, or `None` to wait indefinitely. It bounds one
  /// transport read only; [`SrvCfg::head_timeout`] bounds one complete head.
  pub read_timeout: Option<Duration>,
  /// Per-write blocking timeout, or `None` to wait indefinitely. It bounds one
  /// transport write on HTTP/2 so a client that stops reading cannot park the
  /// connection writer forever.
  pub write_timeout: Option<Duration>,
  /// Total budget of one head, clamped on every transport read. On HTTP/1 and
  /// HTTP/2 it starts at the first buffered head byte; the plaintext HTTP/2
  /// probe and the post-handshake preface read are each bounded by it
  /// separately, so a plaintext connection can spend up to two budgets before a
  /// head completes. A TLS handshake is bounded by it as well, so a peer that
  /// stalls before its ClientHello is closed. HTTP/3 bounds one head with the
  /// same budget. An idle keep-alive wait stays under [`SrvCfg::read_timeout`].
  pub head_timeout: Duration,
  /// Window a graceful stop gives in-flight connections to finish.
  pub drain_timeout: Duration,
  /// Concurrent requests per HTTP/2 or HTTP/3 connection.
  pub max_stream_limit: u32,
  /// When `true`, hands non-empty request bodies to handlers via [`crate::ReqBody`]
  /// instead of buffering the entire payload on the heap before dispatch, and
  /// defers HTTP/1.1 `Expect: 100-continue` confirmation until [`crate::Ctx::send_continue`]
  /// or the first [`crate::ReqBody::next_chunk`] pull. When `false`, the full
  /// body is buffered prior to dispatch and `100 Continue` is sent eagerly
  /// before reading the payload.
  pub stream_body: bool,
  /// Response compression and request decompression tuning.
  #[cfg(any(
    feature = "compress-zstd",
    feature = "compress-br",
    feature = "compress-gzip"
  ))]
  pub compress: CompressCfg,
}

impl SrvCfg {
  /// Default per-listener concurrent connection ceiling.
  pub const DEFAULT_MAX_CONN: usize = DEFAULT_MAX_CONN;
  /// Default global concurrent connection ceiling across listeners on one core.
  pub const DEFAULT_GLOBAL_MAX_CONN: usize = DEFAULT_GLOBAL_MAX_CONN;

  /// Config with the crate defaults.
  #[inline]
  pub const fn new() -> Self {
    Self {
      max_head_len: DEFAULT_MAX_HEAD_LEN,
      max_header_cnt: DEFAULT_MAX_FIELD_CNT,
      max_body_len: DEFAULT_MAX_BODY_LEN,
      keep_alive: true,
      read_timeout: Some(DEFAULT_READ_TIMEOUT),
      write_timeout: Some(DEFAULT_WRITE_TIMEOUT),
      body_timeout: DEFAULT_BODY_TIMEOUT,
      max_request: DEFAULT_MAX_REQUEST,
      max_conn: DEFAULT_MAX_CONN,
      global_max_conn: DEFAULT_GLOBAL_MAX_CONN,
      head_timeout: DEFAULT_HEAD_TIMEOUT,
      drain_timeout: DEFAULT_DRAIN_TIMEOUT,
      max_stream_limit: DEFAULT_MAX_STREAM_LIMIT,
      stream_body: false,
      #[cfg(any(
        feature = "compress-zstd",
        feature = "compress-br",
        feature = "compress-gzip"
      ))]
      compress: CompressCfg::new(),
    }
  }

  /// Replaces the head-size ceiling.
  #[inline]
  pub const fn with_max_head_len(mut self, len: usize) -> Self {
    self.max_head_len = len;
    self
  }

  /// Replaces the field-count ceiling.
  #[inline]
  pub const fn with_max_header_cnt(mut self, cnt: usize) -> Self {
    self.max_header_cnt = cnt;
    self
  }

  /// Replaces the body-size ceiling.
  #[inline]
  pub const fn with_max_body_len(mut self, len: usize) -> Self {
    self.max_body_len = len;
    self
  }

  /// Sets whether persistent connections stay open.
  #[inline]
  pub const fn with_keep_alive(mut self, keep_alive: bool) -> Self {
    self.keep_alive = keep_alive;
    self
  }

  /// Sets the per-read idle timeout.
  #[inline]
  pub const fn with_read_timeout(mut self, timeout: Option<Duration>) -> Self {
    self.read_timeout = timeout;
    self
  }

  /// Sets the per-write blocking timeout.
  #[inline]
  pub const fn with_write_timeout(mut self, timeout: Option<Duration>) -> Self {
    self.write_timeout = timeout;
    self
  }

  /// Sets the total budget for receiving one complete request head.
  #[inline]
  pub const fn with_head_timeout(mut self, timeout: Duration) -> Self {
    self.head_timeout = timeout;
    self
  }

  /// Sets the total request-body receive budget.
  #[inline]
  pub const fn with_body_timeout(mut self, timeout: Duration) -> Self {
    self.body_timeout = timeout;
    self
  }

  /// Sets the request limit shared by all connections on this server.
  #[inline]
  pub const fn with_max_request(mut self, cnt: usize) -> Self {
    self.max_request = cnt;
    self
  }

  /// Sets the per-listener concurrent connection limit.
  #[inline]
  pub const fn with_max_conn(mut self, cnt: usize) -> Self {
    self.max_conn = if cnt == 0 { 1 } else { cnt };
    self
  }

  /// Sets the global concurrent connection limit shared across listeners on one core.
  #[inline]
  pub const fn with_global_max_conn(mut self, cnt: usize) -> Self {
    self.global_max_conn = if cnt == 0 { 1 } else { cnt };
    self
  }

  /// Sets the graceful-drain window.
  #[inline]
  pub const fn with_drain_timeout(mut self, timeout: Duration) -> Self {
    self.drain_timeout = timeout;
    self
  }

  /// Sets the per-connection HTTP/2 and HTTP/3 request limit.
  #[inline]
  pub const fn with_max_stream_limit(mut self, cnt: u32) -> Self {
    self.max_stream_limit = cnt;
    self
  }

  /// Enables bounded streaming request bodies ([`crate::Ctx::take_stream_body`])
  /// and handler-controlled lazy `Expect: 100-continue` confirmation.
  ///
  /// When `false` (the default), request bodies are buffered before handler
  /// dispatch and non-empty HTTP/1.1 `Expect: 100-continue` requests receive
  /// `100 Continue` eagerly before the body read begins.
  #[inline]
  pub const fn with_stream_body(mut self, enabled: bool) -> Self {
    self.stream_body = enabled;
    self
  }

  /// Replaces the content-coding tuning.
  #[cfg(any(
    feature = "compress-zstd",
    feature = "compress-br",
    feature = "compress-gzip"
  ))]
  #[inline]
  pub const fn with_compress(mut self, cfg: CompressCfg) -> Self {
    self.compress = cfg;
    self
  }
}

impl Default for SrvCfg {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Converts a duration into nanoseconds, saturating at `u64::MAX`.
#[inline]
pub(crate) fn dur_to_ns(dur: Duration) -> u64 {
  u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX)
}

/// The TCP and QUIC listeners share one admission count.
pub(crate) struct App<S, C> {
  pub(crate) state: Rc<S>,
  route: C,
  gate: Rc<Gate>,
  limit: usize,
}

impl<S, C: Service<S>> App<S, C> {
  pub(crate) fn new(router: Router<S, C>, limit: usize) -> Rc<Self> {
    Rc::new(Self {
      state: router.state,
      route: router.route,
      gate: Rc::new(Gate::new()),
      limit,
    })
  }

  fn enter(&self) -> Option<GateGuardOwned> {
    if self.gate.active_cnt() >= self.limit {
      return None;
    }
    self.gate.enter_owned().ok()
  }

  /// Keep both charges until the last owner of the request drops.
  #[cfg(any(feature = "h2", feature = "h3"))]
  pub(crate) fn admit(
    &self,
    conn: &Rc<Gate>,
    limit: usize,
  ) -> Option<(GateGuardOwned, GateGuardOwned)> {
    if conn.active_cnt() >= limit {
      return None;
    }
    Some((self.enter()?, conn.enter_owned().ok()?))
  }

  pub(crate) async fn call(&self, ctx: Ctx<S>, alt_svc: Option<u16>) -> Response {
    let resp = self.route.call(ctx).await;
    match alt_svc {
      Some(port) => resp.with_alt_svc(port),
      None => resp,
    }
  }
}

/// State shared by every connection task on one core.
struct ConnEnv<S, C, D: TcpDriver> {
  /// Router owned by the whole server.
  router: Rc<App<S, C>>,
  /// Server tuning.
  cfg: SrvCfg,
  /// Shutdown latch, or `None` for a server that runs until cancelled.
  flag: Option<ShutdownFlag>,
  /// Cooperative single-core abort token, or `None` when unset.
  abort: Option<AbortToken>,
  /// Broadcast that wakes idle connections on shutdown.
  notify: Rc<Notify>,
  /// Port advertised in `Alt-Svc`, when the server owns an HTTP/3 listener.
  alt_svc: Option<u16>,
  /// Optional zero-copy sendfile hook for plaintext TCP file responses.
  send_file: Option<SendFileHook<D>>,
}

/// HTTP/1.1 server bound to one listener.
///
/// `D` is the platform driver. Callers name the host driver explicitly, or use
/// the `hio` facade's `Server` wrapper, which fixes it and also supplies the
/// runtime-aware `bind` and `with_ctrl_c` convenience methods, so this crate
/// stays below the facade in the dependency layering.
pub struct Server<D: TcpDriver> {
  /// Bound listener.
  pub(crate) listener: TcpListener<D>,
  /// Server tuning.
  pub(crate) cfg: SrvCfg,
  /// Shutdown latch.
  pub(crate) shutdown: Option<ShutdownFlag>,
  /// Cooperative abort token.
  pub(crate) abort: Option<AbortToken>,
  /// Server-side TLS acceptor.
  #[cfg(feature = "tls")]
  pub(crate) tls: Option<TlsAcceptor>,
  /// Port advertised in `Alt-Svc`.
  pub(crate) alt_svc: Option<u16>,
  /// Optional zero-copy sendfile hook for plaintext TCP file responses.
  pub(crate) send_file: Option<SendFileHook<D>>,
}

impl<D: TcpDriver> Server<D> {
  /// Wraps an already bound listener with the default configuration.
  #[inline]
  pub fn with_listener(listener: TcpListener<D>) -> Self {
    Self {
      listener,
      cfg: SrvCfg::new(),
      shutdown: None,
      abort: None,
      #[cfg(feature = "tls")]
      tls: None,
      alt_svc: None,
      send_file: None,
    }
  }

  /// Binds a listener on an explicit driver core.
  ///
  /// # Errors
  ///
  /// Returns the address parse, driver open, bind or listen failure.
  #[inline]
  pub fn on(core: NetCore<D>, addr: impl ToSockAddr) -> IoResult<Self> {
    Ok(Self::with_listener(TcpListener::bind(core, addr)?))
  }

  /// Replaces the server tuning.
  #[inline]
  pub fn cfg(mut self, cfg: SrvCfg) -> Self {
    self.cfg = cfg;
    self
  }

  /// Sets the shutdown latch observed by the accept loop and every connection.
  #[inline]
  pub fn with_shutdown_flag(mut self, flag: ShutdownFlag) -> Self {
    self.shutdown = Some(flag);
    self
  }

  /// Sets the cooperative abort token observed by the accept loop and every connection.
  #[inline]
  pub fn with_abort_token(mut self, token: AbortToken) -> Self {
    self.abort = Some(token);
    self
  }

  /// Advertises HTTP/3 on `port` in every HTTP/1.1, HTTP/2 and HTTP/3 response.
  ///
  /// The port alone is stored and the field text is formatted per response, so
  /// configuring the server repeatedly allocates nothing that outlives it.
  #[inline]
  pub fn with_alt_svc(mut self, port: u16) -> Self {
    self.alt_svc = (port != 0).then_some(port);
    self
  }

  /// Enables server-side TLS.
  #[cfg(feature = "tls")]
  #[inline]
  pub fn with_tls(mut self, acceptor: TlsAcceptor) -> Self {
    self.tls = Some(acceptor);
    self
  }

  /// Enables kernel zero-copy [`hio_fs::send_file_exact`] transfers for
  /// [`crate::Body::File`] responses over plaintext HTTP/1.x TCP connections.
  ///
  /// TLS, HTTP/2, HTTP/3, and backends without Unix descriptor adoption keep
  /// using bounded `64 KiB` positional reads transparently.
  #[inline]
  pub fn with_send_file(mut self) -> Self
  where
    D: SendFileDriver + FsExtDriver,
    D::RawHandle: 'static,
  {
    self.send_file = Some(|tcp, file, offset, len| {
      SendFileFut::new(send_file_via_driver::<D>(tcp, file, offset, len))
    });
    self
  }

  /// Local address of the bound listener.
  ///
  /// # Errors
  ///
  /// Forwards the driver lookup failure.
  #[inline]
  pub fn local_addr(&self) -> IoResult<SocketAddr> {
    self.listener.local_addr()
  }

  /// Accepts connections and dispatches each to `router`.
  ///
  /// On shutdown the listener stops accepting at once, idle keep-alive
  /// connections wake and close, and in-flight requests get
  /// [`SrvCfg::drain_timeout`] to finish before the loop returns.
  ///
  /// The drain gate covers connections this loop already spawned. On a driver
  /// with multishot accept, the kernel may also have deposited connections in
  /// the listener's private queue; those belong to the same stop boundary and
  /// are closed with the listener when it drops, so a fallback restart hands
  /// the listener over before it trips the latch and never relies on the drain
  /// window to reach them.
  ///
  /// # Errors
  ///
  /// Returns the accept failure; a connection failure closes only its own
  /// connection.
  pub async fn serve<S, C>(self, router: Router<S, C>) -> IoResult<()>
  where
    D: SignalDriver,
    D::Sock: AsKtlsFd,
    S: 'static,
    C: Service<S> + 'static,
  {
    self.serve_with_accept(router, accept_tcp).await
  }

  /// Serves connections obtained from a custom, cancellation-safe accept operation.
  /// The boolean is true during drain. At that point return only connections
  /// already dequeued from the kernel, then `None` when the source is sealed.
  /// The returned stream must already belong to the listener's core. Shutdown,
  /// connection admission, protocol handling, and draining follow [`Self::serve`].
  ///
  /// # Errors
  ///
  /// Returns an unrecoverable accept failure.
  pub async fn serve_with_accept<S, C, A>(
    self,
    router: Router<S, C>,
    accept_next: A,
  ) -> IoResult<()>
  where
    D: SignalDriver,
    D::Sock: AsKtlsFd,
    S: 'static,
    C: Service<S> + 'static,
    A: AsyncFnMut(&TcpListener<D>, bool) -> IoResult<Option<(TcpStream<D>, SocketAddr)>>,
  {
    let notify = Rc::new(Notify::new());
    let arm_signals = self.shutdown.is_some();
    let app = App::new(router, self.cfg.max_request);
    self.serve_from(app, notify, arm_signals, accept_next).await
  }

  /// Serves a router already shared with another listener.
  ///
  /// The dual-stack HTTP/3 entry point uses this so the TCP loop and the QUIC
  /// loop dispatch into exactly one router value and one shutdown notifier: a
  /// signal that stops the TCP loop wakes the HTTP/3 accept loop at once.
  #[cfg(feature = "h3")]
  pub(crate) async fn serve_shared<S, C>(
    self,
    router: Rc<App<S, C>>,
    notify: Rc<Notify>,
    arm_signals: bool,
  ) -> IoResult<()>
  where
    D: SignalDriver,
    D::Sock: AsKtlsFd,
    S: 'static,
    C: Service<S> + 'static,
  {
    self
      .serve_from(router, notify, arm_signals, accept_tcp)
      .await
  }

  async fn serve_from<S, C, A>(
    self,
    router: Rc<App<S, C>>,
    notify: Rc<Notify>,
    arm_signals: bool,
    mut accept_next: A,
  ) -> IoResult<()>
  where
    D: SignalDriver,
    D::Sock: AsKtlsFd,
    S: 'static,
    C: Service<S> + 'static,
    A: AsyncFnMut(&TcpListener<D>, bool) -> IoResult<Option<(TcpStream<D>, SocketAddr)>>,
  {
    let listener = self.listener;
    let cfg = self.cfg;
    let gate = Rc::new(Gate::new());
    let listener_sem = Rc::new(Semaphore::new(cfg.max_conn.clamp(1, MAX_PERMIT)));
    let global_lease = GlobalConnLease::acquire(cfg.global_max_conn);
    let global_sem = Rc::clone(&global_lease.sem);
    let flag = self.shutdown;
    let abort = self.abort;
    let alt_svc = self.alt_svc;
    let send_file = self.send_file;
    #[cfg(feature = "tls")]
    let tls = self.tls;
    let driver = listener.net_core().driver_rc().clone();
    let armed_flag = arm_signals.then_some(()).and(flag.as_ref());
    let watch = armed_flag.map(|flag| {
      let flag = flag.clone();
      let notify = Rc::clone(&notify);
      hio_signal::watch_shutdown_with(driver, move |kind| {
        flag.set_kind(kind);
        notify.notify_waiter_li();
      })
    });

    let dispatch = |stream, peer, permits: (OwnedSemaphorePermit, OwnedSemaphorePermit)| {
      // A connection returned by `accept` belongs to this instance even
      // when the stop boundary lands right here. Its first request is
      // always served, so a listener handover cannot reset a peer the
      // kernel already dequeued. Connections still held by a multishot
      // accept queue are not covered here; they close with the listener
      // once the loop exits, which is why the handover completes before
      // the old instance trips the latch.
      let Ok(guard) = gate.enter_owned() else {
        drop(permits);
        drop(stream);
        return false;
      };
      let env = ConnEnv {
        router: Rc::clone(&router),
        cfg,
        flag: flag.clone(),
        abort: abort.clone(),
        notify: Rc::clone(&notify),
        alt_svc,
        send_file,
      };
      #[cfg(feature = "tls")]
      let tls = tls.clone();
      spawn_local(cold_pin(move || async move {
        let _guard = guard;
        let _permits = permits;
        #[cfg(feature = "tls")]
        let _ = serve_one(stream, peer, env, tls).await;
        #[cfg(not(feature = "tls"))]
        let _ = serve_one(stream, peer, env).await;
      }))
      .detach();
      true
    };

    // One latch future lives for the whole accept loop so a pending signal or
    // manual shutdown wake is never cancelled when a connection arrives.
    let mut shutdown = pin!(wait_shutdown(
      flag.clone(),
      abort.clone(),
      Rc::clone(&notify)
    ));
    let accept_backoff = AcceptBackoff::new();
    let mut accept = loop {
      if is_shutdown_hit(flag.as_ref(), abort.as_ref()) {
        break Ok(());
      }
      if global_sem.available_permit() == 0 || listener_sem.available_permit() == 0 {
        match select(
          global_sem.acquire_pair_owned(&listener_sem, 1, 1),
          shutdown.as_mut(),
        )
        .await
        {
          Either::Left(Ok(permits)) => drop(permits),
          Either::Left(Err(_)) | Either::Right(()) => break Ok(()),
        }
        continue;
      }
      match select(accept_next(&listener, false), shutdown.as_mut()).await {
        Either::Left(Ok(Some((stream, peer)))) => {
          accept_backoff.reset();
          let Ok(permits) = global_sem.try_acquire_pair_owned(&listener_sem, 1, 1) else {
            drop(stream);
            continue;
          };
          if !dispatch(stream, peer, permits) || is_shutdown_hit(flag.as_ref(), abort.as_ref()) {
            break Ok(());
          }
        }
        Either::Left(Ok(None)) => break Ok(()),
        Either::Left(Err(err)) => {
          // A connection lost during accept and descriptor or buffer pressure
          // leave the listener valid. Wait out the backoff beside the stop
          // signal so a shutdown is never delayed by it.
          match select(
            hio_net::retry_accept_with(err, &accept_backoff),
            shutdown.as_mut(),
          )
          .await
          {
            Either::Left(Ok(())) => continue,
            Either::Left(Err(err)) => break Err(err),
            Either::Right(()) => break Ok(()),
          }
        }
        Either::Right(()) => break Ok(()),
      }
    };

    // Wake every idle keep-alive connection before waiting for in-flight work.
    notify.notify_waiter_li();
    if let Some(Ok(watch)) = watch {
      watch.abort();
    }
    // Socket handoffs and request completion share one shutdown budget.
    let deadline = now_ns().saturating_add(dur_to_ns(cfg.drain_timeout));
    let _ = timeout_at(deadline, async {
      let mut dispatched = 0;
      loop {
        match accept_next(&listener, true).await {
          Ok(Some((stream, peer))) => {
            if let Ok(permits) = global_sem.try_acquire_pair_owned(&listener_sem, 1, 1) {
              if !dispatch(stream, peer, permits) {
                break;
              }
            } else {
              // Admission pressure must not let a ready handoff source starve
              // the drain deadline or already spawned request handlers.
              drop(stream);
            }
            // A continuously ready source would otherwise keep the timer and
            // newly spawned request handlers from ever being polled.
            dispatched += 1;
            if dispatched == DRAIN_HANDOFF_BATCH {
              dispatched = 0;
              yield_now().await;
            }
          }
          Ok(None) => break,
          Err(err) => {
            if accept.is_ok() {
              accept = Err(err);
            }
            break;
          }
        }
      }
      drop(accept_next);
      gate.close().await;
    })
    .await;
    drop(global_lease);
    accept
  }
}

async fn accept_tcp<D: TcpDriver>(
  listener: &TcpListener<D>,
  draining: bool,
) -> IoResult<Option<(TcpStream<D>, SocketAddr)>> {
  if draining {
    Ok(None)
  } else {
    listener.accept().await.map(Some)
  }
}
