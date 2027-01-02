//! RESP framing, authentication and worker-local usage handoff.
use core::{future::Future, mem, result::Result as CoreResult, time::Duration};
use std::rc::Rc;

use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_valkey_proto::{
  CmdArg, CmdArgLi, CmdLimit, MAX_BULK_LEN, RequestCursor, RequestDecoder, RespVersion, put_noauth,
};
use hio_buf::{LocalBufMut, SizeClass};
use hio_exec::{Either, cold_pin, select, try_spawn_local};
use hio_net::{AcceptBackoff, retry_accept_with};
use hio_sync::{AbortToken, Semaphore};
use hio_trait::{AsyncReadRent, AsyncWriteRent, IoResult};

#[cfg(target_os = "linux")]
type PlatDriver = hio_linux::LinuxDriver;
#[cfg(target_os = "macos")]
type PlatDriver = hio_mac::MacDriver;
#[cfg(target_os = "windows")]
type PlatDriver = hio_win::WinDriver;

type TcpListener = hio_tcp::TcpListener<PlatDriver>;
type TcpStream = hio_tcp::TcpStream<PlatDriver>;

use crate::{
  ExecIo, Meter, OUTPUT_WATERMARK, ReplySink, ScanCursors, Session,
  blocking::WaiterHub,
  cmd::{
    ConnClass, ResolveErr, ResolvedCmd, WireRoute,
    client::ClientMeta,
    resolve_wire,
    server::{ClientConnGuard, record_command},
  },
  decode_limited, fits_output_limit,
  pubsub::{PubSubHub, SubHandle},
  replica::ReaderBoard,
  tracking::{TrackingHandle, TrackingHub},
  tx::{TxLimits, TxState},
};

#[path = "wire_auth.rs"]
mod wire_auth;
#[path = "wire_client.rs"]
mod wire_client;
#[path = "wire_conn.rs"]
mod wire_conn;
#[path = "wire_usage.rs"]
mod wire_usage;

use self::{
  wire_auth::{AuthTarget, control},
  wire_client::{ConnRoute, LoginAuth, RouteOutcome, WireRefresh, drain_pushes, maintain_login},
  wire_conn::{ConnAction, ReplyGate},
  wire_usage::{
    MeteredUsage, READ_POOL, RecvWindow, flush_out, read_chunk, reject_oversize, shrink_vec_buf,
  },
};

enum WireStep {
  Auth(ConnClass),
  Session(CoreResult<ResolvedCmd, ResolveErr>),
}

const MAX_PENDING: usize = MAX_BULK_LEN;
const _: () = assert!(CmdLimit::DEFAULT.max_bulk == MAX_PENDING);
const MAX_OUTPUT: usize = 16 * 1024 * 1024;
const MAX_CONNECTIONS: usize = 1024;
const REFRESH: Duration = Duration::from_secs(15);
const IO_TIMEOUT: Duration = Duration::from_secs(30);
const OVERSIZE_ERR: &[u8] = b"ERR response exceeds output limit";

/// Effective transport policy of one connection.
#[derive(Clone, Copy)]
struct Policy {
  /// Whether the connection is protected by TLS.
  secure: bool,
  /// Whether plaintext connections must not authenticate.
  require_tls: bool,
}

struct Login {
  session: Session,
  auth: LoginAuth,
  /// Opaque `SCAN` cursors bound to this authenticated connection.
  cursors: ScanCursors,
  /// Session-scoped transaction queue and optimistic watches.
  tx: TxState,
  /// Resource-scoped Pub/Sub subscription handle.
  sub: SubHandle,
  /// Resource-scoped client-side tracking handle.
  tracking: TrackingHandle,
}

/// State shared by every connection of one listener task.
struct ConnCtx<P, K> {
  /// Tenant plane resolving credentials and gates.
  plane: Rc<P>,
  /// Key-value backend serving commands.
  kv: K,
  /// Shared usage meter of the worker core.
  meter: Rc<Meter>,
  /// Abort token ending every connection of this listener.
  abort: AbortToken,
  /// Whether plaintext sessions must not authenticate.
  require_tls: bool,
  /// Interval after which a live session re-verifies its credentials.
  refresh: Duration,
  /// Maximum encoded size of one reply before it is rejected.
  max_output: usize,
  /// Idle timeout of one read or write on a connection.
  io_timeout: Duration,
  /// Connection limit shared by the plaintext and TLS accept loops.
  limit: Rc<Semaphore>,
  /// Durable reader leases of every session served by this listener.
  board: ReaderBoard,
  /// Worker-local Pub/Sub hub shared across connections on this core.
  pubsub: PubSubHub,
  /// Worker-local tracking hub shared across connections on this core.
  tracking: TrackingHub,
  /// Worker-local blocking waiter hub shared across connections on this core.
  waiters: WaiterHub,
}

/// Upgrades one accepted TCP stream into the served transport.
pub trait Acceptor<S: AsyncReadRent + AsyncWriteRent + 'static> {
  /// Completes any transport handshake for one accepted TCP stream.
  fn accept(&self, stream: TcpStream, tls: bool) -> impl Future<Output = Result<S, String>>;
}

/// Plaintext acceptor used by [`serve`].
#[derive(Clone, Copy)]
pub struct PlainAccept;

impl Acceptor<TcpStream> for PlainAccept {
  async fn accept(&self, stream: TcpStream, _tls: bool) -> Result<TcpStream, String> {
    Ok(stream)
  }
}

/// Closure-backed acceptor used by encrypted listeners.
#[derive(Clone)]
pub struct Upgrade<F>(pub F);

impl<S, F> Acceptor<S> for Upgrade<F>
where
  F: AsyncFn(TcpStream, bool) -> Result<S, String>,
  S: AsyncReadRent + AsyncWriteRent + 'static,
{
  fn accept(&self, stream: TcpStream, tls: bool) -> impl Future<Output = Result<S, String>> {
    (self.0)(stream, tls)
  }
}

/// Bound listeners and transport policy served by [`serve_listeners`].
pub struct Listeners<A> {
  /// Bound plaintext listener.
  pub plain: TcpListener,
  /// Optional bound dedicated TLS listener.
  pub tls: Option<TcpListener>,
  /// Whether plaintext sessions must not authenticate.
  pub require_tls: bool,
  /// Transport acceptor applied to every accepted stream.
  pub accept: A,
  /// Upper bound of concurrently served connections shared by both listeners.
  pub max_connections: usize,
}

impl<A> Listeners<A> {
  /// Bundles the bound plaintext and optional TLS listeners with one acceptor.
  #[must_use]
  pub fn new(plain: TcpListener, tls: Option<TcpListener>, require_tls: bool, accept: A) -> Self {
    Self {
      plain,
      tls,
      require_tls,
      accept,
      max_connections: MAX_CONNECTIONS,
    }
  }

  /// Overrides the shared connection limit of every listener.
  #[must_use]
  pub fn with_max_connections(mut self, max_connections: usize) -> Self {
    self.max_connections = max_connections;
    self
  }
}

struct ServeSetup<P, K, A> {
  plane: Rc<P>,
  kv: K,
  sys: K,
  cfg: ServeCfg,
  stop: AbortToken,
  require_tls: bool,
  refresh: Duration,
  max_output: usize,
  io_timeout: Duration,
  max_connections: usize,
  accept: A,
  plain: TcpListener,
  tls: Option<TcpListener>,
}

async fn connection<P: TenantPlaneSpi, K: KvStore, S: AsyncReadRent + AsyncWriteRent>(
  ctx: &ConnCtx<P, K>,
  mut stream: S,
  secure: bool,
) -> Option<()> {
  let _conn_guard = ClientConnGuard::enter();
  let policy = Policy {
    secure,
    require_tls: ctx.require_tls,
  };
  let tx_limits = TxLimits::default();
  let mut login: Option<Login> = None;
  let mut client = ClientMeta::with_new_id();
  let mut gate = ReplyGate::new();
  let pool = READ_POOL.with(Clone::clone);
  let mut window = RecvWindow::new(&pool);
  let mut key_scratch = Vec::new();
  let mut out = LocalBufMut::new();
  let mut usage = MeteredUsage::new(&ctx.meter);
  let mut cursor = RequestCursor::new();
  let mut resume_window = false;
  loop {
    if !drain_pushes(login.as_ref(), &mut out, &mut usage) {
      usage.settle();
      return None;
    }
    if !out.is_empty() {
      usage.settle();
      out = flush_out(&mut stream, out, ctx.io_timeout).await?;
    }
    let should_resume = mem::take(&mut resume_window);
    if should_resume && !window.is_empty() {
    } else if window.is_empty() {
      let input = window.take_empty_pooled(&pool);
      let read_res = match login.as_ref() {
        Some(active) => match select(
          read_chunk(&mut stream, input, ctx.io_timeout),
          select(active.sub.notified(), active.tracking.notified()),
        )
        .await
        {
          Either::Left(res) => res,
          Either::Right(_) => {
            // `hio_exec::select` drops the interrupted `read_chunk`; its `PooledBuf`
            // returns to `READ_POOL` on drop/cancellation without freeing memory.
            window.reinstall_empty(&pool);
            continue;
          }
        },
        None => read_chunk(&mut stream, input, ctx.io_timeout).await,
      };
      let Some((read_n, buf)) = read_res else {
        window.reinstall_empty(&pool);
        return None;
      };
      if read_n == 0 {
        return Some(());
      }
      window.finish_empty_read(buf, read_n);
    } else {
      match login.as_ref() {
        Some(active) => {
          let input = pool.alloc(SizeClass::K16);
          let read_res = match select(
            read_chunk(&mut stream, input, ctx.io_timeout),
            select(active.sub.notified(), active.tracking.notified()),
          )
          .await
          {
            Either::Left(res) => res,
            Either::Right(_) => {
              // Keep the unread partial frame inside `window` untouched across cancellation.
              continue;
            }
          };
          let (read_n, buf) = read_res?;
          if read_n == 0 {
            return Some(());
          }
          if !window.append(&buf[..read_n], MAX_PENDING, &pool) {
            return None;
          }
        }
        None => {
          let read_n = window
            .read_tail(&mut stream, MAX_PENDING, ctx.io_timeout, &pool)
            .await?;
          if read_n == 0 {
            return Some(());
          }
        }
      }
    }
    let mut consumed = 0;
    let mut close_after_flush = false;
    let mut needs_maintain = true;
    let mut batch_now = None;
    {
      let mut decoder = RequestDecoder::new(window.unread());
      let mut cmd = CmdArgLi::new();
      loop {
        if decoder.is_empty() {
          break;
        }
        if ctx.abort.check().is_err() {
          usage.settle();
          return None;
        }
        if out.len() >= OUTPUT_WATERMARK {
          resume_window = true;
          break;
        }
        if needs_maintain || ctx.refresh.is_zero() {
          if !maintain_login(ctx, &mut login, &mut gate, &mut usage, policy).await {
            return None;
          }
          if !needs_maintain {
            batch_now = None;
          }
          needs_maintain = false;
        }
        let start = decoder.position();
        let limit = if login.is_some() {
          CmdLimit::DEFAULT
        } else {
          CmdLimit::UNAUTH
        };
        match decode_limited(&mut decoder, &mut cursor, &mut cmd, limit) {
          Ok(true) => {}
          Ok(false) => {
            consumed = decoder.position();
            break;
          }
          Err(_) => {
            usage.settle();
            return None;
          }
        }
        let end = decoder.position();
        consumed = end;
        let read_len = (end - start) as u64;
        if cmd.is_empty() {
          if let Some(current) = login.as_ref() {
            usage.prepare(&current.session);
          }
          usage.add_bytes(read_len, 0);
          continue;
        }
        let args = cmd.rest();
        let name = cmd.name().unwrap_or_default();
        let sub = args.first().map(CmdArg::as_bytes);
        let routed = resolve_wire(name, sub, args.len());
        let in_resp2_pubsub = login.as_ref().is_some_and(|active| {
          active.sub.is_subscribed() && active.session.version == RespVersion::Resp2
        });
        let step = if in_resp2_pubsub
          || matches!(
            routed,
            WireRoute::Conn(
              ConnClass::Quit
                | ConnClass::Reset
                | ConnClass::Echo
                | ConnClass::Client
                | ConnClass::PubSub,
            )
          ) {
          let mut route = ConnRoute {
            login: &mut login,
            client: &mut client,
            gate: &mut gate,
            out: &mut out,
            usage: &mut usage,
          };
          match wire_client::try_route_conn(ctx, &cmd, routed, read_len, &mut route) {
            Ok(RouteOutcome::Handled(ConnAction::Continue)) => continue,
            Ok(RouteOutcome::Handled(ConnAction::Reset)) => continue,
            Ok(RouteOutcome::Handled(ConnAction::Close)) => {
              close_after_flush = true;
              break;
            }
            Ok(RouteOutcome::Oversize(keep)) => {
              usage.settle();
              let session = login.as_ref().map(|current| &current.session);
              return reject_oversize(&mut stream, out, keep, &ctx.meter, session, ctx.io_timeout)
                .await;
            }
            Ok(RouteOutcome::PassThrough) => match routed {
              WireRoute::Conn(class @ (ConnClass::Auth | ConnClass::Hello)) => {
                WireStep::Auth(class)
              }
              WireRoute::Session(res) => WireStep::Session(res),
              WireRoute::Conn(_) => continue,
            },
            Err(_) => {
              usage.settle();
              return None;
            }
          }
        } else {
          match routed {
            WireRoute::Conn(class @ (ConnClass::Auth | ConnClass::Hello)) => WireStep::Auth(class),
            WireRoute::Conn(_) => continue,
            WireRoute::Session(res) => WireStep::Session(res),
          }
        };
        let auth_class = match step {
          WireStep::Session(pre_resolved) => {
            let Some(current) = login.as_mut() else {
              if !gate.is_suppressed() && put_noauth(&mut out).is_err() {
                usage.settle();
                return None;
              }
              gate.finish_cmd();
              continue;
            };
            let before = out.len();
            let may_yield = pre_resolved.as_ref().is_ok_and(|r| r.desc.may_yield());
            let mut refresher = WireRefresh {
              ctx,
              auth: &mut current.auth,
              sub: &current.sub,
              tracking: &current.tracking,
              policy,
              revoked: false,
              closed: false,
              reset_tx: false,
            };
            let outcome = {
              usage.prepare(&current.session);
              usage.add_bytes(read_len, 0);
              let mut sink = ReplySink {
                out: &mut out,
                max_output: gate.sink_limit(ctx.max_output),
              };
              let mut io = ExecIo {
                sink: &mut sink,
                cursors: &mut current.cursors,
                tx: &mut current.tx,
                tx_limits: &tx_limits,
                tracking: Some(&current.tracking),
                client_id: client.id(),
                abort: &ctx.abort,
                usage: usage.delta_mut(),
                batch_now: &mut batch_now,
                key_scratch: &mut key_scratch,
              };
              current
                .session
                .execute_into_with(&ctx.kv, &cmd, pre_resolved, &mut io, &mut refresher)
                .await
            };
            if may_yield {
              needs_maintain = true;
              batch_now = None;
            }
            if refresher.closed {
              usage.settle();
              return None;
            }
            if refresher.reset_tx {
              current.tx.reset();
            }
            let revoked = refresher.revoked;
            match outcome {
              Ok(true) => {
                let emitted = gate.finish_output(&mut out, before);
                usage.add_bytes(0, emitted as u64);
                if revoked {
                  login = None;
                  client.reset_for_reauth();
                  gate.reset();
                }
                continue;
              }
              Ok(false) => {
                usage.settle();
                let keep = out.len();
                let session = Some(&current.session);
                return reject_oversize(
                  &mut stream,
                  out,
                  keep,
                  &ctx.meter,
                  session,
                  ctx.io_timeout,
                )
                .await;
              }
              Err(_) => {
                usage.settle();
                return None;
              }
            }
          }
          WireStep::Auth(auth_class) => auth_class,
        };
        usage.settle();
        let before = out.len();
        record_command();
        let mut target = AuthTarget {
          login: &mut login,
          client: &mut client,
          out: &mut out,
        };
        if cold_pin(|| control(ctx, &mut target, &cmd, auth_class, policy))
          .await
          .is_err()
        {
          return None;
        }
        let emitted = gate.finish_output(&mut out, before);
        // Re-check login state so newly authenticated replica sessions pin
        // their generation lease before subsequent pipelined commands run.
        needs_maintain = true;
        batch_now = None;
        if !fits_output_limit(emitted, ctx.max_output) {
          if let Some(current) = login.as_ref() {
            usage.prepare(&current.session);
            usage.add_bytes(read_len, 0);
          }
          usage.settle();
          let session = login.as_ref().map(|current| &current.session);
          return reject_oversize(
            &mut stream,
            out,
            before,
            &ctx.meter,
            session,
            ctx.io_timeout,
          )
          .await;
        }
        if let Some(current) = login.as_ref() {
          usage.prepare(&current.session);
          usage.add_bytes(read_len, emitted as u64);
        }
      }
    }
    usage.settle();
    window.consume(consumed, &pool);
    shrink_vec_buf(&mut key_scratch);
    if !out.is_empty() {
      out = flush_out(&mut stream, out, ctx.io_timeout).await?;
    }
    if close_after_flush {
      return Some(());
    }
  }
}

#[inline(never)]
fn spawn_conn<P, K, A, S>(
  stream: TcpStream,
  tls: bool,
  accept: &Rc<A>,
  ctx: &Rc<ConnCtx<P, K>>,
  permit: hio_sync::OwnedSemaphorePermit,
  abort: &AbortToken,
) -> IoResult<()>
where
  P: TenantPlaneSpi + 'static,
  K: KvStore + Clone + 'static,
  A: Acceptor<S> + 'static,
  S: AsyncReadRent + AsyncWriteRent + 'static,
{
  let accept = Rc::clone(accept);
  let ctx = Rc::clone(ctx);
  let task_abort = abort.clone();
  try_spawn_local(cold_pin(move || async move {
    let _permit = permit;
    let transport = match select(
      cold_pin(|| accept.accept(stream, tls)),
      task_abort.aborted(),
    )
    .await
    {
      Either::Left(Ok(stream)) => stream,
      Either::Left(Err(_)) | Either::Right(()) => return,
    };
    select(
      cold_pin(|| connection(&ctx, transport, tls)),
      task_abort.aborted(),
    )
    .await;
  }))?;
  Ok(())
}

async fn accept_loop<P, K, A, S>(
  listener: TcpListener,
  tls: bool,
  accept: Rc<A>,
  ctx: Rc<ConnCtx<P, K>>,
) -> IoResult<()>
where
  P: TenantPlaneSpi + 'static,
  K: KvStore + Clone + 'static,
  A: Acceptor<S> + 'static,
  S: AsyncReadRent + AsyncWriteRent + 'static,
{
  let abort = ctx.abort.clone();
  let backoff = AcceptBackoff::new();
  loop {
    let (stream, _) = match select(listener.accept(), abort.aborted()).await {
      Either::Left(Ok(conn)) => {
        backoff.reset();
        conn
      }
      Either::Left(Err(err)) => {
        retry_accept_with(err, &backoff).await?;
        continue;
      }
      Either::Right(()) => return Ok(()),
    };
    let Ok(permit) = ctx.limit.try_acquire_owned(1) else {
      drop(stream);
      continue;
    };
    spawn_conn(stream, tls, &accept, &ctx, permit, &abort)?;
  }
}

pub struct ServeCfg {
  /// Node identifier written into usage rows.
  pub node_id: u64,
  /// Usage flush interval in milliseconds.
  pub flush_interval_ms: u64,
  /// Worker core index owning the reader leases of this listener.
  worker_core: u32,
  /// Credential refresh interval for live connections.
  refresh: Duration,
  /// Maximum encoded size of one reply.
  max_output: usize,
  /// Idle timeout of one connection read or write.
  io_timeout: Duration,
}

impl ServeCfg {
  /// Builds a worker listener configuration.
  #[must_use]
  pub fn new(node_id: u64, flush_interval_ms: u64) -> Self {
    Self {
      node_id,
      flush_interval_ms,
      worker_core: 0,
      refresh: REFRESH,
      max_output: MAX_OUTPUT,
      io_timeout: IO_TIMEOUT,
    }
  }

  /// Overrides the worker core index used for reader lease ownership.
  #[must_use]
  pub fn with_core(mut self, worker_core: u32) -> Self {
    self.worker_core = worker_core;
    self
  }

  /// Overrides the credential refresh interval for live connections.
  #[must_use]
  pub fn with_refresh(mut self, refresh: Duration) -> Self {
    self.refresh = refresh;
    self
  }

  /// Overrides the maximum encoded size of one reply.
  #[must_use]
  pub fn with_output_limit(mut self, max_output: usize) -> Self {
    self.max_output = max_output;
    self
  }

  /// Overrides the idle timeout of one connection read or write.
  #[must_use]
  pub fn with_io_timeout(mut self, io_timeout: Duration) -> Self {
    self.io_timeout = io_timeout;
    self
  }
}

/// Run one listener and one independent VALKEY collector per worker.
pub async fn serve<P: TenantPlaneSpi + 'static, K: KvStore + Clone + 'static>(
  listener: TcpListener,
  plane: Rc<P>,
  kv: K,
  sys: K,
  cfg: ServeCfg,
  stop: AbortToken,
) -> Result<(), String> {
  serve_listeners::<P, K, PlainAccept, TcpStream>(
    Listeners::new(listener, None, false, PlainAccept),
    plane,
    kv,
    sys,
    cfg,
    stop,
  )
  .await
}

/// Runs both plaintext and TLS listeners with shared parsing, authentication,
/// metering and shutdown.
pub async fn serve_listeners<P, K, A, S>(
  io: Listeners<A>,
  plane: Rc<P>,
  kv: K,
  sys: K,
  cfg: ServeCfg,
  stop: AbortToken,
) -> Result<(), String>
where
  P: TenantPlaneSpi + 'static,
  K: KvStore + Clone + 'static,
  A: Acceptor<S> + 'static,
  S: AsyncReadRent + AsyncWriteRent + 'static,
{
  let Listeners {
    plain,
    tls,
    require_tls,
    accept,
    max_connections,
  } = io;
  let refresh = cfg.refresh;
  let max_output = cfg.max_output;
  let io_timeout = cfg.io_timeout;
  Box::pin(wire_usage::run_serve::<P, K, A, S>(ServeSetup {
    plane,
    kv,
    sys,
    cfg,
    stop,
    require_tls,
    refresh,
    max_output,
    io_timeout,
    max_connections,
    accept,
    plain,
    tls,
  }))
  .await
}
