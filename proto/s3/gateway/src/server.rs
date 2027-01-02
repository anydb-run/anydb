//! Per-core `!Send` asynchronous S3 HTTP/1.1 gateway built on `hio::srv`.

mod cold;
mod serve;

use core::{cell::Cell, net::SocketAddr, time::Duration};
use std::{net::TcpListener as StdTcpListener, rc::Rc};

use anydb_net::Shutdown;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use hio::{
  PlatDriver, current_net_core,
  srv::{Ctx, Method, RawServer, Response, Server, SrvCfg},
  tcp::TcpListener,
  time::timeout,
};
use hio_exec::{cold::debug_cold_pin, cold_pin};
use hio_trait::IoResult;

pub use crate::checksum::SseKeyProvider;
use crate::{
  auth::{
    QueryParams, S3Route, anonymous_session_for_target, parse_s3_route, validate_query_params,
  },
  bucket_cors::CorsRespHint,
  direct_file::{DirectFileBody, DirectFileDuplicate},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{DEFAULT_STREAM_RANGE_WINDOW_BYTE, S3Store},
  object::PutStreamTarget,
  object_get::ObjectGetReq,
  policy_eval::CallerSession,
  post_object::{PostObjectReq, parse_single_multipart_content_type},
  sigv4::{SigV4AuthOpts, authenticate_sigv4_stream_or_anon},
  sigv4_chunked::ReqPayloadStream,
  usage_quota::{
    NoopQuotaLease, NoopUsageSink, S3QuotaLeaseSpi, S3QuotaLedger, S3UsageAccumulator, S3UsageSink,
  },
};

const DEFAULT_MAX_S3_BODY_LEN: usize = if usize::BITS >= 64 {
  5 * 1024 * 1024 * 1024
} else {
  usize::MAX
};
const MAX_CTRL_BODY_LEN: usize = 16 * 1024 * 1024;

/// Tuning configuration for the per-core S3 HTTP/1.1 gateway.
#[derive(Debug, Clone)]
pub struct S3GatewayCfg {
  /// Optional base domain enabling virtual-hosted-style `<bucket>.<base_domain>` routing.
  pub base_domain: Option<String>,
  /// Maximum accepted HTTP request head size in bytes.
  pub max_head_len: usize,
  /// Maximum accepted single-request body size in bytes.
  pub max_body_len: usize,
  /// Total deadline for receiving one complete HTTP request head.
  pub head_timeout: Duration,
  /// Total deadline for receiving one HTTP request body.
  pub body_timeout: Duration,
  /// Per-read idle timeout protecting keep-alive connections from slow clients.
  pub read_timeout: Option<Duration>,
  /// Outer deadline bounding authentication and dispatch of one S3 request (`None` disables).
  pub request_timeout: Option<Duration>,
  /// Graceful drain window on shutdown.
  pub drain_timeout: Duration,
  /// Allowed SigV4 clock skew in seconds (`None` disables skew enforcement).
  pub max_skew_secs: Option<u64>,
  /// Upper bound on a verified `Range` read. Each window is limited to 4 MiB.
  pub stream_range_window_bytes: u64,
  /// Logical worker core id partitioning `x-amz-request-id` across cores.
  pub core_id: u16,
  /// Interval for background `sweep_pending_cleanups` runs (`None` disables background sweeps).
  ///
  /// In multi-core deployments only the designated coordinator core should set `Some(interval)`;
  /// non-coordinator worker cores should set `None` to avoid redundant full-range scans.
  pub cleanup_sweep_interval: Option<Duration>,
  /// Optional key wrapper configuration enabling `SSE-S3` (`AES256`) and `SSE-KMS` (`aws:kms`).
  /// When `None`, `ANYDB_SSE_S3_MASTER_KEY` is inspected; if unset, `AES256`/`aws:kms` fail closed.
  pub sse_key_provider: Option<SseKeyProvider>,
  /// Maximum age of cached tenant gate CDC state before refreshing (`None` uses plane default).
  pub gate_stale_limit: Option<Duration>,
}

impl Default for S3GatewayCfg {
  fn default() -> Self {
    Self {
      base_domain: None,
      max_head_len: 16 * 1024,
      max_body_len: DEFAULT_MAX_S3_BODY_LEN,
      head_timeout: Duration::from_secs(10),
      body_timeout: Duration::from_secs(60),
      read_timeout: Some(Duration::from_secs(30)),
      request_timeout: Some(Duration::from_secs(60)),
      drain_timeout: Duration::from_secs(10),
      max_skew_secs: Some(900),
      stream_range_window_bytes: DEFAULT_STREAM_RANGE_WINDOW_BYTE,
      core_id: 0,
      cleanup_sweep_interval: Some(Duration::from_secs(30)),
      sse_key_provider: None,
      gate_stale_limit: None,
    }
  }
}

/// Per-core `!Send` S3 protocol dispatcher.
pub struct S3Gateway<B: KvStore, O, S = NoopUsageSink, L = NoopQuotaLease> {
  store: Rc<S3Store<B, O, S, L>>,
  cfg: S3GatewayCfg,
  req_seq: Cell<u64>,
}

/// Optional usage and quota lease hooks passed to [`bind_s3_gateway_with_hooks`].
pub struct S3GatewayHooks<S, L> {
  /// Per-core incremental usage accumulator.
  pub usage: Rc<S3UsageAccumulator<S>>,
  /// Per-core hard quota and credit lease ledger.
  pub quota: Rc<S3QuotaLedger<L>>,
}

impl<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + ObjStreamStore + Clone + 'static>
  S3Gateway<B, O, NoopUsageSink, NoopQuotaLease>
{
  /// Creates an S3 gateway backed by `kv` and `obj`.
  pub fn new(kv: B, obj: O, cfg: S3GatewayCfg) -> S3Result<Self> {
    Self::new_with_hooks(
      kv,
      obj,
      cfg,
      S3GatewayHooks {
        usage: Rc::new(S3UsageAccumulator::default()),
        quota: Rc::new(S3QuotaLedger::default()),
      },
    )
  }
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Gateway<B, O, S, L>
{
  /// Creates an S3 gateway with custom static-dispatched usage and quota hooks.
  pub fn new_with_hooks(
    kv: B,
    obj: O,
    cfg: S3GatewayCfg,
    hooks: S3GatewayHooks<S, L>,
  ) -> S3Result<Self> {
    let provider = match &cfg.sse_key_provider {
      Some(p) => p.clone(),
      None => SseKeyProvider::from_env()?,
    };
    let store = Rc::new(S3Store::new_with_hooks(kv, obj, hooks.usage, hooks.quota)?);
    store.set_stream_range_window_bytes(cfg.stream_range_window_bytes);
    if let Some(limit) = cfg.gate_stale_limit {
      store.plane.set_stale_limit(limit);
    }
    store.set_sse_provider(provider);
    Ok(Self {
      store,
      cfg,
      req_seq: Cell::new(0),
    })
  }

  /// Binds a dedicated per-core listener on kernels supporting port reuse.
  pub fn bind(self, addr: SocketAddr, stop: Shutdown) -> S3Result<BoundS3Server<B, O, S, L>> {
    self.bound(TcpListener::bind_reused(current_net_core(), addr), stop)
  }

  /// Adopts a descriptor sharing an existing accept queue with other cores.
  pub fn on_listener(
    self,
    listener: StdTcpListener,
    stop: Shutdown,
  ) -> S3Result<BoundS3Server<B, O, S, L>> {
    self.bound(TcpListener::from_std(current_net_core(), listener), stop)
  }

  fn bound(
    self,
    listener: IoResult<TcpListener>,
    stop: Shutdown,
  ) -> S3Result<BoundS3Server<B, O, S, L>> {
    let listener =
      listener.map_err(|err| S3Error::new(S3ErrCode::InternalError, err.to_string()))?;
    let cfg = &self.cfg;
    let srv_cfg = SrvCfg::new()
      .with_max_head_len(cfg.max_head_len)
      .with_max_body_len(cfg.max_body_len)
      .with_stream_body(true)
      .with_head_timeout(cfg.head_timeout)
      .with_body_timeout(cfg.body_timeout)
      .with_read_timeout(cfg.read_timeout)
      .with_drain_timeout(cfg.drain_timeout);
    let server = Server::with_listener(listener)
      .cfg(srv_cfg)
      .with_abort_token(stop.abort_token())
      .into_inner()
      .with_send_file();
    Ok(BoundS3Server {
      server,
      gateway: self,
      stop,
    })
  }

  /// Borrows the underlying [`S3Store`].
  #[must_use]
  pub fn store(&self) -> &S3Store<B, O, S, L> {
    &self.store
  }

  /// Dispatches one HTTP/1.1 request and returns an S3 response or XML error.
  pub async fn dispatch(&self, ctx: &Ctx<Self>) -> Response
  where
    DirectFileDuplicate<O>: DirectFileBody,
  {
    let seq = self.req_seq.get().wrapping_add(1).max(1);
    self.req_seq.set(seq);
    let req_id = format!("req-{:04x}-{seq:016x}", self.cfg.core_id);
    let handle = async {
      let mut cors_hint = CorsRespHint::Unauthenticated;
      let resp = match self.dispatch_inner(ctx, seq, &mut cors_hint).await {
        Ok(resp) => resp.header("x-amz-request-id", req_id.clone()),
        Err(err) => err.into_response(ctx.method(), ctx.head().path(), &req_id),
      };
      if ctx.method() != Method::Options && ctx.header("origin").is_some_and(|o| !o.is_empty()) {
        return cold_pin(|| {
          self
            .store
            .apply_cors_for_response(ctx, self.cfg.base_domain.as_deref(), cors_hint, resp)
        })
        .await;
      }
      resp
    };
    match self.cfg.request_timeout {
      Some(dur) => match timeout(dur, handle).await {
        Ok(resp) => resp,
        Err(_) => S3Error::new(S3ErrCode::RequestTimeout, "S3 request timed out").into_response(
          ctx.method(),
          ctx.head().path(),
          &req_id,
        ),
      },
      None => handle.await,
    }
  }

  async fn dispatch_inner(
    &self,
    ctx: &Ctx<Self>,
    trace_id: u64,
    cors_hint: &mut CorsRespHint,
  ) -> S3Result<Response>
  where
    DirectFileDuplicate<O>: DirectFileBody,
  {
    if ctx.method() == Method::Options {
      return cold_pin(|| {
        self
          .store
          .handle_cors_preflight(ctx, self.cfg.base_domain.as_deref())
      })
      .await;
    }

    let query = QueryParams::parse(ctx.query())?;
    let mut route_opt: Option<S3Route> = None;
    if ctx.method() == Method::Post
      && !query.has("delete")
      && ctx.header("authorization").is_none()
      && !query.has("x-amz-algorithm")
      && let Some(ct) = parse_single_multipart_content_type(ctx)?
    {
      let route = parse_s3_route(
        ctx.header("host"),
        ctx.head().path(),
        self.cfg.base_domain.as_deref(),
      )?;
      if let (Some(bucket), None) = (route.target.bucket.as_deref(), route.target.key.as_deref()) {
        validate_query_params(Method::Post, false, &query)?;
        return cold_pin(|| {
          self.dispatch_post_form(
            ctx,
            PostFormDispatchReq {
              tenant_slug: route.tenant_slug.as_deref(),
              content_type: &ct,
              bucket,
              trace_id,
            },
            cors_hint,
          )
        })
        .await;
      }
      route_opt = Some(route);
    }

    let route = match route_opt {
      Some(route) => route,
      None => parse_s3_route(
        ctx.header("host"),
        ctx.head().path(),
        self.cfg.base_domain.as_deref(),
      )?,
    };
    let auth_opt = debug_cold_pin(|| {
      authenticate_sigv4_stream_or_anon(
        ctx,
        &query,
        self.store.plane(),
        SigV4AuthOpts {
          max_skew_secs: self.cfg.max_skew_secs,
          trace_id,
          base_domain: self.cfg.base_domain.as_deref(),
          route: &route,
        },
      )
    })
    .await?;
    let explicit_tid = if ctx.header("x-anydb-tenant").is_some_and(|s| !s.is_empty())
      || route.tenant_slug.is_some()
    {
      match cold_pin(|| {
        self
          .store
          .resolve_explicit_cors_tenant(ctx, route.tenant_slug.as_deref())
      })
      .await
      {
        Ok(tid) => tid,
        Err(err) => {
          *cors_hint = CorsRespHint::Suppress;
          return Err(err);
        }
      }
    } else {
      None
    };
    let target = route.target;
    let (session, is_anonymous, payload_stream, scoped_max_bytes) = match auth_opt {
      Some((s, stream, max_bytes)) => (s, false, stream, max_bytes),
      None => (
        anonymous_session_for_target(
          &ctx.method(),
          target.bucket.is_some(),
          target.key.is_some(),
          &query,
          explicit_tid,
          trace_id,
        )?,
        true,
        ReqPayloadStream::with_prebuffered(Vec::new()),
        None,
      ),
    };
    let caller = if is_anonymous {
      CallerSession::anonymous(&session)
    } else {
      CallerSession::signed(&session)
    };
    if let Some(tid) = explicit_tid
      && tid != session.tenant_id
    {
      *cors_hint = CorsRespHint::Suppress;
      return Err(S3Error::new(
        S3ErrCode::AccessDenied,
        "virtual host tenant does not match credentials",
      ));
    }

    let has_origin = ctx.header("origin").is_some_and(|o| !o.is_empty());
    if let Some(b) = target.bucket.as_deref() {
      if has_origin {
        *cors_hint = CorsRespHint::Resolved(session.tenant_id, b.to_owned());
      }
      validate_query_params(ctx.method(), target.key.is_some(), &query)?;
    } else if has_origin {
      *cors_hint = CorsRespHint::TenantOnly(session.tenant_id);
    }

    let store = &self.store;
    let max_body = Some(self.cfg.max_body_len as u64);
    let is_streaming_upload = matches!(
      (ctx.method(), target.bucket.as_deref(), target.key.as_deref()),
      (Method::Put, Some(_), Some(_))
        if !query.has("tagging")
          && !query.has("retention")
          && !query.has("legal-hold")
          && ctx.header("x-amz-copy-source").is_none()
    );
    let (mut payload_opt, ctrl_body) = if is_streaming_upload {
      (Some(payload_stream), Vec::new())
    } else {
      (
        None,
        debug_cold_pin(|| payload_stream.collect_bounded(MAX_CTRL_BODY_LEN)).await?,
      )
    };
    let body_slice = ctrl_body.as_slice();

    match (
      ctx.method(),
      target.bucket.as_deref(),
      target.key.as_deref(),
    ) {
      (Method::Put, Some(b), Some(k))
        if !query.has("tagging")
          && !query.has("retention")
          && !query.has("legal-hold")
          && query.get("uploadId").is_none()
          && ctx.header("x-amz-copy-source").is_none() =>
      {
        let stream = payload_opt
          .take()
          .ok_or_else(|| S3Error::new(S3ErrCode::InternalError, "missing streaming upload body"))?;
        debug_cold_pin(|| {
          store.put_object_stream(
            ctx,
            &session,
            PutStreamTarget { bucket: b, key: k },
            max_body,
            stream,
          )
        })
        .await
      }
      (m @ (Method::Get | Method::Head), Some(b), Some(k))
        if m == Method::Head
          || (!query.has("tagging")
            && !query.has("retention")
            && !query.has("legal-hold")
            && !query.has("attributes")
            && query.get("uploadId").is_none()) =>
      {
        debug_cold_pin(|| {
          store.get_or_head_object_caller(ObjectGetReq {
            ctx,
            caller,
            bucket: b,
            key: k,
            query: &query,
            is_head: m == Method::Head,
          })
        })
        .await
      }
      (Method::Delete, Some(b), Some(k))
        if !query.has("tagging") && query.get("uploadId").is_none() =>
      {
        debug_cold_pin(|| store.delete_object(ctx, &session, b, k, &query)).await
      }
      _ => {
        cold_pin(|| {
          self.dispatch_cold(ColdDispatchReq {
            ctx,
            caller,
            bucket: target.bucket.as_deref(),
            key: target.key.as_deref(),
            query: &query,
            body: body_slice,
            payload: &mut payload_opt,
            scoped_max_bytes,
          })
        })
        .await
      }
    }
  }

  #[inline(never)]
  async fn dispatch_post_form(
    &self,
    ctx: &Ctx<Self>,
    req: PostFormDispatchReq<'_>,
    cors_hint: &mut CorsRespHint,
  ) -> S3Result<Response> {
    let explicit_tid = match self
      .store
      .resolve_explicit_cors_tenant(ctx, req.tenant_slug)
      .await
    {
      Ok(tid) => tid,
      Err(err) => {
        *cors_hint = CorsRespHint::Suppress;
        return Err(err);
      }
    };
    debug_cold_pin(|| {
      self.store.post_object_form(
        ctx,
        PostObjectReq {
          content_type: req.content_type,
          bucket: req.bucket,
          explicit_tid,
          base_domain: self.cfg.base_domain.as_deref(),
          max_skew_secs: self.cfg.max_skew_secs,
          trace_id: req.trace_id,
        },
        cors_hint,
      )
    })
    .await
  }
}

struct PostFormDispatchReq<'a> {
  tenant_slug: Option<&'a str>,
  content_type: &'a str,
  bucket: &'a str,
  trace_id: u64,
}

pub(super) struct ColdDispatchReq<'a, G> {
  pub(super) ctx: &'a Ctx<G>,
  pub(super) caller: CallerSession<'a>,
  pub(super) bucket: Option<&'a str>,
  pub(super) key: Option<&'a str>,
  pub(super) query: &'a QueryParams,
  pub(super) body: &'a [u8],
  pub(super) payload: &'a mut Option<ReqPayloadStream>,
  pub(super) scoped_max_bytes: Option<u64>,
}

/// Bound S3 HTTP/1.1 listener ready to drive its accept loop.
pub struct BoundS3Server<B: KvStore, O, S = NoopUsageSink, L = NoopQuotaLease> {
  server: RawServer<PlatDriver>,
  gateway: S3Gateway<B, O, S, L>,
  stop: Shutdown,
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> BoundS3Server<B, O, S, L>
{
  /// Returns the bound socket address (useful when binding port `0`).
  pub fn local_addr(&self) -> IoResult<SocketAddr> {
    self.server.local_addr()
  }

  /// Borrows the underlying [`S3Store`] (for wiring usage/quota queries or explicit flush).
  #[must_use]
  pub fn store(&self) -> &S3Store<B, O, S, L> {
    self.gateway.store()
  }

  /// Returns a clone of the cooperative shutdown latch bound to this server.
  #[must_use]
  pub fn shutdown(&self) -> Shutdown {
    self.stop.clone()
  }
}

pub use serve::{bind_s3_gateway, bind_s3_gateway_with_hooks, serve_s3};
