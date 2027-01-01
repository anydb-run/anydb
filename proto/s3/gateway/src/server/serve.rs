//! Shared S3 accept loop, shutdown bridge, and cleanup sweep.

use core::{net::SocketAddr, time::Duration};
use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use hio::{
  Either, select, spawn_local,
  srv::{Ctx, Layer, Response, Router, Service},
  tcp::{TcpListener, TcpStream},
  time::sleep,
};
use hio_exec::cold_pin;
use hio_trait::IoResult;

use super::{
  BoundS3Server, NoopQuotaLease, NoopUsageSink, S3Gateway, S3GatewayCfg, S3GatewayHooks,
  S3QuotaLeaseSpi, S3UsageSink,
};
use crate::{
  direct_file::{DirectFileBody, DirectFileDuplicate},
  error::{S3ErrCode, S3Error, S3Result},
};

struct S3Layer;

struct S3Service<C> {
  _inner: C,
}

impl<C> Layer<C> for S3Layer {
  type Service = S3Service<C>;

  fn wrap(&self, inner: C) -> Self::Service {
    S3Service { _inner: inner }
  }
}

impl<B, O, S, L, C> Service<S3Gateway<B, O, S, L>> for S3Service<C>
where
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
  C: Service<S3Gateway<B, O, S, L>>,
  DirectFileDuplicate<O>: DirectFileBody,
{
  async fn call(&self, ctx: Ctx<S3Gateway<B, O, S, L>>) -> Response {
    #[cfg(debug_assertions)]
    {
      cold_pin(|| ctx.state().dispatch(&ctx)).await
    }
    #[cfg(not(debug_assertions))]
    {
      ctx.state().dispatch(&ctx).await
    }
  }
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> BoundS3Server<B, O, S, L>
where
  DirectFileDuplicate<O>: DirectFileBody,
{
  /// Serves incoming S3 HTTP/1.1 connections until `stop` or the server shutdown latch triggers.
  pub async fn serve(self) -> IoResult<()> {
    self
      .serve_with_accept(async |listener, draining| {
        if draining {
          Ok(None)
        } else {
          listener.accept().await.map(Some)
        }
      })
      .await
  }

  /// Serves a shared listener with a core-local accept operation. The operation
  /// must be cancellation-safe and return streams adopted on this runtime.
  /// When draining, return only queued handoffs, then `None`.
  pub async fn serve_with_accept<A>(self, accept_next: A) -> IoResult<()>
  where
    A: AsyncFnMut(&TcpListener, bool) -> IoResult<Option<(TcpStream, SocketAddr)>>,
  {
    let sweep_stop = Shutdown::new();
    let task_stop = sweep_stop.clone();
    let stop_sweep = self.stop;
    let sweep_task = self.gateway.cfg.cleanup_sweep_interval.map(|interval| {
      let sweep_store = Rc::clone(&self.gateway.store);
      let step = interval.max(Duration::from_millis(1));
      spawn_local(cold_pin(move || async move {
        let should_stop = || task_stop.hit() || stop_sweep.hit();
        loop {
          if should_stop()
            || matches!(
              select(select(task_stop.wait(), stop_sweep.wait()), sleep(step)).await,
              Either::Left(_)
            )
          {
            break;
          }
          if let Err(err) = sweep_store
            .sweep_pending_cleanups_with_stop(None, &should_stop)
            .await
          {
            log::warn!("s3 background cleanup sweep failed: {err}");
          }
          if !should_stop()
            && let Err(err) = sweep_store
              .compact_low_live_packs_with_stop(50, 8, &should_stop)
              .await
          {
            log::warn!("s3 background pack compaction failed: {err}");
          }
          if !should_stop()
            && let Err(err) = sweep_store.sweep_lifecycle_with_stop(&should_stop).await
          {
            log::warn!("s3 background lifecycle sweep failed: {err}");
          }
          if !should_stop() {
            sweep_store.obj.flush_stat_deltas().await;
          }
        }
      }))
    });
    let shutdown_store = Rc::clone(&self.gateway.store);
    let router = Router::with_state(self.gateway).layer(S3Layer);
    let res = self.server.serve_with_accept(router, accept_next).await;
    sweep_stop.trigger();
    if let Some(task) = sweep_task
      && let Err(err) = task.await
    {
      log::warn!("s3 background cleanup sweep task failed: {err}");
    }
    shutdown_store.obj.flush_stat_deltas().await;
    res
  }
}

/// Synchronously binds the S3 HTTP/1.1 gateway on `addr` inside the active `hio` runtime.
pub fn bind_s3_gateway<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
>(
  addr: SocketAddr,
  kv: B,
  obj: O,
  cfg: S3GatewayCfg,
  stop: Shutdown,
) -> S3Result<BoundS3Server<B, O, NoopUsageSink, NoopQuotaLease>> {
  S3Gateway::new(kv, obj, cfg)?.bind(addr, stop)
}

/// Synchronously binds the S3 HTTP/1.1 gateway with explicit static usage and quota hooks.
pub fn bind_s3_gateway_with_hooks<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
>(
  addr: SocketAddr,
  kv: B,
  obj: O,
  cfg: S3GatewayCfg,
  stop: Shutdown,
  hooks: S3GatewayHooks<S, L>,
) -> S3Result<BoundS3Server<B, O, S, L>> {
  S3Gateway::new_with_hooks(kv, obj, cfg, hooks)?.bind(addr, stop)
}

/// Binds and serves the S3 HTTP/1.1 gateway on `addr` until `stop` triggers.
pub async fn serve_s3<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
>(
  addr: SocketAddr,
  kv: B,
  obj: O,
  cfg: S3GatewayCfg,
  stop: Shutdown,
) -> S3Result<()>
where
  DirectFileDuplicate<O>: DirectFileBody,
{
  let bound = bind_s3_gateway(addr, kv, obj, cfg, stop)?;
  bound
    .serve()
    .await
    .map_err(|err| S3Error::new(S3ErrCode::InternalError, err.to_string()))
}
