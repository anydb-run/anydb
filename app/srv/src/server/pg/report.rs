//! Admin endpoint and usage retention of one PostgreSQL topology.

use core::{cell::RefCell, net::SocketAddr, time::Duration};
use std::rc::Rc;

use anydb::EngineCtx;
use anydb_base::{TimeoutBudget, now_ms};
use anydb_net::{CoreStat as ServerStat, Shutdown};
use anydb_usage::{UsageReceiver, UsageRollup};
use hio::{
  Either,
  chan::{MAsyncRx, mpmc},
  select, spawn_local,
  sync::AbortSource,
  time::sleep,
};

use crate::{
  admin::{
    CoreStatReport, MetricsSnapshot,
    http::{AdminState, serve_with_report_and_usage},
  },
  config::DaemonCfg,
  error::Error,
};

/// Interval between in-memory usage bucket prunes.
const USAGE_PRUNE_INTERVAL: Duration = Duration::from_secs(60);
/// Milliseconds in one hour.
const HOUR_MS: u64 = 3_600_000;
/// Milliseconds in one day.
const DAY_MS: u64 = 86_400_000;

/// Builds the admin metrics snapshot of one topology.
pub(super) fn admin_snapshot(
  cfg: &DaemonCfg,
  engine: &Rc<EngineCtx>,
  infra_core_cnt: usize,
  worker_core_cnt: usize,
) -> Rc<RefCell<MetricsSnapshot>> {
  Rc::new(RefCell::new(MetricsSnapshot {
    node_id: engine.node_id,
    infra_core_cnt,
    worker_core_cnt,
    default_tenant_timeout_ms: {
      let ms = cfg.engine.default_tenant_timeout.statement_ms;
      (ms != 0).then_some(ms)
    },
    ..MetricsSnapshot::default()
  }))
}

/// Spawns the usage forwarding and retention tasks of the first worker core.
///
/// Returns the live rollup shared with the admin endpoint.
pub(super) fn spawn_usage_rollup_task(
  cfg: &DaemonCfg,
  mut usage_rx: UsageReceiver,
  stop: &Shutdown,
) -> Rc<RefCell<UsageRollup>> {
  let usage_rollup = Rc::new(RefCell::new(UsageRollup::new()));
  let forward_rollup = Rc::clone(&usage_rollup);
  let abort_src = AbortSource::new();
  let abort_tok = abort_src.token();
  let cancel_stop = stop.clone();
  spawn_local(async move {
    cancel_stop.wait().await;
    abort_src.abort();
  });
  spawn_local(async move {
    loop {
      match usage_rx.recv(TimeoutBudget::empty(), &abort_tok).await {
        Ok(Some(slice)) => {
          forward_rollup.borrow_mut().ingest(slice);
        }
        Ok(None) => {}
        Err(_) => break,
      }
    }
  });
  let prune_rollup = Rc::clone(&usage_rollup);
  let prune_stop = stop.clone();
  let hourly_day = u64::from(cfg.engine.usage_hourly_retention_day);
  let daily_month = u64::from(cfg.engine.usage_daily_retention_month);
  spawn_local(async move {
    loop {
      match select(sleep(USAGE_PRUNE_INTERVAL), prune_stop.wait()).await {
        Either::Right(()) => break,
        Either::Left(()) => {
          let now = now_ms();
          let min_hour = (now / HOUR_MS).saturating_sub(hourly_day.saturating_mul(24));
          let min_day = (now / DAY_MS).saturating_sub(daily_month.saturating_mul(30));
          prune_rollup.borrow_mut().prune_before(min_hour, min_day);
        }
      }
    }
  });
  usage_rollup
}

/// Inputs of the per-topology admin task.
pub(super) struct AdminCtx {
  /// Admin listener address.
  pub(super) admin_addr: SocketAddr,
  /// Metrics snapshot of the topology.
  pub(super) snapshot: Rc<RefCell<MetricsSnapshot>>,
  /// Engine of the first worker core.
  pub(super) engine: Rc<EngineCtx>,
  /// Per-core connection counters.
  pub(super) stat_li: Rc<RefCell<Vec<ServerStat>>>,
  /// Cross-core stat reports.
  pub(super) report_rx: MAsyncRx<mpmc::Ring<CoreStatReport>>,
  /// Live usage rollup served by `/v1/usage` and `/metrics`.
  pub(super) usage_rollup: Rc<RefCell<UsageRollup>>,
  /// Shutdown latch shared with the workers.
  pub(super) stop: Shutdown,
  /// First fatal admin failure, observed by the owning worker.
  pub(super) error: Rc<RefCell<Option<Error>>>,
}

/// Spawns the admin endpoint and records its first fatal failure.
pub(super) fn spawn_admin(ctx: AdminCtx) {
  spawn_local(async move {
    if let Err(err) = serve_with_report_and_usage(
      ctx.admin_addr,
      AdminState::new(
        ctx.snapshot,
        Some(Rc::clone(&ctx.engine.metric)),
        Some(ctx.stat_li),
        Some(ctx.report_rx),
        Some(ctx.usage_rollup),
      ),
      ctx.stop.clone(),
    )
    .await
    {
      {
        let mut slot = ctx.error.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
      }
      ctx.stop.trigger();
    }
  });
}
