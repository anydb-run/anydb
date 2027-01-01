//! Worker metering helper and the VALKEY collector pump.

use core::time::Duration;
use std::{rc::Rc, time::Instant};

use anydb_base::{RawUsageDelta, TimeoutBudget, now_ms};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::EngineId;
use anydb_usage::{KvUsageStore, boot_epoch_from, channel_pair};
use anydb_usage_worker::FLUSH_INTERVAL_MS;
use hio::{
  Either, ReclaimId,
  buf::{AsyncReadRent, AsyncWriteRent},
  select,
  time::{sleep, try_now_ns},
  r#trait::ReclaimHook,
  try_register_reclaim, unregister_reclaim,
};
use hio_sync::{AbortSource, Semaphore};

use super::{Acceptor, ConnCtx, ServeSetup, accept_loop};
use crate::{
  METERING_ENABLED, Meter, Session, UsageDelta, blocking,
  pubsub::{PubSubHub, PubSubLimits},
  replica::ReaderBoard,
  tracking::{TrackingHub, TrackingLimits},
};

pub(super) struct MeteredUsage<'a> {
  meter: &'a Meter,
  acc: UsageDelta,
}

impl<'a> MeteredUsage<'a> {
  pub(super) fn new(meter: &'a Meter) -> Self {
    Self {
      meter,
      acc: UsageDelta::new(),
    }
  }

  pub(super) fn prepare(&mut self, session: &Session) {
    let now = if METERING_ENABLED { now_ms() } else { 0 };
    self
      .acc
      .prepare(self.meter, session.org, session.resource, session.user, now);
  }

  pub(super) fn add_bytes(&mut self, read_byte: u64, write_byte: u64) {
    self.acc.add_bytes(read_byte, write_byte);
  }

  pub(super) fn delta_mut(&mut self) -> &mut RawUsageDelta {
    self.acc.delta_mut()
  }

  pub(super) fn settle(&mut self) {
    self.acc.settle(self.meter);
  }
}

impl Drop for MeteredUsage<'_> {
  fn drop(&mut self) {
    self.settle();
  }
}

struct ReadPoolReclaim;

impl ReclaimHook for ReadPoolReclaim {
  fn on_reclaim(&self, now_ns: u64) {
    super::trim_read_pool(now_ns);
  }

  fn has_reclaim(&self) -> bool {
    super::has_read_pool_reclaim()
  }
}

struct ReclaimGuard(Option<ReclaimId>);

impl Drop for ReclaimGuard {
  fn drop(&mut self) {
    if let Some(id) = self.0.take() {
      unregister_reclaim(id);
    }
    if let Some(now_ns) = try_now_ns() {
      super::trim_read_pool(now_ns);
    }
  }
}

pub(super) async fn run_serve<P, K, A, S>(setup: ServeSetup<P, K, A>) -> Result<(), String>
where
  P: TenantPlaneSpi + 'static,
  K: KvStore + Clone + 'static,
  A: Acceptor<S> + 'static,
  S: AsyncReadRent + AsyncWriteRent + 'static,
{
  let ServeSetup {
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
  } = setup;
  if max_connections == 0 {
    return Err(String::from("max_connections must be greater than zero"));
  }
  if max_output == 0 {
    return Err(String::from("max_output must be greater than zero"));
  }
  let max_connections = max_connections.min(hio_sync::MAX_PERMIT);
  let reclaim_id = match try_register_reclaim(Rc::new(ReadPoolReclaim)) {
    Ok(id) => Some(id),
    Err(err) => {
      log::debug!("anydb: valkey failed to register read pool reclaim hook: {err}");
      None
    }
  };
  let _reclaim_guard = ReclaimGuard(reclaim_id);
  let (tx, rx) = channel_pair(64);
  let epoch = boot_epoch_from(anydb_base::random_fill).map_err(|err| err.to_string())?;
  let mut collector = rx.into_collector_with_id(cfg.node_id, epoch, EngineId::VALKEY);
  let store = KvUsageStore::new(sys).with_engine(EngineId::VALKEY, kv.clone());
  let board = ReaderBoard::new(cfg.node_id, cfg.worker_core);
  let board_kv = kv.clone();
  let board_pump = board.clone();
  let meter = Rc::new(Meter::new(tx.sink()));
  let ctx = Rc::new(ConnCtx {
    plane,
    kv,
    meter: Rc::clone(&meter),
    abort: stop.clone(),
    require_tls,
    refresh,
    max_output,
    io_timeout,
    limit: Rc::new(Semaphore::new(max_connections)),
    board,
    pubsub: PubSubHub::new(PubSubLimits::default()),
    tracking: TrackingHub::new(TrackingLimits::default()),
    waiters: blocking::waiter_hub(),
  });
  let accept = Rc::new(accept);
  let plain_loop = accept_loop::<P, K, A, S>(plain, false, Rc::clone(&accept), Rc::clone(&ctx));
  let listen = async move {
    match tls {
      Some(listener) => {
        let tls_loop = accept_loop::<P, K, A, S>(listener, true, accept, Rc::clone(&ctx));
        match select(plain_loop, tls_loop).await {
          Either::Left(result) | Either::Right(result) => result,
        }
      }
      None => plain_loop.await,
    }
  };
  let drain = AbortSource::new();
  let interval = Duration::from_millis(cfg.flush_interval_ms.max(1));
  let handoff = Duration::from_millis(FLUSH_INTERVAL_MS);
  let pump = async {
    let mut next_handoff = Instant::now() + handoff;
    loop {
      let now = Instant::now();
      let wait = next_handoff
        .saturating_duration_since(now)
        .min(collector.flush_in(now, interval).unwrap_or(Duration::MAX));
      if matches!(select(sleep(wait), stop.aborted()).await, Either::Right(())) {
        break;
      }
      let now = Instant::now();
      if now >= next_handoff {
        meter.flush();
        let _ = board_pump.refresh(&board_kv, anydb_base::now_ms()).await;
        next_handoff = now + handoff;
      }
      let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(30)), None, None);
      if let Err(err) = collector
        .flush_ready(&store, interval, false, budget, &stop)
        .await
      {
        log::debug!("anydb: valkey periodic usage flush failed: {err}");
      }
    }
  };
  let result = match select(listen, pump).await {
    Either::Left(result) => result.map_err(|err| err.to_string()),
    Either::Right(()) => Ok(()),
  };
  collector.finish_input();
  meter.shutdown().await.map_err(|e| e.to_string())?;
  let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(30)), None, None);
  collector
    .flush_ready(&store, interval, true, budget, &drain.token())
    .await
    .map_err(|e| e.to_string())?;
  result
}
