//! Worker sink to Infra collector channel round-trip and store flush.

pub mod support;
use core::cell::{Cell, RefCell};
use std::time::{Duration, Instant};

use anydb_base::{
  DatabaseId, EngineKind, Error as BaseError, KeyRange, OrgId, RoleId, TimeoutBudget, UsageSlice,
};
use anydb_engine_spi::UsageSinkSpi;
use anydb_usage::{
  Error, FlushToken, UsageKey, UsageRow, UsageStore, UsageTarget, channel, decode_value,
};
use hio::{Either, MockRuntime};
use hio_sync::{AbortSource, AbortToken, Notify};
use support::MemoryUsageStore;

fn slice(cpu_us: u64, window_start_ms: u64) -> UsageSlice {
  engine_slice(EngineKind::Pg, cpu_us, window_start_ms)
}

fn engine_slice(engine: EngineKind, cpu_us: u64, window_start_ms: u64) -> UsageSlice {
  let mut slice = UsageSlice::new(engine, 1, OrgId::new(5), DatabaseId::new(6), RoleId::new(7));
  slice.sql_cpu_us = cpu_us;
  slice.window_start_ms = window_start_ms;
  slice
}

fn engine_hourly_cpu(store: &MemoryUsageStore, engine: EngineKind, bucket: u64) -> Option<u64> {
  store.row_li().into_iter().find_map(|row| {
    let (table, key, found) = anydb_usage::decode_engine_key(&row.key)?;
    if row.target != UsageTarget::Engine(engine)
      || table != anydb_usage::SYS_USAGE_ENGINE_HOURLY
      || key.engine != engine
      || found != bucket
    {
      return None;
    }
    decode_value(&row.value).ok().map(|value| value.sql_cpu_us)
  })
}

fn org_hourly_cpu(store: &MemoryUsageStore, org_id: u64, bucket: u64) -> Option<u64> {
  store.row_li().into_iter().find_map(|row| {
    if row.target != UsageTarget::Sys {
      return None;
    }
    let part = anydb_usage::decode_org_key(&row.key)?;
    if part.table_id != anydb_usage::SYS_USAGE_ORG_HOURLY
      || part.org_id != org_id
      || part.bucket != bucket
    {
      return None;
    }
    anydb_usage::decode_total_value(&row.value)
      .ok()
      .map(|value| value.sql_cpu_us)
  })
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  let source = AbortSource::new();
  let token = source.token();
  (TimeoutBudget::empty(), token)
}

#[test]
fn sink_forward_slice_and_collector_aggregate() {
  let (sink, mut collector) = channel(8);
  assert!(sink.record_slice(slice(10, 1_000)));
  assert!(sink.record_slice(slice(20, 2_000)));
  // Ignored slices are accepted but never occupy the ring.
  assert!(sink.record_slice(UsageSlice::default()));
  assert!(sink.record_slice(slice(0, 1_000)));
  assert_eq!(sink.dropped_cnt(), 0);
  assert_eq!(collector.drain(), 2);

  let key = UsageKey::new(
    EngineKind::Pg,
    1,
    OrgId::new(5),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  assert_eq!(
    collector
      .rollup()
      .hourly_for(key, 0)
      .expect("hour bucket")
      .sql_cpu_us,
    30
  );
}

#[test]
fn clone_sink_share_the_ring_with_independent_drop_counter() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(1);
    let second = sink.clone_sink();
    assert!(sink.record_slice(slice(10, 1_000)));
    assert!(!second.record_slice(slice(20, 1_000)));
    assert_eq!(sink.dropped_cnt(), 0);
    assert_eq!(second.dropped_cnt(), 1);
    assert_eq!(collector.drain(), 1);
  });
}

#[test]
fn flush_persist_every_pending_row() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    sink.record_slice(slice(10, 1_000));
    sink.record_slice(slice(20, 3_600_000));
    let store = MemoryUsageStore::new();
    let (budget, token) = budget_and_abort();
    assert_eq!(
      collector
        .flush(&store, budget, &token)
        .await
        .expect("first flush"),
      8
    );
    assert_eq!(store.len(), 8);
    assert!(collector.rollup().is_empty());
    assert_eq!(
      collector
        .flush(&store, budget, &token)
        .await
        .expect("second flush"),
      0
    );
  });
}

#[test]
fn repeated_flush_merge_into_the_same_bucket() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    let store = MemoryUsageStore::new();
    let (budget, token) = budget_and_abort();
    sink.record_slice(slice(10, 1_000));
    assert_eq!(
      collector
        .flush(&store, budget, &token)
        .await
        .expect("first flush"),
      5
    );
    sink.record_slice(slice(20, 2_000));
    assert_eq!(
      collector
        .flush(&store, budget, &token)
        .await
        .expect("second flush"),
      4
    );

    let engine_key = UsageKey::new(
      EngineKind::Pg,
      1,
      OrgId::new(5),
      DatabaseId::new(6),
      RoleId::new(7),
    );
    let row_li = store.row_li();
    let hourly = row_li
      .iter()
      .find(|row| {
        row.target == UsageTarget::Engine(EngineKind::Pg)
          && anydb_usage::decode_engine_key(&row.key).is_some_and(|(table, key, bucket)| {
            table == anydb_usage::SYS_USAGE_ENGINE_HOURLY && key == engine_key && bucket == 0
          })
      })
      .expect("hourly row");
    assert_eq!(decode_value(&hourly.value).expect("value").sql_cpu_us, 30);
  });
}

#[test]
fn sendable_receiver_delivers_one_slice_then_reports_closed() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sender, mut receiver) = anydb_usage::channel_pair(4);
    assert!(sender.sink().record_slice(slice(12, 1_000)));
    let (budget, token) = budget_and_abort();
    let got = receiver
      .recv(budget, &token)
      .await
      .expect("recv")
      .expect("delivered slice");
    assert_eq!(got.sql_cpu_us, 12);
    drop(sender);
    assert!(matches!(
      receiver.recv(budget, &token).await,
      Err(Error::ChannelClosed)
    ));
  });
}

#[test]
fn sendable_receiver_rejects_flush_without_a_durable_store() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sender, mut receiver) = anydb_usage::channel_pair(4);
    let sink = sender.sink();
    let (budget, token) = budget_and_abort();
    let (flush_res, ()) = hio::join(sink.flush(), async {
      assert!(
        receiver
          .recv(budget, &token)
          .await
          .expect("recv handshake")
          .is_none()
      );
    })
    .await;
    assert!(
      matches!(flush_res, Err(BaseError::Protocol(_))),
      "a plain receiver must never confirm a durable flush"
    );
  });
}

#[test]
fn channel_pair_mirrors_every_slice_during_flush() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sender, receiver) = anydb_usage::channel_pair(8);
    let sink = sender.sink();
    assert!(sink.record_slice(slice(10, 1_000)));
    let mut internal = slice(30, 1_000).with_internal(true);
    internal.org_id = 0;
    assert!(sink.record_slice(internal));
    let mut collector = receiver.into_collector(9, 7);
    let store = MemoryUsageStore::new();
    let (budget, token) = budget_and_abort();
    let seen = RefCell::new(Vec::new());
    let cnt = collector
      .flush_with(&store, budget, &token, |slice| {
        seen.borrow_mut().push((slice.org_id, slice.sql_cpu_us));
      })
      .await
      .expect("flush");
    assert_eq!(cnt, 5);
    let seen = seen.into_inner();
    assert_eq!(seen.len(), 2, "internal deltas are mirrored too");
    assert!(seen.contains(&(5, 10)));
    assert!(seen.contains(&(0, 30)));
    assert_eq!(
      collector
        .rollup()
        .internal_for(EngineKind::Pg, 1)
        .expect("internal counter")
        .sql_cpu_us,
      30
    );
    assert!(collector.rollup().org_total(0).is_none());
  });
}

#[test]
fn flush_handshake_acknowledges_the_worker() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    sink.record_slice(slice(10, 1_000));
    let store = MemoryUsageStore::new();
    let (budget, token) = budget_and_abort();
    let (flush_res, persist_res) = hio::join(sink.flush(), async {
      while let Some(delta) = collector.recv(budget, &token).await.unwrap() {
        collector.ingest(delta);
      }
      assert_eq!(
        collector.flush_in(Instant::now(), Duration::from_secs(60)),
        Some(Duration::ZERO)
      );
      collector.flush(&store, budget, &token).await
    })
    .await;
    flush_res.expect("worker handshake");
    assert_eq!(persist_res.expect("persist"), 5);
    assert_eq!(store.len(), 5);
  });
}

/// Store whose first write fails so the flush retry path is exercised.
#[derive(Default)]
struct FlakyStore {
  inner: MemoryUsageStore,
  fail: Cell<bool>,
}

impl UsageStore for FlakyStore {
  async fn merge_target(
    &self,
    target: UsageTarget,
    token: FlushToken,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> anydb_usage::Result<()> {
    if self.fail.get() {
      return Err(Error::ChannelClosed);
    }
    self
      .inner
      .merge_target(target, token, row_li, budget, abort)
      .await
  }

  async fn scan_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> anydb_usage::Result<Vec<UsageRow>> {
    self.inner.scan_range(target, range, budget, abort).await
  }

  async fn delete_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> anydb_usage::Result<()> {
    self.inner.delete_range(target, range, budget, abort).await
  }
}

#[test]
fn failed_flush_keep_pending_delta_for_retry() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    sink.record_slice(slice(10, 1_000));
    let store = FlakyStore::default();
    store.fail.set(true);
    let (budget, token) = budget_and_abort();
    assert!(collector.flush(&store, budget, &token).await.is_err());
    // The batch left the rollup and is in flight under one fixed token.
    assert!(collector.rollup().is_empty());
    assert_eq!(store.inner.len(), 0);
    let start = Instant::now();
    let interval = Duration::from_secs(60);
    let retry = Duration::from_secs(5);
    assert_eq!(collector.flush_in(start, interval), Some(retry));
    assert_eq!(
      collector.flush_in(start + retry, interval),
      Some(Duration::ZERO)
    );

    store.fail.set(false);
    assert_eq!(
      collector
        .flush(&store, budget, &token)
        .await
        .expect("retry"),
      5
    );
    assert!(collector.rollup().is_empty());
    assert_eq!(store.inner.len(), 5);
  });
}

#[test]
fn full_ring_backpressures_flush_until_space() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(1);
    assert!(sink.record_slice(slice(1, 1_000)));
    assert!(!sink.record_slice(slice(2, 1_000)));
    assert_eq!(sink.dropped_cnt(), 1);
    // A full ring parks the handshake instead of reporting a false success.
    match hio::select(sink.flush(), async {
      hio::yield_now().await;
    })
    .await
    {
      Either::Right(()) => {}
      Either::Left(res) => panic!("flush returned before the ring had space: {res:?}"),
    }
    let store = MemoryUsageStore::new();
    let (budget, token) = budget_and_abort();
    // The parked send enqueues only after the first pass frees ring space, so
    // the acknowledgement is served by the following pass.
    let (flush_res, ()) = hio::join(sink.flush(), async {
      collector
        .flush(&store, budget, &token)
        .await
        .expect("first pass");
      hio::yield_now().await;
      collector
        .flush(&store, budget, &token)
        .await
        .expect("ack pass");
    })
    .await;
    flush_res.expect("handshake once the ring drains");
    assert_eq!(store.len(), 5);

    let (sink, collector) = channel(1);
    assert!(sink.record_slice(slice(3, 1_000)));
    drop(collector);
    assert!(matches!(sink.flush().await, Err(BaseError::Protocol(_))));
  });
}

#[test]
fn drain_limit_counts_non_billable_slices() {
  let (sink, mut collector) = channel(8);
  for idx in 1..=6_u64 {
    let mut internal = slice(idx, 1_000).with_internal(true);
    internal.org_id = 0;
    assert!(sink.record_slice(internal));
  }
  // Two internal messages consume the quota even though neither is billable.
  assert_eq!(collector.drain_limit_with(2, |_| {}), 0);
  assert_eq!(
    collector
      .rollup()
      .internal_for(EngineKind::Pg, 1)
      .expect("first internal pair")
      .sql_cpu_us,
    3
  );
  assert_eq!(collector.drain(), 0);
  assert_eq!(
    collector
      .rollup()
      .internal_for(EngineKind::Pg, 1)
      .expect("all internal slices")
      .sql_cpu_us,
    21
  );
}

/// One recorded `merge_target` attempt.
type MergeCall = (UsageTarget, FlushToken, Vec<UsageRow>);

/// Store that parks the first write on a gate and records every attempt.
struct GateStore {
  inner: MemoryUsageStore,
  pause: Cell<bool>,
  entered: Notify,
  release: Notify,
  call_li: RefCell<Vec<MergeCall>>,
}

impl GateStore {
  fn new() -> Self {
    Self {
      inner: MemoryUsageStore::new(),
      pause: Cell::new(false),
      entered: Notify::new(),
      release: Notify::new(),
      call_li: RefCell::new(Vec::new()),
    }
  }
}

impl UsageStore for GateStore {
  async fn merge_target(
    &self,
    target: UsageTarget,
    token: FlushToken,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> anydb_usage::Result<()> {
    self
      .call_li
      .borrow_mut()
      .push((target, token, row_li.to_vec()));
    if self.pause.get() {
      self.entered.notify_one();
      self.release.notified().await;
    }
    self
      .inner
      .merge_target(target, token, row_li, budget, abort)
      .await
  }

  async fn scan_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> anydb_usage::Result<Vec<UsageRow>> {
    self.inner.scan_range(target, range, budget, abort).await
  }

  async fn delete_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> anydb_usage::Result<()> {
    self.inner.delete_range(target, range, budget, abort).await
  }
}

#[test]
fn flush_handshake_waits_for_the_durable_write() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    sink.record_slice(slice(10, 1_000));
    let store = GateStore::new();
    store.pause.set(true);
    let (budget, token) = budget_and_abort();
    let flush_done = Cell::new(false);
    let flush_fut = async {
      let res = sink.flush().await;
      flush_done.set(true);
      res
    };
    let persist_fut = async {
      let (persist_res, ()) = hio::join(collector.flush(&store, budget, &token), async {
        store.entered.notified().await;
        assert!(
          !flush_done.get(),
          "handshake fired before the durable write"
        );
        // Only the first target parks; the second must persist normally.
        store.pause.set(false);
        store.release.notify_one();
      })
      .await;
      persist_res.expect("persist after release")
    };
    let (flush_res, row_cnt) = hio::join(flush_fut, persist_fut).await;
    flush_res.expect("handshake after durable write");
    assert!(row_cnt > 0);
  });
}

#[test]
fn dropped_flush_future_retries_the_same_token() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    sink.record_slice(slice(10, 1_000));
    let store = GateStore::new();
    store.pause.set(true);
    let (budget, token) = budget_and_abort();
    match hio::select(
      collector.flush(&store, budget, &token),
      store.entered.notified(),
    )
    .await
    {
      Either::Right(()) => {}
      Either::Left(out) => panic!("flush finished before the store gate: {out:?}"),
    }
    let parked = store.call_li.borrow().clone();
    assert_eq!(parked.len(), 1);

    store.pause.set(false);
    assert_eq!(
      collector
        .flush(&store, budget, &token)
        .await
        .expect("retry after cancellation"),
      5
    );
    let call_li = store.call_li.borrow();
    // Pg is retried first with the parked token, then the parked Sys batch lands.
    assert_eq!(call_li.len(), 3);
    assert_eq!(call_li[1].0, parked[0].0);
    assert_eq!(call_li[1].1, parked[0].1, "the same FlushToken must retry");
    assert_eq!(call_li[1].2, parked[0].2, "no delta may be lost");
    assert_eq!(call_li[2].0, UsageTarget::Sys);
    assert!(collector.rollup().is_empty());
    assert_eq!(store.inner.len(), 5);
  });
}

/// Store that fails exactly one target and records every attempt.
struct FaultStore {
  inner: MemoryUsageStore,
  fail_target: Cell<Option<UsageTarget>>,
  call_li: RefCell<Vec<MergeCall>>,
}

impl FaultStore {
  fn new() -> Self {
    Self {
      inner: MemoryUsageStore::new(),
      fail_target: Cell::new(None),
      call_li: RefCell::new(Vec::new()),
    }
  }

  fn fail(&self, target: Option<UsageTarget>) {
    self.fail_target.set(target);
  }
}

impl UsageStore for FaultStore {
  async fn merge_target(
    &self,
    target: UsageTarget,
    token: FlushToken,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> anydb_usage::Result<()> {
    self
      .call_li
      .borrow_mut()
      .push((target, token, row_li.to_vec()));
    if self.fail_target.get() == Some(target) {
      return Err(Error::ChannelClosed);
    }
    self
      .inner
      .merge_target(target, token, row_li, budget, abort)
      .await
  }

  async fn scan_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> anydb_usage::Result<Vec<UsageRow>> {
    self.inner.scan_range(target, range, budget, abort).await
  }

  async fn delete_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> anydb_usage::Result<()> {
    self.inner.delete_range(target, range, budget, abort).await
  }
}

#[test]
fn busy_org_does_not_postpone_the_shared_batch() {
  MockRuntime::new().unwrap().block_on(async {
    let (sink, mut collector) = channel(128);
    let store = FaultStore::new();
    let (budget, token) = budget_and_abort();
    let start = Instant::now();
    let interval = Duration::from_secs(60);
    assert_eq!(collector.flush_in(start, interval), None);
    for second in 0..60 {
      assert!(sink.record_slice(slice(5, 1_000)));
      let mut other = slice(7, 1_000);
      other.org_id = 42;
      assert!(sink.record_slice(other));
      collector.drain();
      let now = start + Duration::from_secs(second);
      assert_eq!(
        collector.flush_in(now, interval),
        Some(Duration::from_secs(60 - second))
      );
    }
    assert_eq!(
      collector.flush_in(start + interval, interval),
      Some(Duration::ZERO)
    );
    collector.flush(&store, budget, &token).await.unwrap();
    assert_eq!(org_hourly_cpu(&store.inner, 5, 0), Some(300));
    assert_eq!(org_hourly_cpu(&store.inner, 42, 0), Some(420));
    // Both orgs share one engine batch and one system batch.
    assert_eq!(store.call_li.borrow().len(), 2);
    assert_eq!(collector.flush_in(start + interval, interval), None);
    collector.flush(&store, budget, &token).await.unwrap();
    assert_eq!(store.call_li.borrow().len(), 2);
  });
}

#[test]
fn failed_target_does_not_block_healthy_export() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(8);
    sink.record_slice(slice(10, 1_000));
    sink.record_slice(engine_slice(EngineKind::MariaDb, 20, 1_000));
    let store = FaultStore::new();
    let pg_target = UsageTarget::Engine(EngineKind::Pg);
    store.fail(Some(pg_target));
    let (budget, token) = budget_and_abort();
    let (sink_res, ()) = hio::join(sink.flush(), async {
      assert!(collector.flush(&store, budget, &token).await.is_err());
      let pg_token = store
        .call_li
        .borrow()
        .iter()
        .find(|call| call.0 == pg_target)
        .map(|call| call.1)
        .expect("first pg attempt");

      sink.record_slice(slice(30, 2_000));
      sink.record_slice(engine_slice(EngineKind::MariaDb, 40, 2_000));
      assert!(collector.flush(&store, budget, &token).await.is_err());
      let retried_token = store
        .call_li
        .borrow()
        .iter()
        .rev()
        .find(|call| call.0 == pg_target)
        .map(|call| call.1)
        .expect("pg retry");
      assert_eq!(pg_token, retried_token, "failed target keeps its token");
      // Healthy targets advanced while Pg was still failing.
      assert_eq!(
        engine_hourly_cpu(&store.inner, EngineKind::MariaDb, 0),
        Some(60)
      );
      assert_eq!(org_hourly_cpu(&store.inner, 5, 0), Some(100));
      assert_eq!(engine_hourly_cpu(&store.inner, EngineKind::Pg, 0), None);

      store.fail(None);
      let recovered = collector
        .flush(&store, budget, &token)
        .await
        .expect("recovered flush");
      assert!(recovered > 0);
      assert_eq!(engine_hourly_cpu(&store.inner, EngineKind::Pg, 0), Some(40));
      assert_eq!(
        engine_hourly_cpu(&store.inner, EngineKind::MariaDb, 0),
        Some(60)
      );
      assert_eq!(org_hourly_cpu(&store.inner, 5, 0), Some(100));
      assert!(collector.rollup().is_empty());
    })
    .await;
    sink_res.expect("parked sink flush acknowledged");
  });
}

#[test]
fn shutdown_drains_the_ring_even_when_retries_pause_reception() {
  let (sink, collector) = channel(2);
  let mut collector = collector.billing_only();
  let mut event = slice(0, 1_000);
  event.cpu_ns = 1;
  for user in 1..=32_768 {
    event.user_id = user;
    collector.ingest(event);
  }
  collector.defer_retry();
  assert!(collector.backpressured());
  event.user_id = 42;
  assert!(sink.record_slice(event));
  drop(sink);
  assert_eq!(collector.drain(), 0);
  let mut tail = Vec::new();
  collector.finish_input(|s| tail.push(s));
  assert_eq!(tail, [event]);
  assert!(collector.is_closed());
}
