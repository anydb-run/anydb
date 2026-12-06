//! Worker sink to Infra collector channel round-trip and store flush.

use core::cell::Cell;

use anydb_base::{DatabaseId, EngineKind, KeyRange, RoleId, TenantId, TimeoutBudget, UsageSlice};
use anydb_engine_spi::UsageSinkSpi;
use anydb_usage::{
  Error, FlushToken, MemoryUsageStore, UsageKey, UsageRow, UsageStore, UsageTarget, channel,
  decode_value,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

fn slice(cpu_us: u64, window_start_ms: u64) -> UsageSlice {
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    1,
    TenantId::new(5),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  slice.sql_cpu_us = cpu_us;
  slice.window_start_ms = window_start_ms;
  slice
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
    TenantId::new(5),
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
      6
    );
    assert_eq!(store.len(), 6);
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
      4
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
      TenantId::new(5),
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
fn flush_handshake_acknowledges_the_worker() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    sink.record_slice(slice(10, 1_000));
    let store = MemoryUsageStore::new();
    let (budget, token) = budget_and_abort();
    let (flush_res, persist_res) = hio::join(sink.flush(), async {
      collector.flush(&store, budget, &token).await
    })
    .await;
    flush_res.expect("worker handshake");
    assert_eq!(persist_res.expect("persist"), 4);
    assert_eq!(store.len(), 4);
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

    store.fail.set(false);
    assert_eq!(
      collector
        .flush(&store, budget, &token)
        .await
        .expect("retry"),
      4
    );
    assert!(collector.rollup().is_empty());
    assert_eq!(store.inner.len(), 4);
  });
}

#[test]
fn full_ring_drop_without_blocking_a_worker() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, collector) = channel(1);
    assert!(sink.record_slice(slice(1, 1_000)));
    assert!(!sink.record_slice(slice(2, 1_000)));
    assert_eq!(sink.dropped_cnt(), 1);
    drop(collector);
    assert!(!sink.record_slice(slice(3, 1_000)));
    assert_eq!(sink.dropped_cnt(), 2);
    assert!(sink.flush().await.is_err());
  });
}
