//! Worker sink to Infra collector channel round-trip and store flush.

use core::cell::Cell;

use anydb_base::{DatabaseId, EngineKind, KeyRange, RoleId, TenantId, UsageSlice};
use anydb_engine_spi::UsageSinkSpi;
use anydb_usage::{
  Error, MemoryUsageStore, UsageKey, UsageRow, UsageStore, UsageTarget, channel, decode_value,
};
use hio::MockRuntime;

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

#[test]
fn sink_forwards_slices_and_collector_rolls_them_up() {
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
fn clone_sink_shares_the_ring_with_independent_drop_counters() {
  let (sink, mut collector) = channel(1);
  let second = sink.clone_sink();
  assert!(sink.record_slice(slice(10, 1_000)));
  assert!(!second.record_slice(slice(20, 1_000)));
  assert_eq!(sink.dropped_cnt(), 0);
  assert_eq!(second.dropped_cnt(), 1);
  assert_eq!(collector.drain(), 1);
}

#[test]
fn flush_persists_every_pending_row() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    sink.record_slice(slice(10, 1_000));
    sink.record_slice(slice(20, 3_600_000));
    let store = MemoryUsageStore::new();
    assert_eq!(collector.flush(&store).await.expect("first flush"), 6);
    assert_eq!(store.len(), 6);
    assert!(collector.rollup().is_empty());
    assert_eq!(collector.flush(&store).await.expect("second flush"), 0);
  });
}

#[test]
fn repeated_flushes_merge_into_the_same_bucket() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    let store = MemoryUsageStore::new();
    sink.record_slice(slice(10, 1_000));
    assert_eq!(collector.flush(&store).await.expect("first flush"), 4);
    sink.record_slice(slice(20, 2_000));
    assert_eq!(collector.flush(&store).await.expect("second flush"), 4);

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
    row_li: &[UsageRow],
  ) -> anydb_usage::Result<()> {
    if self.fail.get() {
      return Err(Error::ChannelClosed);
    }
    self.inner.merge_target(target, row_li).await
  }

  async fn scan_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
  ) -> anydb_usage::Result<Vec<UsageRow>> {
    self.inner.scan_range(target, range).await
  }

  async fn delete_range(&self, target: UsageTarget, range: &KeyRange) -> anydb_usage::Result<()> {
    self.inner.delete_range(target, range).await
  }
}

#[test]
fn failed_flush_keeps_pending_deltas_for_retry() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    sink.record_slice(slice(10, 1_000));
    let store = FlakyStore::default();
    store.fail.set(true);
    assert!(collector.flush(&store).await.is_err());
    assert!(!collector.rollup().is_empty());

    store.fail.set(false);
    assert_eq!(collector.flush(&store).await.expect("retry"), 4);
    assert!(collector.rollup().is_empty());
    assert_eq!(store.inner.len(), 4);
  });
}

#[test]
fn full_ring_drops_without_blocking_a_worker() {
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
