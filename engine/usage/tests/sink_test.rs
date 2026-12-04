//! Worker sink to Infra collector channel round-trip and store flush.

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, UsageSlice};
use anydb_engine_spi::UsageSinkSpi;
use anydb_usage::{MemoryUsageStore, UsageKey, channel};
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
  let (mut sink, mut collector) = channel(8);
  sink.record_slice(slice(10, 1_000));
  sink.record_slice(slice(20, 2_000));
  sink.record_slice(UsageSlice::default());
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
fn flush_persists_every_pending_row() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (mut sink, mut collector) = channel(4);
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
fn full_ring_drops_without_blocking_a_worker() {
  let (mut sink, collector) = channel(1);
  sink.record_slice(slice(1, 1_000));
  sink.record_slice(slice(2, 1_000));
  assert_eq!(sink.dropped_cnt(), 1);
  drop(collector);
  sink.record_slice(slice(3, 1_000));
  assert_eq!(sink.dropped_cnt(), 2);
}
