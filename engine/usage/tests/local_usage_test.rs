//! Regression tests for worker-local usage aggregation and batch handoff.

use core::cell::RefCell;

use anydb_base::{
  DatabaseId, EngineKind, KeyRange, OrgId, RoleId, TimeoutBudget, UsageSlice, UserId,
};
use anydb_usage::{
  FlushToken, HOUR_MS, LocalUsageMap, Result, SYS_USAGE_ENGINE_HOURLY, UsageKey, UsageRow,
  UsageStore, UsageTarget, channel_pair, decode_engine_key, decode_value,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

#[derive(Default)]
struct CaptureUsageStore {
  row_li: RefCell<Vec<(UsageTarget, UsageRow)>>,
}

impl UsageStore for CaptureUsageStore {
  async fn merge_target(
    &self,
    target: UsageTarget,
    _token: FlushToken,
    row_li: &[UsageRow],
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<()> {
    let mut stored = self.row_li.borrow_mut();
    for row in row_li {
      stored.push((target, row.clone()));
    }
    Ok(())
  }

  async fn scan_range(
    &self,
    _target: UsageTarget,
    _range: &KeyRange,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<Vec<UsageRow>> {
    Ok(Vec::new())
  }

  async fn delete_range(
    &self,
    _target: UsageTarget,
    _range: &KeyRange,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<()> {
    Ok(())
  }
}

fn pg_slice(org: u64, db: u64, role: u64, user: u64, cpu_ns: u64, at_ms: u64) -> UsageSlice {
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    1,
    OrgId::new(org),
    DatabaseId::new(db),
    RoleId::new(role),
  );
  slice.user_id = user;
  slice.cpu_ns = cpu_ns;
  slice.sql_cpu_us = cpu_ns / 1_000;
  slice.window_start_ms = at_ms;
  slice
}

#[test]
fn local_usage_map_batches_many_slices_and_storage_deltas_into_one_entry() {
  let mut map = LocalUsageMap::new();
  for _ in 0..1_000 {
    map.record_slice(pg_slice(5, 6, 7, 42, 2_000, 10_000));
  }
  assert_eq!(map.len(), 1);

  let owner = anydb_usage::UsageOwner {
    org_id: OrgId::new(5),
    engine: EngineKind::Pg,
    db_id: DatabaseId::new(6),
    user_id: Some(UserId::new(42)),
  };
  // Create at t=10s and delete at t=20s within hour 0: net is 0, weighted > 0.
  map.record_storage_delta(owner, 10_000, 1_024);
  map.record_storage_delta(owner, 20_000, -1_024);
  assert_eq!(map.len(), 2);

  let batch = map.take_batch();
  assert!(map.is_empty());
  assert_eq!(batch.len(), 2);

  let mut saw_cpu = false;
  let mut saw_storage = false;
  for (key, value) in batch {
    assert_eq!(key.org_id, 5);
    assert_eq!(key.db_id, 6);
    assert_eq!(key.user_id, 42);
    assert_eq!(key.hour, 0);
    if value.cpu_ns > 0 {
      assert_eq!(value.cpu_ns, 2_000_000);
      assert_eq!(value.sql_cpu_us, 2_000);
      saw_cpu = true;
    }
    if value.has_storage() {
      assert_eq!(value.storage_net_byte, 0);
      assert_eq!(value.storage_weighted_byte_ms, 1_024 * 10_000);
      saw_storage = true;
    }
  }
  assert!(saw_cpu);
  assert!(saw_storage);
}

#[test]
fn local_usage_map_hard_cap_drops_new_keys_and_restore_merges_safely() {
  let mut map = LocalUsageMap::with_limits(4, 2);
  map.record_slice(pg_slice(1, 1, 1, 1, 1_000, 1_000));
  map.record_slice(pg_slice(1, 1, 1, 2, 2_000, 1_000));
  // Exceeds hard cap of 2 distinct keys: dropped, existing buckets preserved.
  map.record_slice(pg_slice(1, 1, 1, 3, 3_000, 1_000));
  assert_eq!(map.len(), 2);
  assert_eq!(map.dropped_cnt(), 1);

  let unsent = map.take_batch();
  assert!(map.is_empty());
  map.record_slice(pg_slice(1, 1, 1, 1, 500, 1_500));
  map.restore_batch(unsent);
  assert_eq!(map.len(), 2);

  let merged = map.take_batch();
  let user1_cpu: u64 = merged
    .iter()
    .filter(|(k, _)| k.user_id == 1)
    .map(|(_, v)| v.cpu_ns)
    .sum();
  assert_eq!(user1_cpu, 1_500);
}

#[test]
fn batch_handoff_folds_into_collector_cpu_rollup_and_storage() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sender, receiver) = channel_pair(1);
    let sink = sender.sink();
    let mut map = LocalUsageMap::new();
    for _ in 0..50 {
      map.record_slice(pg_slice(5, 6, 7, 42, 4_000, 1_000));
    }
    map.record_storage_delta(
      anydb_usage::UsageOwner {
        org_id: OrgId::new(5),
        engine: EngineKind::Pg,
        db_id: DatabaseId::new(6),
        user_id: Some(UserId::new(42)),
      },
      HOUR_MS,
      2_048,
    );
    let batch = map.take_batch();
    assert!(sink.try_send_batch(batch).is_ok());
    // Ring is full (cap = 1); a second batch is returned intact, never dropped.
    map.record_slice(pg_slice(5, 6, 7, 42, 1_000, 2_000));
    let retry_batch = map.take_batch();
    let returned = sink
      .try_send_batch(retry_batch)
      .expect_err("full ring returns batch");
    map.restore_batch(returned);
    assert_eq!(map.len(), 1);
    assert_eq!(sink.dropped_cnt(), 0);

    let mut collector = receiver.into_collector(1, 99);
    let store = CaptureUsageStore::default();
    let abort = AbortSource::new().token();
    let mut mirrored = Vec::new();
    collector.drain_limit_with(4, |s| mirrored.push(s));
    assert_eq!(mirrored.len(), 1);
    assert_eq!(mirrored[0].cpu_ns, 200_000);
    assert_eq!(mirrored[0].sql_cpu_us, 200);

    let written = collector
      .flush(&store, TimeoutBudget::empty(), &abort)
      .await
      .expect("flush");
    assert!(written > 0);
    let key = UsageKey::new(
      EngineKind::Pg,
      1,
      OrgId::new(5),
      DatabaseId::new(6),
      RoleId::new(7),
    );
    let row_li = store.row_li.borrow();
    let hourly = row_li
      .iter()
      .find(|(target, row)| {
        *target == UsageTarget::Engine(EngineKind::Pg)
          && decode_engine_key(&row.key).is_some_and(|(table, found_key, bucket)| {
            table == SYS_USAGE_ENGINE_HOURLY && found_key == key && bucket == 0
          })
      })
      .map(|(_, row)| row)
      .expect("hourly row");
    assert_eq!(decode_value(&hourly.value).expect("value").sql_cpu_us, 200);
  });
}
