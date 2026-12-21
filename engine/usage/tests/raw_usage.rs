//! Regression coverage for the minimal two-table raw usage model.

use core::cell::{Cell, RefCell};
use std::{error, result::Result as StdResult, time::{Duration, Instant}};

use anydb_base::{
  DatabaseId, EngineKind, KeyRange, OrgId, RawUsageDelta, TimeoutBudget,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tuple::KeyBuf;
use anydb_usage::{
  CHECKPOINT_KEY_LEN, Error, HOUR_MS, LocalUsageBatch, LocalUsageMap, RAW_KEY_LEN, RAW_VALUE_LEN,
  RawUsageKey, Result, SYS_USAGE_STORAGE_CHECKPOINT, StorageCheckpoint, TiKvUsageStore,
  UnifiedUsageBatch, UsageRow, UsageTarget, UsageStore, channel_pair, checkpoint_key,
  current_hour_ms, decode_raw_delta, decode_raw_hourly_key, encode_raw_delta, raw_hour_range,
  raw_hourly_key, raw_retention_range, table_range,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

type TestResult = StdResult<(), Box<dyn error::Error>>;

struct MemoryStore {
  epoch_calls: Cell<u32>,
  fail_next: Cell<bool>,
  rows: RefCell<Vec<UsageRow>>,
}

impl MemoryStore {
  fn new() -> Self {
    Self {
      epoch_calls: Cell::new(0),
      fail_next: Cell::new(false),
      rows: RefCell::default(),
    }
  }
}

impl UsageStore for MemoryStore {
  async fn writer_epoch(&self) -> Result<u64> {
    self.epoch_calls.set(self.epoch_calls.get() + 1);
    Ok(42)
  }

  async fn write_target(
    &self,
    target: UsageTarget,
    row_li: &[UsageRow],
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<()> {
    if self.fail_next.replace(false) {
      return Err(Error::InvalidUsage);
    }
    self
      .rows
      .borrow_mut()
      .extend(row_li.iter().filter(|row| row.target == target).cloned());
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

fn empty_budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn test_abort() -> (AbortSource, AbortToken) {
  let source = AbortSource::new();
  let token = source.token();
  (source, token)
}

#[test]
fn raw_row_layout_and_value_codec_are_fixed_width() {
  let key = raw_hourly_key(&RawUsageKey {
    hour: 9,
    org_id: 3,
    db_id: 5,
    node_id: 7,
    boot_epoch: 11,
  });
  assert_eq!(key.len(), RAW_KEY_LEN);
  let decoded = decode_raw_hourly_key(&key).expect("valid raw key");
  assert_eq!(decoded.hour, 9);
  assert_eq!((decoded.org_id, decoded.db_id), (3, 5));
  assert_eq!((decoded.node_id, decoded.boot_epoch), (7, 11));

  let delta = RawUsageDelta::new(13, 17, -42);
  let encoded = encode_raw_delta(delta);
  assert_eq!(encoded.len(), RAW_VALUE_LEN);
  assert_eq!(decode_raw_delta(&encoded).expect("valid raw value"), delta);
  assert!(matches!(decode_raw_delta(&encoded[..23]), Err(Error::CorruptValue)));

  let checkpoint = StorageCheckpoint {
    as_of_hour: 100,
    closing_byte: 4_096,
  };
  assert_eq!(
    StorageCheckpoint::decode(&checkpoint.encode()).expect("valid checkpoint"),
    checkpoint
  );
  assert_eq!(checkpoint_key(3, 5).len(), CHECKPOINT_KEY_LEN);
}

#[test]
fn storage_delta_uses_same_high_water_and_ring_backpressure() {
  let (sender, receiver) = channel_pair(8);
  let sink = sender.sink();
  for hour in 0..3_u64 {
    let mut batch = LocalUsageBatch::default();
    batch.insert(
      (OrgId::new(1), DatabaseId::new(2), hour),
      RawUsageDelta::new(0, 0, 10_i64),
    );
    sink.try_send_batch(batch).expect("ring has room");
  }
  let mut collector = receiver.into_collector_with_id(1, 7, EngineKind::Pg);
  collector = collector.with_batch_limits(2, 16);
  collector.defer_retry();
  assert_eq!(collector.drain(), 2);
  assert_eq!(collector.batch().len(), 2);
  assert!(collector.backpressured());
  assert_eq!(collector.finish_input(), 1);
  assert_eq!(collector.batch().len(), 3);
  assert!(collector.batch().get((OrgId::new(1), DatabaseId::new(2), 0)).is_some());
  assert!(collector.batch().get((OrgId::new(1), DatabaseId::new(2), 2)).is_some());
}

#[test]
fn local_map_saturation_and_cancellation_are_monotonic() {
  let mut map = LocalUsageMap::with_limits(1, 2);
  assert!(map.record(OrgId::new(1), DatabaseId::new(1), 1, RawUsageDelta::new(1, 0, 0)));
  assert!(map.record(OrgId::new(1), DatabaseId::new(1), 2, RawUsageDelta::new(0, 1, 0)));
  assert!(!map.record(OrgId::new(1), DatabaseId::new(1), 3, RawUsageDelta::new(0, 0, 1)));
  assert_eq!(map.dropped_cnt(), 1);
  assert_eq!(map.len(), 2);
  let mut unified = UnifiedUsageBatch::with_limits(1, 3, 4);
  assert!(unified.record((OrgId::new(1), DatabaseId::new(1), 1), RawUsageDelta::new(1, 0, 0)));
  assert!(unified.high_water());
  assert!(!unified.needs_rotate());
  for hour in 2..=4_u64 {
    assert!(unified.record(
      (OrgId::new(1), DatabaseId::new(1), hour),
      RawUsageDelta::new(0, 0, 5)
    ));
  }
  assert_eq!(unified.hard_cap(), 4);
  assert!(unified.needs_rotate());
  assert!(!unified.record(
    (OrgId::new(1), DatabaseId::new(1), 5),
    RawUsageDelta::new(0, 0, 5)
  ));
  assert_eq!(
    unified.get((OrgId::new(1), DatabaseId::new(1), 1)),
    Some(RawUsageDelta::new(1, 0, 0))
  );
}

#[test]
fn failed_flush_keeps_boot_epoch_and_blind_overwrite_accumulates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (sender, receiver) = channel_pair(8);
    let sink = sender.sink();
    let mut collector = receiver.into_collector(9).with_engine(EngineKind::Pg);
    let store = MemoryStore::new();
    let (_abort_source, abort) = test_abort();

    let mut first = LocalUsageBatch::default();
    let hour = current_hour_ms() / HOUR_MS;
    first.insert((OrgId::new(1), DatabaseId::new(2), hour), RawUsageDelta::new(1, 0, 0));
    sink.try_send_batch(first).map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 1);
    assert_eq!(collector.boot_epoch(), Some(42));

    let mut second = LocalUsageBatch::default();
    second.insert((OrgId::new(1), DatabaseId::new(2), hour), RawUsageDelta::new(2, 0, 0));
    sink.try_send_batch(second).map_err(|_| "send failed")?;
    store.fail_next.set(true);
    assert!(collector.flush(&store, empty_budget(), &abort).await.is_err());
    assert_eq!(collector.boot_epoch(), Some(42));
    assert_eq!(collector.batch().dirty_cnt(), 1);

    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 1);
    assert_eq!(store.epoch_calls.get(), 1);
    let row_li = store.rows.borrow();
    let last = row_li.last().expect("written row");
    let key = decode_raw_hourly_key(&last.key).expect("raw key");
    assert_eq!(key.boot_epoch, 42);
    assert_eq!(decode_raw_delta(&last.value)?, RawUsageDelta::new(3, 0, 0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn clean_rotation_clears_batch_after_epoch_generation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (sender, receiver) = channel_pair(4);
    let sink = sender.sink();
    let mut collector = receiver.into_collector(9).with_batch_limits(1, 1);
    let store = MemoryStore::new();
    let (_abort_source, abort) = test_abort();
    let mut batch = LocalUsageBatch::default();
    batch.insert(
      (OrgId::new(1), DatabaseId::new(2), current_hour_ms() / HOUR_MS),
      RawUsageDelta::new(1, 0, 0),
    );
    sink.try_send_batch(batch).map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 1);
    assert!(collector.batch().is_empty());
    assert!(collector.boot_epoch().is_some());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn checkpoint_fold_filters_already_folded_hours() {
  let mut checkpoint = StorageCheckpoint {
    as_of_hour: 10,
    closing_byte: 100,
  };
  let folded = checkpoint
    .fold_hours(&[(5, 999), (9, 999), (10, 50), (12, 25)])
    .expect("valid fold");
  assert_eq!(folded, 2);
  assert_eq!(checkpoint.closing_byte, 175);
  assert_eq!(checkpoint.as_of_hour, 13);
  assert_eq!(checkpoint.fold_hours(&[(10, 50), (12, 25)]).expect("retry"), 0);
  assert_eq!(checkpoint.closing_byte, 175);
  assert_eq!(checkpoint.as_of_hour, 13);
}

#[test]
fn sweep_expired_folds_checkpoints_and_rescans_all_orgs() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("anydb_pg");
    let sys = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let engine = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb_pg")?);
    let store = TiKvUsageStore::new(sys).with_engine(EngineKind::Pg, engine);
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();

    let raw_li = vec![
      (5_u64, 1_u64, 1_u64, 100_i64),
      (10, 1, 1, 50),
      (25, 1, 1, 999),
      (7, 2, 3, 40),
    ];
    let mut rows = Vec::new();
    for (hour, org, db, storage) in raw_li {
      let key = raw_hourly_key(&RawUsageKey {
        hour,
        org_id: org,
        db_id: db,
        node_id: 1,
        boot_epoch: 2,
      });
      rows.push(UsageRow {
        target,
        key,
        value: KeyBuf::from_vec(encode_raw_delta(RawUsageDelta::new(0, 0, storage)).to_vec()),
      });
    }
    store.write_target(target, &rows, empty_budget(), &abort).await?;

    let removed = store
      .sweep_expired([target], 0, 20, empty_budget(), &abort)
      .await?;
    assert_eq!(removed, 3);
    assert!(
      store
        .scan_range(target, &raw_retention_range(20), empty_budget(), &abort)
        .await?
        .is_empty()
    );
    let hot = store
      .scan_range(target, &raw_hour_range(20, 30), empty_budget(), &abort)
      .await?;
    assert_eq!(hot.len(), 1);
    assert_eq!(decode_raw_hourly_key(&hot[0].key).map(|key| key.hour), Some(25));

    let checkpoint_li = store
      .scan_range(
        target,
        &table_range(SYS_USAGE_STORAGE_CHECKPOINT),
        empty_budget(),
        &abort,
      )
      .await?;
    assert_eq!(checkpoint_li.len(), 2);
    let cp1 = checkpoint_li
      .iter()
      .find(|row| row.key == checkpoint_key(1, 1))
      .expect("org 1 checkpoint");
    let cp1 = StorageCheckpoint::decode(&cp1.value)?;
    assert_eq!(cp1, StorageCheckpoint { as_of_hour: 11, closing_byte: 150 });
    let cp2 = checkpoint_li
      .iter()
      .find(|row| row.key == checkpoint_key(2, 3))
      .expect("org 2 checkpoint");
    assert_eq!(
      StorageCheckpoint::decode(&cp2.value)?,
      StorageCheckpoint { as_of_hour: 8, closing_byte: 40 }
    );

    let late_key = raw_hourly_key(&RawUsageKey {
      hour: 3,
      org_id: 3,
      db_id: 4,
      node_id: 1,
      boot_epoch: 2,
    });
    let late_row = UsageRow {
      target,
      key: late_key,
      value: KeyBuf::from_vec(encode_raw_delta(RawUsageDelta::new(0, 0, 10)).to_vec()),
    };
    store
      .write_target(target, &[late_row], empty_budget(), &abort)
      .await?;
    let expired_budget = TimeoutBudget::new(
      Some(Instant::now().checked_sub(Duration::from_millis(1)).expect("past instant")),
      None,
      None,
    );
    assert_eq!(
      store
        .sweep_expired([target], 0, 20, expired_budget, &abort)
        .await?,
      0
    );
    assert_eq!(
      store
        .sweep_expired([target], 0, 20, empty_budget(), &abort)
        .await?,
      1
    );
    let checkpoint_li = store
      .scan_range(
        target,
        &table_range(SYS_USAGE_STORAGE_CHECKPOINT),
        empty_budget(),
        &abort,
      )
      .await?;
    let cp3 = checkpoint_li
      .iter()
      .find(|row| row.key == checkpoint_key(3, 4))
      .expect("org 3 checkpoint");
    assert_eq!(
      StorageCheckpoint::decode(&cp3.value)?,
      StorageCheckpoint { as_of_hour: 4, closing_byte: 10 }
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
