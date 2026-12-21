//! Regression coverage for bounded usage folds, retention watermarks and collector eviction.

use core::cell::RefCell;
use std::{error, result::Result as StdResult};

use anydb_base::{DatabaseId, EngineKind, KeyRange, OrgId, RawUsageDelta, TimeoutBudget, UserId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tuple::KeyBuf;
use anydb_usage::{
  HOUR_MS, LocalUsageBatch, RawUsageKey, Result, TiKvUsageStore, UsageRow, UsageStore, UsageTarget,
  channel_pair, channel_with_id, current_hour_ms, encode_raw_delta, raw_hour_range, raw_hourly_key,
  raw_retention_range,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

type TestResult = StdResult<(), Box<dyn error::Error>>;

struct MemoryStore {
  rows: RefCell<Vec<UsageRow>>,
}

impl MemoryStore {
  fn new() -> Self {
    Self {
      rows: RefCell::default(),
    }
  }
}

impl UsageStore for MemoryStore {
  async fn writer_epoch(&self) -> Result<u64> {
    Ok(42)
  }

  async fn write_target(
    &self,
    target: UsageTarget,
    row_li: &[UsageRow],
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<()> {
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

fn raw_row(target: UsageTarget, hour: u64, org: u64, db: u64, user: u64, storage: i64) -> UsageRow {
  UsageRow {
    target,
    key: raw_hourly_key(&RawUsageKey {
      hour,
      org_id: org,
      db_id: db,
      user_id: user,
      node_id: 1,
      boot_epoch: 2,
    }),
    value: KeyBuf::from_vec(encode_raw_delta(RawUsageDelta::new(0, 0, storage)).to_vec()),
  }
}

async fn open_store() -> Result<(MockCluster, TiKvUsageStore<MockTiKvClient>)> {
  let cluster = MockCluster::new();
  cluster.add_keyspace("anydb_pg");
  let sys = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
  let engine = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb_pg")?);
  Ok((
    cluster,
    TiKvUsageStore::new(sys).with_engine(EngineKind::Pg, engine),
  ))
}

#[test]
fn fold_batches_many_orgs_and_keeps_each_summary() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (source, abort) = test_abort();
    let _ = source;
    let hour = 10_u64;
    let rows: Vec<UsageRow> = (0..10_000_u64)
      .map(|org| raw_row(target, hour, org + 1, 1, 1, 1))
      .collect();
    store
      .write_target(target, &rows, empty_budget(), &abort)
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
        .await?,
      10_000
    );
    assert!(
      store
        .scan_range(target, &raw_hour_range(0, hour + 1), empty_budget(), &abort)
        .await?
        .is_empty()
    );
    for org in [1_u64, 5_000, 10_000] {
      let summary = store
        .read_db_summary(
          target,
          OrgId::new(org),
          DatabaseId::new(1),
          empty_budget(),
          &abort,
        )
        .await?
        .ok_or("missing db summary")?;
      assert_eq!(summary.data_byte, 1);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn concurrent_fold_does_not_double_count() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (source, abort) = test_abort();
    let _ = source;
    let hour = 20_u64;
    store
      .write_target(
        target,
        &[raw_row(target, hour, 1, 1, 1, 1_000)],
        empty_budget(),
        &abort,
      )
      .await?;
    let left = store.fold_sealed_hours([target], hour + 1, empty_budget(), &abort);
    let right = store.fold_sealed_hours([target], hour + 1, empty_budget(), &abort);
    let (left_res, right_res) = hio::join(left, right).await;
    let removed = left_res? + right_res?;
    assert_eq!(removed, 1);
    let summary = store
      .read_db_summary(
        target,
        OrgId::new(1),
        DatabaseId::new(1),
        empty_budget(),
        &abort,
      )
      .await?
      .ok_or("missing db summary")?;
    assert_eq!(summary.data_byte, 1_000);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn failed_fold_blocks_retention_delete_for_unfolded_hours() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let hour = 30_u64;
    store
      .write_target(
        target,
        &[raw_row(target, hour, 1, 1, 1, 7)],
        empty_budget(),
        &abort,
      )
      .await?;
    cluster.inject_prewrite_error(anydb_kv::KvError::Undetermined);
    assert!(
      store
        .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
        .await
        .is_err()
    );
    store
      .delete_range(
        target,
        &raw_retention_range(hour + 5),
        empty_budget(),
        &abort,
      )
      .await?;
    let rows = store
      .scan_range(target, &raw_hour_range(0, hour + 1), empty_budget(), &abort)
      .await?;
    assert_eq!(rows.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn retention_delete_is_clamped_to_folded_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let folded_hour = 10_u64;
    let live_hour = 20_u64;
    store
      .write_target(
        target,
        &[
          raw_row(target, folded_hour, 1, 1, 1, 10),
          raw_row(target, live_hour, 2, 2, 2, 20),
        ],
        empty_budget(),
        &abort,
      )
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], folded_hour + 5, empty_budget(), &abort)
        .await?,
      1
    );
    store
      .delete_range(
        target,
        &raw_retention_range(live_hour + 5),
        empty_budget(),
        &abort,
      )
      .await?;
    let rows = store
      .scan_range(
        target,
        &raw_hour_range(0, live_hour + 1),
        empty_budget(),
        &abort,
      )
      .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(
      anydb_usage::decode_raw_delta(&rows[0].value)?.storage_byte_delta,
      20
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn collector_keeps_bucket_inside_settle_grace_and_merges_late_delta() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let (sender, receiver) = channel_pair(8);
    let sink = sender.sink();
    let mut collector = receiver.into_collector(9).with_engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let hour = current_hour_ms() / HOUR_MS;
    let mut first = LocalUsageBatch::default();
    first.insert(
      (OrgId::new(1), DatabaseId::new(1), UserId::new(1), hour),
      RawUsageDelta::new(0, 0, 1_000),
    );
    sink.try_send_batch(first).map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 1);
    let evicted = collector.evict_expired_buckets_at((hour + 1) * HOUR_MS + 5 * 60_000);
    assert_eq!(evicted, 0);
    let mut late = LocalUsageBatch::default();
    late.insert(
      (OrgId::new(1), DatabaseId::new(1), UserId::new(1), hour),
      RawUsageDelta::new(0, 0, 10),
    );
    sink.try_send_batch(late).map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 1);
    let target = UsageTarget::Engine(EngineKind::Pg);
    assert_eq!(
      store
        .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
        .await?,
      1
    );
    let summary = store
      .read_db_summary(
        target,
        OrgId::new(1),
        DatabaseId::new(1),
        empty_budget(),
        &abort,
      )
      .await?
      .ok_or("missing db summary")?;
    assert_eq!(summary.data_byte, 1_010);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn memory_cap_eviction_rotates_boot_epoch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (sink, collector) = channel_with_id(8, 9, 42);
    let mut collector = collector.with_batch_limits(8, 8);
    let store = MemoryStore::new();
    let (_source, abort) = test_abort();
    let hour = current_hour_ms() / HOUR_MS;
    let mut first = LocalUsageBatch::default();
    for user in 1..=4_u64 {
      first.insert(
        (OrgId::new(1), DatabaseId::new(1), UserId::new(user), hour),
        RawUsageDelta::new(0, 0, if user == 1 { 1_000 } else { 1 }),
      );
    }
    sink.try_send_batch(first).map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 4);
    assert_eq!(collector.boot_epoch(), Some(42));
    let mut second = LocalUsageBatch::default();
    for user in 10..=14_u64 {
      second.insert(
        (OrgId::new(1), DatabaseId::new(1), UserId::new(user), hour),
        RawUsageDelta::new(0, 0, 5),
      );
    }
    sink.try_send_batch(second).map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 5);
    let rotated = collector.boot_epoch().ok_or("missing rotated epoch")?;
    assert_ne!(rotated, 42);
    let mut late = LocalUsageBatch::default();
    late.insert(
      (OrgId::new(1), DatabaseId::new(1), UserId::new(1), hour),
      RawUsageDelta::new(0, 0, 7),
    );
    sink.try_send_batch(late).map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 1);
    assert_eq!(collector.boot_epoch(), Some(rotated));
    let rows = store.rows.borrow();
    let late_row = rows.last().ok_or("missing late row")?;
    let late_key = anydb_usage::decode_raw_hourly_key(&late_row.key).ok_or("raw key")?;
    assert_eq!(late_key.user_id, 1);
    assert_eq!(late_key.boot_epoch, rotated);
    assert_eq!(
      anydb_usage::decode_raw_delta(&late_row.value)?,
      RawUsageDelta::new(0, 0, 7)
    );
    let old_row = rows
      .iter()
      .find(|row| {
        anydb_usage::decode_raw_hourly_key(&row.key)
          .is_some_and(|key| key.user_id == 1 && key.boot_epoch == 42)
      })
      .ok_or("missing old row")?;
    assert_eq!(
      anydb_usage::decode_raw_delta(&old_row.value)?,
      RawUsageDelta::new(0, 0, 1_000)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn retention_delete_retries_prewrite_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let hour = 30_u64;
    store
      .write_target(
        target,
        &[
          raw_row(target, hour, 1, 1, 1, 10),
          raw_row(target, hour, 2, 2, 2, 20),
        ],
        empty_budget(),
        &abort,
      )
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], hour + 5, empty_budget(), &abort)
        .await?,
      2
    );
    cluster.inject_prewrite_conflict();
    store
      .delete_range(
        target,
        &raw_retention_range(hour + 5),
        empty_budget(),
        &abort,
      )
      .await?;
    let rows = store
      .scan_range(
        target,
        &raw_hour_range(0, hour + 5),
        empty_budget(),
        &abort,
      )
      .await?;
    assert!(rows.is_empty(), "conflicting delete must retry and converge");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
