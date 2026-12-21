//! Regression coverage for independent ledgers, three-tier summaries and lazy settlement.

use core::cell::{Cell, RefCell};
use std::{error, result::Result as StdResult};

use anydb_base::{
  DatabaseId, EngineKind, KeyRange, MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget, UserId,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tuple::KeyBuf;
use anydb_usage::{
  DB_SUMMARY_KEY_LEN, DB_SUMMARY_VALUE_LEN, DbSummary, Error, HOUR_MS, LOCAL_META_HARD_CAP,
  LocalMetaUsageBatch, LocalMetaUsageMap, LocalUsageBatch, LocalUsageMap, META_LEDGER_KEY_LEN,
  META_VALUE_LEN, MONTH_SUMMARY_VALUE_LEN, MonthSummary, ORG_SPACE_VALUE_LEN, OrgSpaceSummary,
  RAW_KEY_LEN, RAW_VALUE_LEN, RawUsageKey, Result, SYS_USAGE_RAW_HOURLY, TiKvUsageStore,
  USER_SPACE_VALUE_LEN, USER_SUMMARY_KEY_LEN, UnifiedMetaUsageBatch, UnifiedUsageBatch, UsageRow,
  UsageRow as RowAlias, UsageStore, UsageTarget, UserSpaceSummary, channel_pair, current_hour_ms,
  db_summary_key,
  decode_db_summary_key as decode_db_key, decode_meta_delta, decode_meta_ledger_key,
  decode_raw_delta, decode_raw_hourly_key, decode_user_summary_key, encode_meta_delta,
  encode_raw_delta, meta_ledger_key, meta_retention_range, month_end_hour, month_of_hour,
  month_start_hour, next_month, org_summary_key, prev_month, raw_hour_range, raw_hourly_key,
  raw_retention_range, table_range, user_summary_key,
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
  ) -> Result<Vec<RowAlias>> {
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

fn raw_row(
  target: UsageTarget,
  hour: u64,
  org: u64,
  db: u64,
  user: u64,
  delta: RawUsageDelta,
) -> UsageRow {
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
    value: KeyBuf::from_vec(encode_raw_delta(delta).to_vec()),
  }
}

fn meta_row(target: UsageTarget, hour: u64, org: u64, db: u64, delta: MetaUsageDelta) -> UsageRow {
  UsageRow {
    target,
    key: meta_ledger_key(&anydb_usage::MetaUsageKey {
      hour,
      org_id: org,
      db_id: db,
      node_id: 1,
      boot_epoch: 2,
    }),
    value: KeyBuf::from_vec(encode_meta_delta(delta).to_vec()),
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
fn raw_meta_and_summary_layouts_are_fixed_width() {
  let raw_key = raw_hourly_key(&RawUsageKey {
    hour: 9,
    org_id: 3,
    db_id: 5,
    user_id: 7,
    node_id: 11,
    boot_epoch: 13,
  });
  assert_eq!(raw_key.len(), RAW_KEY_LEN);
  let decoded = decode_raw_hourly_key(&raw_key).expect("valid raw key");
  assert_eq!((decoded.org_id, decoded.db_id, decoded.user_id), (3, 5, 7));
  assert_eq!((decoded.node_id, decoded.boot_epoch), (11, 13));

  let delta = RawUsageDelta::new(13, 17, -42).with_io_byte(1_001, 2_002);
  let encoded = encode_raw_delta(delta);
  assert_eq!(encoded.len(), RAW_VALUE_LEN);
  assert_eq!(decode_raw_delta(&encoded).expect("valid raw value"), delta);
  assert!(matches!(
    decode_raw_delta(&encoded[..RAW_VALUE_LEN - 1]),
    Err(Error::CorruptValue)
  ));

  let meta_key = meta_ledger_key(&anydb_usage::MetaUsageKey {
    hour: 9,
    org_id: 3,
    db_id: 5,
    node_id: 11,
    boot_epoch: 13,
  });
  assert_eq!(meta_key.len(), META_LEDGER_KEY_LEN);
  let meta = decode_meta_ledger_key(&meta_key).expect("valid meta key");
  assert_eq!((meta.hour, meta.org_id, meta.db_id), (9, 3, 5));
  let meta_delta = MetaUsageDelta::new(1_234, 2, 3, 4);
  let meta_encoded = encode_meta_delta(meta_delta);
  assert_eq!(meta_encoded.len(), META_VALUE_LEN);
  assert_eq!(
    decode_meta_delta(&meta_encoded).expect("valid meta value"),
    meta_delta
  );

  let db = DbSummary {
    owner_user_id: 7,
    as_of_hour: 100,
    data_byte: 1_000,
    meta_byte: 200,
    table_cnt: 3,
    obj_cnt: 4,
  };
  assert_eq!(DbSummary::decode(&db.encode()).expect("db"), db);
  assert_eq!(db.encode().len(), DB_SUMMARY_VALUE_LEN);
  assert_eq!(db_summary_key(1, 2).len(), DB_SUMMARY_KEY_LEN);
  assert_eq!(
    decode_db_key(&db_summary_key(1, 2)).expect("db key"),
    (1, 2)
  );

  let user_space = UserSpaceSummary {
    as_of_hour: 100,
    db_cnt: 1,
    table_cnt: 2,
    obj_cnt: 3,
    data_byte: 4_000,
    meta_byte: 500,
  };
  assert_eq!(
    UserSpaceSummary::decode(&user_space.encode()).expect("user space"),
    user_space
  );
  assert_eq!(user_space.encode().len(), USER_SPACE_VALUE_LEN);
  let org_space = OrgSpaceSummary {
    as_of_hour: 100,
    db_cnt: 1,
    table_cnt: 2,
    obj_cnt: 3,
    data_byte: 4_000,
    meta_byte: 500,
    org_meta_byte: 77,
  };
  assert_eq!(
    OrgSpaceSummary::decode(&org_space.encode()).expect("org space"),
    org_space
  );
  assert_eq!(org_space.encode().len(), ORG_SPACE_VALUE_LEN);
  assert_eq!(user_summary_key(1, 2, 202601).len(), USER_SUMMARY_KEY_LEN);
  assert_eq!(
    decode_user_summary_key(&user_summary_key(1, 2, 202601)).expect("user summary key"),
    (1, 2, 202601)
  );

  let month = MonthSummary {
    settled_until_hour: 50,
    read_row_cnt: 1,
    write_row_cnt: 2,
    read_byte: 3,
    write_byte: 4,
    settled_byte_hour: u128::MAX - 7,
  };
  let month_encoded = month.encode();
  assert_eq!(month_encoded.len(), MONTH_SUMMARY_VALUE_LEN);
  assert_eq!(MonthSummary::decode(&month_encoded).expect("month"), month);

  let jan_start = month_start_hour(202401);
  assert_eq!(month_of_hour(jan_start), 202401);
  assert_eq!(next_month(202412), 202501);
  assert_eq!(prev_month(202501), 202412);
  assert_eq!(month_end_hour(202402) - month_start_hour(202402), 29 * 24);
}

#[test]
fn local_maps_keep_raw_and_metadata_buffers_independent() {
  let mut raw = LocalUsageMap::with_limits(1, 2);
  let user = UserId::new(3);
  assert!(raw.record(
    OrgId::new(1),
    DatabaseId::new(1),
    user,
    1,
    RawUsageDelta::new(1, 0, 0)
  ));
  assert!(raw.record(
    OrgId::new(1),
    DatabaseId::new(1),
    user,
    2,
    RawUsageDelta::new(0, 1, 0)
  ));
  assert!(!raw.record(
    OrgId::new(1),
    DatabaseId::new(1),
    user,
    3,
    RawUsageDelta::new(0, 0, 1)
  ));
  assert_eq!(raw.dropped_cnt(), 1);
  assert_eq!(raw.len(), 2);

  let mut meta = LocalMetaUsageMap::with_limits(1, 4);
  assert!(meta.record(
    OrgId::new(1),
    DatabaseId::new(1),
    1,
    MetaUsageDelta::new(128, 1, 0, 0)
  ));
  assert!(!meta.is_empty());
  assert_eq!(meta.len(), 1);
  assert_eq!(raw.len(), 2);
  assert_eq!(LOCAL_META_HARD_CAP, 16_384);
  assert_eq!(meta.take_batch().len(), 1);
  assert!(meta.is_empty());

  let mut unified = UnifiedUsageBatch::with_limits(1, 3, 4);
  assert!(unified.record(
    (OrgId::new(1), DatabaseId::new(1), user, 1),
    RawUsageDelta::new(1, 0, 0)
  ));
  assert!(unified.high_water());
  let mut unified_meta = UnifiedMetaUsageBatch::with_limits(1, 3, 4);
  assert!(unified_meta.record(
    (OrgId::new(1), DatabaseId::new(1), 1),
    MetaUsageDelta::new(10, 0, 0, 0)
  ));
  assert!(unified_meta.high_water());
  assert_eq!(
    unified_meta.get((OrgId::new(1), DatabaseId::new(1), 1)),
    Some(MetaUsageDelta::new(10, 0, 0, 0))
  );
}

#[test]
fn collector_flushes_raw_and_meta_ledgers_independently() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (sender, receiver) = channel_pair(8);
    let sink = sender.sink();
    let mut collector = receiver.into_collector(9).with_engine(EngineKind::Pg);
    let store = MemoryStore::new();
    let (_abort_source, abort) = test_abort();
    let hour = current_hour_ms() / HOUR_MS;

    let mut meta_batch = LocalMetaUsageBatch::default();
    meta_batch.insert(
      (OrgId::new(1), DatabaseId::new(2), hour),
      MetaUsageDelta::new(256, 1, 2, 3),
    );
    sink
      .try_send_meta_batch(meta_batch)
      .map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 1);
    {
      let rows = store.rows.borrow();
      assert_eq!(rows.len(), 1);
      assert!(decode_meta_ledger_key(&rows[0].key).is_some());
      assert!(decode_raw_hourly_key(&rows[0].key).is_none());
      assert_eq!(
        decode_meta_delta(&rows[0].value)?,
        MetaUsageDelta::new(256, 1, 2, 3)
      );
    }
    store.rows.borrow_mut().clear();

    let mut raw_batch = LocalUsageBatch::default();
    raw_batch.insert(
      (OrgId::new(1), DatabaseId::new(2), UserId::new(4), hour),
      RawUsageDelta::new(5, 6, 70).with_io_byte(800, 900),
    );
    sink.try_send_batch(raw_batch).map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 1);
    {
      let rows = store.rows.borrow();
      assert_eq!(rows.len(), 1);
      let key = decode_raw_hourly_key(&rows[0].key).expect("raw key");
      assert_eq!(key.user_id, 4);
      assert_eq!(
        decode_raw_delta(&rows[0].value)?,
        RawUsageDelta::new(5, 6, 70).with_io_byte(800, 900)
      );
      assert!(decode_meta_ledger_key(&rows[0].key).is_none());
    }
    assert_eq!(collector.boot_epoch(), Some(42));
    assert_eq!(store.epoch_calls.get(), 1);

    let mut failed = LocalUsageBatch::default();
    failed.insert(
      (OrgId::new(1), DatabaseId::new(2), UserId::new(4), hour),
      RawUsageDelta::new(1, 0, 0),
    );
    sink.try_send_batch(failed).map_err(|_| "send failed")?;
    store.fail_next.set(true);
    assert!(
      collector
        .flush(&store, empty_budget(), &abort)
        .await
        .is_err()
    );
    assert_eq!(collector.boot_epoch(), Some(42));
    assert_eq!(collector.batch().dirty_cnt(), 1);
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn fold_multi_user_storage_conserves_and_tracks_traffic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, store) = open_store().await?;
    let _ = cluster;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let hour = 100_u64;
    let org = 1_u64;
    let db = 2_u64;
    let owner = UserId::new(2);
    let other = UserId::new(3);
    let big = 10_i64 << 20;
    let seed = vec![UsageRow {
      target,
      key: db_summary_key(org, db),
      value: KeyBuf::from_vec(
        DbSummary {
          owner_user_id: owner.get(),
          as_of_hour: 0,
          ..DbSummary::default()
        }
        .encode()
        .to_vec(),
      ),
    }];
    store
      .write_target(target, &seed, empty_budget(), &abort)
      .await?;
    let rows = vec![
      raw_row(
        target,
        hour,
        org,
        db,
        owner.get(),
        RawUsageDelta::new(10, 20, big).with_io_byte(300, 400),
      ),
      raw_row(
        target,
        hour,
        org,
        db,
        other.get(),
        RawUsageDelta::new(30, 40, -big).with_io_byte(500, 600),
      ),
    ];
    store
      .write_target(target, &rows, empty_budget(), &abort)
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
        .await?,
      2
    );
    let db_summary = store
      .read_db_summary(
        target,
        OrgId::new(org),
        DatabaseId::new(db),
        empty_budget(),
        &abort,
      )
      .await?
      .ok_or("db summary")?;
    assert_eq!(db_summary.data_byte, 0);
    assert_eq!(db_summary.owner_user_id, owner.get());
    let owner_space = store
      .read_user_space(target, OrgId::new(org), owner, empty_budget(), &abort)
      .await?
      .ok_or("owner space")?;
    assert_eq!(owner_space.data_byte, 0);
    let month = month_of_hour(hour);
    let owner_month = store
      .read_user_month(
        target,
        OrgId::new(org),
        owner,
        month,
        hour + 1,
        empty_budget(),
        &abort,
      )
      .await?
      .ok_or("owner month")?;
    assert_eq!(owner_month.read_row_cnt, 10);
    assert_eq!(owner_month.write_row_cnt, 20);
    assert_eq!(owner_month.read_byte, 300);
    assert_eq!(owner_month.write_byte, 400);
    let other_month = store
      .read_user_month(
        target,
        OrgId::new(org),
        other,
        month,
        hour + 1,
        empty_budget(),
        &abort,
      )
      .await?
      .ok_or("other month")?;
    assert_eq!(other_month.read_row_cnt, 30);
    assert_eq!(other_month.write_byte, 600);
    assert!(
      store
        .scan_range(
          target,
          &raw_retention_range(hour + 1),
          empty_budget(),
          &abort
        )
        .await?
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn fold_meta_only_updates_database_user_and_org_without_raw_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let hour = 50_u64;
    let row = meta_row(target, hour, 9, 12, MetaUsageDelta::new(4_096, 1, 2, 3));
    store
      .write_target(target, &[row], empty_budget(), &abort)
      .await?;
    assert!(
      store
        .scan_range(target, &raw_hour_range(0, hour + 1), empty_budget(), &abort)
        .await?
        .is_empty()
    );
    assert_eq!(
      store
        .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
        .await?,
      1
    );
    assert!(
      store
        .scan_range(
          target,
          &meta_retention_range(hour + 1),
          empty_budget(),
          &abort
        )
        .await?
        .is_empty()
    );
    let db = store
      .read_db_summary(
        target,
        OrgId::new(9),
        DatabaseId::new(12),
        empty_budget(),
        &abort,
      )
      .await?
      .ok_or("db")?;
    assert_eq!((db.meta_byte, db.table_cnt, db.obj_cnt), (4_096, 2, 3));
    let org_space = store
      .read_org_space(target, OrgId::new(9), empty_budget(), &abort)
      .await?
      .ok_or("org")?;
    assert_eq!(org_space.meta_byte, 4_096);
    assert_eq!(org_space.db_cnt, 1);
    assert_eq!(org_space.table_cnt, 2);
    assert_eq!(org_space.obj_cnt, 3);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn idle_entities_settle_without_folding_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let hour = 720_u64;
    let month = month_of_hour(0);
    let total = 3 * 1024 * 1024_u64;
    let org = OrgId::new(5);
    let user = UserId::new(6);
    let rows = vec![
      UsageRow {
        target,
        key: user_summary_key(org.get(), user.get(), 0),
        value: KeyBuf::from_vec(
          UserSpaceSummary {
            data_byte: total,
            ..UserSpaceSummary::default()
          }
          .encode()
          .to_vec(),
        ),
      },
      UsageRow {
        target,
        key: user_summary_key(org.get(), user.get(), month),
        value: KeyBuf::from_vec(MonthSummary::default().encode().to_vec()),
      },
      UsageRow {
        target,
        key: org_summary_key(org.get(), 0),
        value: KeyBuf::from_vec(
          OrgSpaceSummary {
            data_byte: total,
            ..OrgSpaceSummary::default()
          }
          .encode()
          .to_vec(),
        ),
      },
      UsageRow {
        target,
        key: org_summary_key(org.get(), month),
        value: KeyBuf::from_vec(MonthSummary::default().encode().to_vec()),
      },
    ];
    store
      .write_target(target, &rows, empty_budget(), &abort)
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], hour, empty_budget(), &abort)
        .await?,
      0
    );
    assert_eq!(
      store
        .user_byte_hour(target, org, user, month, hour, empty_budget(), &abort)
        .await?,
      u128::from(total) * u128::from(hour)
    );
    assert_eq!(
      store
        .org_byte_hour(target, org, month, hour, empty_budget(), &abort)
        .await?,
      u128::from(total) * u128::from(hour)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn transfer_and_retire_conserve_org_user_and_metadata_totals() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let org = OrgId::new(10);
    let db = DatabaseId::new(20);
    let from = UserId::new(1);
    let to = UserId::new(2);
    let db_summary = DbSummary {
      owner_user_id: from.get(),
      as_of_hour: 1,
      data_byte: 1_000,
      meta_byte: 500,
      table_cnt: 2,
      obj_cnt: 3,
    };
    let user_space = UserSpaceSummary {
      as_of_hour: 1,
      db_cnt: 1,
      table_cnt: 2,
      obj_cnt: 3,
      data_byte: 1_000,
      meta_byte: 500,
    };
    let org_space = OrgSpaceSummary {
      as_of_hour: 1,
      db_cnt: 1,
      table_cnt: 2,
      obj_cnt: 3,
      data_byte: 1_000,
      meta_byte: 500,
      org_meta_byte: 77,
    };
    let rows = vec![
      UsageRow {
        target,
        key: db_summary_key(org.get(), db.get()),
        value: KeyBuf::from_vec(db_summary.encode().to_vec()),
      },
      UsageRow {
        target,
        key: user_summary_key(org.get(), from.get(), 0),
        value: KeyBuf::from_vec(user_space.encode().to_vec()),
      },
      UsageRow {
        target,
        key: org_summary_key(org.get(), 0),
        value: KeyBuf::from_vec(org_space.encode().to_vec()),
      },
    ];
    store
      .write_target(target, &rows, empty_budget(), &abort)
      .await?;

    store
      .transfer_db_owner(target, org, db, from, to, 50, empty_budget(), &abort)
      .await?;
    let after_transfer = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("db")?;
    assert_eq!(after_transfer.owner_user_id, to.get());
    let from_space = store
      .read_user_space(target, org, from, empty_budget(), &abort)
      .await?
      .ok_or("from")?;
    let to_space = store
      .read_user_space(target, org, to, empty_budget(), &abort)
      .await?
      .ok_or("to")?;
    let org_after = store
      .read_org_space(target, org, empty_budget(), &abort)
      .await?
      .ok_or("org")?;
    assert_eq!(from_space.total_byte(), 0);
    assert_eq!(to_space.total_byte(), 1_500);
    assert_eq!(org_after.total_byte(), 1_577);
    assert_eq!(
      to_space.total_byte() + org_after.org_meta_byte,
      org_after.total_byte()
    );

    let retired = store
      .retire_db_summary(target, org, db, 60, empty_budget(), &abort)
      .await?;
    assert!(retired.is_some());
    assert!(
      store
        .read_db_summary(target, org, db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    let to_after = store
      .read_user_space(target, org, to, empty_budget(), &abort)
      .await?
      .ok_or("to after")?;
    let org_final = store
      .read_org_space(target, org, empty_budget(), &abort)
      .await?
      .ok_or("org final")?;
    assert_eq!(to_after.total_byte(), 0);
    assert_eq!(org_final.data_byte, 0);
    assert_eq!(org_final.meta_byte, 0);
    assert_eq!(org_final.org_meta_byte, 77);
    assert_eq!(org_final.total_byte(), 77);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_month_fold_freezes_old_month_and_starts_new_month() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let org = OrgId::new(30);
    let db = DatabaseId::new(40);
    let jan_last = month_end_hour(202601) - 1;
    let jan_row = meta_row(
      target,
      jan_last,
      org.get(),
      db.get(),
      MetaUsageDelta::new(1_000, 1, 0, 0),
    );
    store
      .write_target(target, &[jan_row], empty_budget(), &abort)
      .await?;
    store
      .fold_sealed_hours([target], jan_last + 1, empty_budget(), &abort)
      .await?;
    let jan_integral = store
      .org_byte_hour(target, org, 202601, jan_last + 1, empty_budget(), &abort)
      .await?;
    assert_eq!(jan_integral, 1_000);

    let feb_hour = month_start_hour(202602) + 10;
    let feb_row = meta_row(
      target,
      feb_hour,
      org.get(),
      db.get(),
      MetaUsageDelta::new(1_000, 0, 0, 0),
    );
    store
      .write_target(target, &[feb_row], empty_budget(), &abort)
      .await?;
    store
      .fold_sealed_hours([target], feb_hour + 1, empty_budget(), &abort)
      .await?;
    let jan_after = store
      .org_byte_hour(target, org, 202601, feb_hour + 1, empty_budget(), &abort)
      .await?;
    let feb_integral = store
      .org_byte_hour(target, org, 202602, feb_hour + 1, empty_budget(), &abort)
      .await?;
    assert_eq!(jan_after, 1_000);
    assert_eq!(feb_integral, 1_000 * 10 + 2_000);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_ranges_cover_all_usage_tables() {
  let range = table_range(SYS_USAGE_RAW_HOURLY);
  assert!(range.try_to_kv_bounds().is_some());
}
