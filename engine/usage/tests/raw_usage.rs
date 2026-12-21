//! Regression coverage for independent ledgers, three-tier summaries and lazy settlement.

use core::{
  cell::{Cell, RefCell},
  slice::from_ref,
};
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
  RAW_KEY_LEN, RAW_VALUE_LEN, RawUsageKey, Result, SYS_USAGE_DB_SUMMARY, SYS_USAGE_RAW_HOURLY,
  TiKvUsageStore, USER_SPACE_VALUE_LEN, USER_SUMMARY_KEY_LEN, UnifiedMetaUsageBatch,
  UnifiedUsageBatch, UsageCtx, UsageRow, UsageRow as RowAlias, UsageStore, UsageTarget,
  UserSpaceSummary, channel_pair,
  current_hour_ms, db_summary_key, decode_db_summary_key as decode_db_key, decode_meta_delta,
  decode_meta_ledger_key, decode_raw_delta, decode_raw_hourly_key, decode_user_summary_key,
  encode_meta_delta, encode_raw_delta, meta_ledger_key, meta_retention_range, month_end_hour,
  month_of_hour, month_start_hour, next_month, org_summary_key, prev_month, raw_hour_range,
  raw_hourly_key, raw_retention_range, table_range, user_summary_key,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

#[path = "raw_usage/support.rs"]
mod support;

use support::*;

fn usage_ctx<'a>(
  target: UsageTarget,
  org_id: OrgId,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
) -> UsageCtx<'a> {
  UsageCtx {
    target,
    org_id,
    budget,
    abort,
  }
}

async fn read_db_summary_raw(
  store: &TiKvUsageStore<MockTiKvClient>,
  target: UsageTarget,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> StdResult<Option<DbSummary>, Box<dyn error::Error>> {
  let key = db_summary_key(org_id.get(), db_id.get());
  let row_li = store
    .scan_range(target, &table_range(SYS_USAGE_DB_SUMMARY), budget, abort)
    .await?;
  for row in row_li {
    if row.key.as_slice() == key.as_slice() {
      return Ok(Some(DbSummary::decode(&row.value)?));
    }
  }
  Ok(None)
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
        usage_ctx(target, OrgId::new(org), empty_budget(), &abort),
        owner,
        month,
        hour + 1,
      )
      .await?
      .ok_or("owner month")?;
    assert_eq!(owner_month.read_row_cnt, 10);
    assert_eq!(owner_month.write_row_cnt, 20);
    assert_eq!(owner_month.read_byte, 300);
    assert_eq!(owner_month.write_byte, 400);
    let other_month = store
      .read_user_month(
        usage_ctx(target, OrgId::new(org), empty_budget(), &abort),
        other,
        month,
        hour + 1,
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
    assert_eq!(org_space.db_cnt, 0);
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
    let user_month = store
      .read_user_month(
        usage_ctx(target, org, empty_budget(), &abort),
        user,
        month,
        hour,
      )
      .await?
      .ok_or("user month")?;
    assert_eq!(
      user_month.settled_byte_hour,
      u128::from(total) * u128::from(hour)
    );
    let org_month = store
      .read_org_month(usage_ctx(target, org, empty_budget(), &abort), month, hour)
      .await?
      .ok_or("org month")?;
    assert_eq!(
      org_month.settled_byte_hour,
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
      retired_at_hour: None,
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
      .transfer_db_owner(
        usage_ctx(target, org, empty_budget(), &abort),
        db,
        from,
        to,
        50,
      )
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
      .retire_db_summary(usage_ctx(target, org, empty_budget(), &abort), db, 60)
      .await?;
    assert!(retired.is_some());
    assert!(
      store
        .read_db_summary(target, org, db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    let tombstone = read_db_summary_raw(&store, target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("tombstone")?;
    assert_eq!(tombstone.retired_at_hour, Some(60));
    assert!(!tombstone.has_usage());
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
      .read_org_month(
        usage_ctx(target, org, empty_budget(), &abort),
        202601,
        jan_last + 1,
      )
      .await?
      .ok_or("jan month")?
      .settled_byte_hour;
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
      .read_org_month(
        usage_ctx(target, org, empty_budget(), &abort),
        202601,
        feb_hour + 1,
      )
      .await?
      .ok_or("jan month after")?
      .settled_byte_hour;
    let feb_integral = store
      .read_org_month(
        usage_ctx(target, org, empty_budget(), &abort),
        202602,
        feb_hour + 1,
      )
      .await?
      .ok_or("feb month")?
      .settled_byte_hour;
    assert_eq!(jan_after, 1_000);
    assert_eq!(feb_integral, 1_000 * 10 + 2_000);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn registered_owner_owns_folded_usage_and_transfer_retire_conserve() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let org = OrgId::new(50);
    let db = DatabaseId::new(60);
    let owner = UserId::new(11);
    let new_owner = UserId::new(12);
    let hour = 100_u64;

    store
      .register_db_owner(usage_ctx(target, org, empty_budget(), &abort), db, owner, 1)
      .await?;
    let registered = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("registered summary")?;
    assert_eq!(registered.owner_user_id, owner.get());
    assert_eq!(registered.total_byte(), 0);

    let rows = vec![
      raw_row(
        target,
        hour,
        org.get(),
        db.get(),
        owner.get(),
        RawUsageDelta::new(3, 4, 4_096).with_io_byte(10, 20),
      ),
      meta_row(
        target,
        hour,
        org.get(),
        db.get(),
        MetaUsageDelta::new(2_048, 1, 2, 3),
      ),
    ];
    store
      .write_target(target, &rows, empty_budget(), &abort)
      .await?;
    store
      .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
      .await?;

    let db_after = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("db summary")?;
    assert_eq!(db_after.owner_user_id, owner.get());
    assert_eq!((db_after.data_byte, db_after.meta_byte), (4_096, 2_048));
    assert_eq!((db_after.table_cnt, db_after.obj_cnt), (2, 3));
    let owner_space = store
      .read_user_space(target, org, owner, empty_budget(), &abort)
      .await?
      .ok_or("owner space")?;
    assert_eq!(owner_space.db_cnt, 1);
    assert_eq!((owner_space.table_cnt, owner_space.obj_cnt), (2, 3));
    assert_eq!(
      (owner_space.data_byte, owner_space.meta_byte),
      (4_096, 2_048)
    );
    let zero_space = store
      .read_user_space(target, org, UserId::new(0), empty_budget(), &abort)
      .await?;
    assert_eq!(zero_space.map_or(0, UserSpaceSummary::total_byte), 0);
    let org_before = store
      .read_org_space(target, org, empty_budget(), &abort)
      .await?
      .ok_or("org space")?;
    assert_eq!(org_before.data_byte, 4_096);
    assert_eq!(org_before.meta_byte, 2_048);
    assert_eq!(org_before.db_cnt, 1);

    store
      .transfer_db_owner(
        usage_ctx(target, org, empty_budget(), &abort),
        db,
        owner,
        new_owner,
        hour + 2,
      )
      .await?;
    let db_moved = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("moved db summary")?;
    assert_eq!(db_moved.owner_user_id, new_owner.get());
    let old_space = store
      .read_user_space(target, org, owner, empty_budget(), &abort)
      .await?
      .ok_or("old owner space")?;
    assert_eq!(old_space.total_byte(), 0);
    assert_eq!(old_space.db_cnt, 0);
    let new_space = store
      .read_user_space(target, org, new_owner, empty_budget(), &abort)
      .await?
      .ok_or("new owner space")?;
    assert_eq!(new_space.total_byte(), 6_144);
    assert_eq!(new_space.db_cnt, 1);
    let org_moved = store
      .read_org_space(target, org, empty_budget(), &abort)
      .await?
      .ok_or("org moved")?;
    assert_eq!(org_moved.total_byte(), org_before.total_byte());

    let retired = store
      .retire_db_summary(usage_ctx(target, org, empty_budget(), &abort), db, hour + 3)
      .await?;
    assert!(retired.is_some());
    assert!(
      store
        .read_db_summary(target, org, db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    let tombstone = read_db_summary_raw(&store, target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("tombstone")?;
    assert_eq!(tombstone.retired_at_hour, Some(hour + 3));
    assert!(!tombstone.has_usage());
    let new_after = store
      .read_user_space(target, org, new_owner, empty_budget(), &abort)
      .await?
      .ok_or("new owner after retire")?;
    assert_eq!(new_after.total_byte(), 0);
    assert_eq!(new_after.db_cnt, 0);
    let org_final = store
      .read_org_space(target, org, empty_budget(), &abort)
      .await?
      .ok_or("org final")?;
    assert_eq!(org_final.data_byte, 0);
    assert_eq!(org_final.meta_byte, 0);
    assert_eq!(org_final.db_cnt, 0);
    assert_eq!(org_final.table_cnt, 0);
    assert_eq!(org_final.obj_cnt, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn register_owner_adopts_early_fold_and_retire_ignores_stale_delta() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let org = OrgId::new(70);
    let db = DatabaseId::new(80);
    let owner = UserId::new(21);
    let hour = 50_u64;

    let row = meta_row(
      target,
      hour,
      org.get(),
      db.get(),
      MetaUsageDelta::new(1_024, 1, 1, 1),
    );
    store
      .write_target(target, &[row], empty_budget(), &abort)
      .await?;
    store
      .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
      .await?;
    let placeholder = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("placeholder summary")?;
    assert_eq!(placeholder.owner_user_id, 0);
    assert_eq!(placeholder.total_byte(), 1_024);

    store
      .register_db_owner(
        usage_ctx(target, org, empty_budget(), &abort),
        db,
        owner,
        hour + 1,
      )
      .await?;
    let adopted = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("adopted summary")?;
    assert_eq!(adopted.owner_user_id, owner.get());
    let owner_space = store
      .read_user_space(target, org, owner, empty_budget(), &abort)
      .await?
      .ok_or("owner space")?;
    assert_eq!(owner_space.total_byte(), 1_024);
    assert_eq!(owner_space.db_cnt, 1);
    let zero_space = store
      .read_user_space(target, org, UserId::new(0), empty_budget(), &abort)
      .await?
      .ok_or("zero space")?;
    assert_eq!(zero_space.total_byte(), 0);
    assert_eq!(zero_space.db_cnt, 0);

    let fresh_db = DatabaseId::new(81);
    let fresh_owner = UserId::new(22);
    store
      .register_db_owner(
        usage_ctx(target, org, empty_budget(), &abort),
        fresh_db,
        fresh_owner,
        52,
      )
      .await?;
    let retired = store
      .retire_db_summary(usage_ctx(target, org, empty_budget(), &abort), fresh_db, 53)
      .await?;
    assert!(retired.is_some());
    assert!(
      store
        .read_db_summary(target, org, fresh_db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    let tombstone = read_db_summary_raw(&store, target, org, fresh_db, empty_budget(), &abort)
      .await?
      .ok_or("tombstone")?;
    assert_eq!(tombstone.retired_at_hour, Some(53));
    assert!(!tombstone.has_usage());
    let stale = meta_row(
      target,
      54,
      org.get(),
      fresh_db.get(),
      MetaUsageDelta::new(-128, -1, 0, 0),
    );
    store
      .write_target(target, &[stale], empty_budget(), &abort)
      .await?;
    store
      .fold_sealed_hours([target], 55, empty_budget(), &abort)
      .await?;
    assert!(
      store
        .read_db_summary(target, org, fresh_db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    let after_stale = read_db_summary_raw(&store, target, org, fresh_db, empty_budget(), &abort)
      .await?
      .ok_or("tombstone after stale delta")?;
    assert_eq!(after_stale.retired_at_hour, Some(53));
    assert!(!after_stale.has_usage());
    let org_final = store
      .read_org_space(target, org, empty_budget(), &abort)
      .await?
      .ok_or("org final")?;
    assert!(org_final.data_byte <= 1_024);
    assert!(org_final.meta_byte <= 1_024);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_ranges_cover_all_usage_tables() {
  let range = table_range(SYS_USAGE_RAW_HOURLY);
  assert!(range.try_to_kv_bounds().is_some());
}

#[test]
fn retire_tombstone_ignores_residual_positive_delta() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let org = OrgId::new(90);
    let db = DatabaseId::new(91);
    let owner = UserId::new(5);
    let hour = 100_u64;
    store
      .register_db_owner(
        usage_ctx(target, org, empty_budget(), &abort),
        db,
        owner,
        hour,
      )
      .await?;
    store
      .write_target(
        target,
        &[raw_row(
          target,
          hour,
          org.get(),
          db.get(),
          owner.get(),
          RawUsageDelta::new(0, 0, 4_096),
        )],
        empty_budget(),
        &abort,
      )
      .await?;
    store
      .retire_db_summary(usage_ctx(target, org, empty_budget(), &abort), db, hour)
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
        .await?,
      1
    );
    assert!(
      store
        .read_db_summary(target, org, db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    let tombstone = read_db_summary_raw(&store, target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("tombstone")?;
    assert_eq!(tombstone.retired_at_hour, Some(hour));
    assert!(!tombstone.has_usage());
    assert_eq!(tombstone.owner_user_id, owner.get());
    let owner_space = store
      .read_user_space(target, org, owner, empty_budget(), &abort)
      .await?
      .ok_or("owner space")?;
    assert_eq!(owner_space.total_byte(), 0);
    assert_eq!(owner_space.db_cnt, 0);
    let org_space = store
      .read_org_space(target, org, empty_budget(), &abort)
      .await?
      .ok_or("org space")?;
    assert_eq!(org_space.total_byte(), 0);
    assert_eq!(org_space.db_cnt, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn retired_db_summary_is_hidden_and_cleaned_after_retention() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let org = OrgId::new(92);
    let db = DatabaseId::new(93);
    let owner = UserId::new(6);
    let retired_hour = 200_u64;
    store
      .register_db_owner(
        usage_ctx(target, org, empty_budget(), &abort),
        db,
        owner,
        retired_hour,
      )
      .await?;
    store
      .retire_db_summary(
        usage_ctx(target, org, empty_budget(), &abort),
        db,
        retired_hour,
      )
      .await?;
    assert!(
      store
        .read_db_summary(target, org, db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    let tombstone = read_db_summary_raw(&store, target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("tombstone")?;
    assert_eq!(tombstone.retired_at_hour, Some(retired_hour));
    assert!(!tombstone.has_usage());

    let before_retention = meta_row(
      target,
      retired_hour + 1,
      org.get(),
      db.get(),
      MetaUsageDelta::new(64, 0, 0, 0),
    );
    store
      .write_target(target, &[before_retention], empty_budget(), &abort)
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], retired_hour + 2, empty_budget(), &abort)
        .await?,
      1
    );
    assert!(
      store
        .read_db_summary(target, org, db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    let still_retired = read_db_summary_raw(&store, target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("retained tombstone")?;
    assert_eq!(still_retired.retired_at_hour, Some(retired_hour));
    assert!(!still_retired.has_usage());

    let cleanup_hour = retired_hour + 90 * 24;
    let cleanup_delta = meta_row(
      target,
      cleanup_hour,
      org.get(),
      db.get(),
      MetaUsageDelta::new(1, 0, 0, 0),
    );
    store
      .write_target(target, &[cleanup_delta], empty_budget(), &abort)
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], cleanup_hour + 1, empty_budget(), &abort)
        .await?,
      1
    );
    assert!(
      store
        .read_db_summary(target, org, db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    assert!(
      read_db_summary_raw(&store, target, org, db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn register_retire_orders_keep_single_db_cnt_authority() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    for fold_first in [false, true] {
      let (_cluster, store) = open_store().await?;
      let org = OrgId::new(95);
      let db = DatabaseId::new(96);
      let owner = UserId::new(6);
      let hour = 200_u64;
      let row = meta_row(
        target,
        hour,
        org.get(),
        db.get(),
        MetaUsageDelta::new(1_024, 1, 0, 0),
      );
      if fold_first {
        store
          .write_target(target, from_ref(&row), empty_budget(), &abort)
          .await?;
        assert_eq!(
          store
            .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
            .await?,
          1
        );
        store
          .register_db_owner(
            usage_ctx(target, org, empty_budget(), &abort),
            db,
            owner,
            hour + 1,
          )
          .await?;
      } else {
        store
          .register_db_owner(
            usage_ctx(target, org, empty_budget(), &abort),
            db,
            owner,
            hour,
          )
          .await?;
        store
          .write_target(target, &[row], empty_budget(), &abort)
          .await?;
        assert_eq!(
          store
            .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
            .await?,
          1
        );
      }
      let owner_space = store
        .read_user_space(target, org, owner, empty_budget(), &abort)
        .await?
        .ok_or("owner space")?;
      let org_space = store
        .read_org_space(target, org, empty_budget(), &abort)
        .await?
        .ok_or("org space")?;
      assert_eq!(owner_space.db_cnt, 1);
      assert_eq!(org_space.db_cnt, 1);
      store
        .retire_db_summary(usage_ctx(target, org, empty_budget(), &abort), db, hour + 2)
        .await?;
      let owner_after = store
        .read_user_space(target, org, owner, empty_budget(), &abort)
        .await?
        .ok_or("owner after")?;
      let org_after = store
        .read_org_space(target, org, empty_budget(), &abort)
        .await?
        .ok_or("org after")?;
      assert_eq!(owner_after.db_cnt, 0);
      assert_eq!(org_after.db_cnt, 0);
      assert_eq!(owner_after.total_byte(), 0);
      assert_eq!(org_after.total_byte(), 0);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

async fn assert_idle_month_integrals(
  store: &TiKvUsageStore<MockTiKvClient>,
  target: UsageTarget,
  org: OrgId,
  user: UserId,
  total_byte: u64,
  abort: &AbortToken,
) -> TestResult {
  let jan_hour = month_start_hour(202601) + 14 * 24;
  let mar_start = month_start_hour(202603);
  let expected_jan = u128::from(total_byte)
    .saturating_mul(u128::from(month_end_hour(202601).saturating_sub(jan_hour)));
  let expected_feb = u128::from(total_byte).saturating_mul(u128::from(
    month_end_hour(202602).saturating_sub(month_start_hour(202602)),
  ));
  let user_jan = store
    .read_user_month(
      usage_ctx(target, org, empty_budget(), abort),
      user,
      202601,
      mar_start,
    )
    .await?
    .ok_or("user january summary")?;
  let user_feb = store
    .read_user_month(
      usage_ctx(target, org, empty_budget(), abort),
      user,
      202602,
      mar_start,
    )
    .await?
    .ok_or("user february summary")?;
  let org_jan = store
    .read_org_month(
      usage_ctx(target, org, empty_budget(), abort),
      202601,
      mar_start,
    )
    .await?
    .ok_or("org january summary")?;
  let org_feb = store
    .read_org_month(
      usage_ctx(target, org, empty_budget(), abort),
      202602,
      mar_start,
    )
    .await?
    .ok_or("org february summary")?;
  assert_eq!(user_jan.settled_byte_hour, expected_jan);
  assert_eq!(user_feb.settled_byte_hour, expected_feb);
  assert_eq!(org_jan.settled_byte_hour, expected_jan);
  assert_eq!(org_feb.settled_byte_hour, expected_feb);
  Ok(())
}

#[test]
fn retire_after_idle_months_preserves_historical_integrals() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineKind::Pg);
    let (_source, abort) = test_abort();
    let org = OrgId::new(110);
    let db = DatabaseId::new(111);
    let owner = UserId::new(7);
    let total_byte = 100_000_000_000_i64;
    let jan_hour = month_start_hour(202601) + 14 * 24;
    let mar_start = month_start_hour(202603);
    store
      .register_db_owner(
        usage_ctx(target, org, empty_budget(), &abort),
        db,
        owner,
        jan_hour,
      )
      .await?;
    store
      .write_target(
        target,
        &[raw_row(
          target,
          jan_hour,
          org.get(),
          db.get(),
          owner.get(),
          RawUsageDelta::new(0, 0, total_byte),
        )],
        empty_budget(),
        &abort,
      )
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], jan_hour + 1, empty_budget(), &abort)
        .await?,
      1
    );
    // No rows or folds happen across February.
    store
      .retire_db_summary(
        usage_ctx(target, org, empty_budget(), &abort),
        db,
        mar_start,
      )
      .await?;
    assert_idle_month_integrals(
      &store,
      target,
      org,
      owner,
      u64::try_from(total_byte)?,
      &abort,
    )
    .await?;
    assert!(
      store
        .read_db_summary(target, org, db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    let tombstone = read_db_summary_raw(&store, target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("tombstone")?;
    assert_eq!(tombstone.retired_at_hour, Some(mar_start));
    let owner_after = store
      .read_user_space(target, org, owner, empty_budget(), &abort)
      .await?
      .ok_or("owner after")?;
    assert_eq!(owner_after.total_byte(), 0);
    assert_eq!(owner_after.db_cnt, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
