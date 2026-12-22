//! Regression coverage for independent ledgers, three-tier summaries and lazy settlement.

use core::{
  cell::{Cell, RefCell},
  slice::from_ref,
};
use std::{error, result::Result as StdResult};

use anydb_base::{
  DatabaseId, EngineKind, KeyRange, MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget, UserId,
};
use anydb_kv_mock::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_tuple::KeyBuf;
use anydb_usage::{
  DB_SUMMARY_KEY_LEN, DB_SUMMARY_VALUE_LEN, DbSummary, Error, HOUR_MS, KvUsageStore,
  LOCAL_META_HARD_CAP, LocalMetaUsageBatch, LocalMetaUsageMap, LocalUsageBatch, LocalUsageMap,
  META_LEDGER_KEY_LEN, META_VALUE_LEN, MONTH_SUMMARY_VALUE_LEN, MonthSummary, ORG_SPACE_VALUE_LEN,
  OrgSpaceSummary, RAW_KEY_LEN, RAW_VALUE_LEN, RawUsageKey, Result, SYS_USAGE_DB_SUMMARY,
  SYS_USAGE_RAW_HOURLY, USER_SPACE_VALUE_LEN, USER_SUMMARY_KEY_LEN, UnifiedMetaUsageBatch,
  UnifiedUsageBatch, UsageCtx, UsageRow, UsageRow as RowAlias, UsageStore, UsageTarget,
  UserSpaceSummary, channel_pair, current_hour_ms, db_summary_key,
  decode_db_summary_key as decode_db_key, decode_meta_delta, decode_meta_ledger_key,
  decode_raw_delta, decode_raw_hourly_key, decode_user_summary_key, encode_meta_delta,
  encode_raw_delta, meta_ledger_key, meta_retention_range, month_end_hour, month_of_hour,
  month_start_hour, next_month, org_summary_key, prev_month, raw_hour_range, raw_hourly_key,
  raw_retention_range, table_range, user_summary_key,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

#[path = "raw_usage/lifecycle.rs"]
mod lifecycle;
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
  store: &KvUsageStore<ScopedMemKvStore>,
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
