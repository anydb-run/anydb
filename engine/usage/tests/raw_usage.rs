//! Integration tests for raw R03 usage accounting, folding, lifecycle and cross-month rollover.

use core::{
  cell::{Cell, RefCell},
  slice::from_ref,
};
use std::{error, result::Result as StdResult};

use anydb_base::{
  DatabaseId, KeyRange, MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget, UserId,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_rel_sys::{
  USAGE_DELTA_SCHEMA, USAGE_META_DELTA_SCHEMA, USAGE_PUB_SCHEMA, USAGE_ROLLUP_SCHEMA,
  UsageDeltaRow, UsageDeltaRowKey, UsageMetaDeltaRow, UsageMetaDeltaRowKey, UsageRollupRow,
};
use anydb_spi_rel::{RelKey, RelRow};
use anydb_spi_type::EngineId;
use anydb_usage::{
  Error as UsageError, GRANULARITY_LIFETIME, GRANULARITY_MONTH, KvUsageStore, LocalMetaUsageBatch,
  LocalMetaUsageMap, LocalUsageBatch, LocalUsageMap, Result, SUBJECT_DB, SUBJECT_TENANT,
  SUBJECT_USER, UnifiedMetaUsageBatch, UnifiedUsageBatch, UsageCtx, UsageRow, UsageStore,
  UsageTarget, all_colocated_range, channel_pair, current_hour_ms, decode_usage_delta_row,
  decode_usage_meta_delta_row, decode_usage_rollup_row, delta_to_usage_row, encode_usage_delta_row,
  encode_usage_meta_delta_row, encode_usage_rollup_row, meta_delta_from_row, meta_delta_to_row,
  month_end_hour, month_of_hour, month_start_hour, parse_colocated_usage_key, raw_delta_from_row,
  tenant_table_range, usage_delta_key, usage_meta_delta_key, usage_pub_key, usage_rollup_key,
};
use hio_sync::{AbortSource, AbortToken};

#[path = "raw_usage/cancel.rs"]
mod cancel;
#[path = "raw_usage/lifecycle.rs"]
mod lifecycle;
#[path = "raw_usage/support.rs"]
mod support;

use support::*;

type TestResult = StdResult<(), Box<dyn error::Error>>;

const GRANULARITY_META_EXTRA: u8 = 4;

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
) -> Result<Option<(u64, Option<u64>, bool)>> {
  let key = usage_rollup_key(
    org_id.get(),
    SUBJECT_DB,
    db_id.get(),
    EngineId::PG.get(),
    GRANULARITY_LIFETIME,
    0,
  );
  let row_li = store
    .scan_range(
      target,
      &tenant_table_range(org_id.get(), &USAGE_ROLLUP_SCHEMA),
      budget,
      abort,
    )
    .await?;
  let Some(found) = row_li.into_iter().find(|row| row.key == key) else {
    return Ok(None);
  };
  let decoded = decode_usage_rollup_row(found.value.as_slice())?;
  let retired = (decoded.out_byte != u64::MAX).then_some(decoded.out_byte);
  let has_usage = decoded.byte_cnt > 0 || decoded.obj_cnt > 0;
  Ok(Some((decoded.in_byte, retired, has_usage)))
}

#[test]
fn collector_flushes_raw_and_meta_ledgers_independently() -> TestResult {
  block_on(async {
    let (sender, receiver) = channel_pair(8);
    let sink = sender.sink();
    let mut collector = receiver.into_collector(9).with_engine(EngineId::PG);
    let store = MemoryStore::new();
    let (_source, abort) = test_abort();
    let hour = current_hour_ms() / anydb_usage::HOUR_MS;

    let mut meta_batch = LocalMetaUsageBatch::default();
    meta_batch.insert(
      (OrgId::new(1), DatabaseId::new(2), hour),
      MetaUsageDelta::new(256, 0, 0, 3),
    );
    sink
      .try_send_meta_batch(meta_batch)
      .map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 1);
    {
      let rows = store.rows.borrow();
      assert_eq!(rows.len(), 1);
      let (_, table_id, tag) =
        parse_colocated_usage_key(rows[0].key.as_slice()).expect("colocated key");
      assert_eq!(table_id, UsageMetaDeltaRow::TABLE);
      assert_eq!(tag, b'r');
      let pk = UsageMetaDeltaRowKey::decode(&rows[0].key.as_slice()[19..]).expect("meta pk");
      assert_eq!(pk.resource_id, 2);
      assert_eq!(pk.boot_epoch, 42);
      let row = decode_usage_meta_delta_row(rows[0].value.as_slice())?;
      assert_eq!(meta_delta_from_row(&row), MetaUsageDelta::new(256, 0, 0, 3));
    }
    store.rows.borrow_mut().clear();

    let mut raw_batch = LocalUsageBatch::default();
    raw_batch.insert(
      (OrgId::new(1), DatabaseId::new(2), UserId::new(4), hour),
      RawUsageDelta::new(5, 6, 70).with_io_byte(800, 900),
    );
    sink.try_send_batch(raw_batch).map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 2);
    {
      let rows = store.rows.borrow();
      assert_eq!(rows.len(), 2);
      let user_row = rows
        .iter()
        .find(|row| {
          parse_colocated_usage_key(row.key.as_slice())
            .and_then(|(_, table_id, tag)| {
              (table_id == UsageDeltaRow::TABLE && tag == b'r')
                .then(|| UsageDeltaRowKey::decode(&row.key.as_slice()[19..]).ok())
            })
            .flatten()
            .is_some_and(|pk| pk.subject_kind == SUBJECT_USER && pk.subject_id == 4)
        })
        .expect("user usage_delta row");
      let decoded = decode_usage_delta_row(user_row.value.as_slice())?;
      assert_eq!(
        raw_delta_from_row(&decoded),
        RawUsageDelta::new(5, 6, 70).with_io_byte(800, 900)
      );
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
    assert!(matches!(
      collector.flush(&store, empty_budget(), &abort).await,
      Err(UsageError::InvalidUsage)
    ));
    assert_eq!(collector.boot_epoch(), Some(42));
    assert_eq!(collector.batch().dirty_cnt(), 1);
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn fold_multi_user_storage_conserves_and_tracks_traffic() -> TestResult {
  block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let hour = 100_u64;
    let org = OrgId::new(1);
    let db = DatabaseId::new(2);
    let owner = UserId::new(2);
    let other = UserId::new(3);
    let big = 10_i64 << 20;

    store
      .register_db_owner(
        usage_ctx(target, org, empty_budget(), &abort),
        db,
        owner,
        hour,
      )
      .await?;

    let (sender, receiver) = channel_pair(8);
    let sink = sender.sink();
    let mut collector = receiver.into_collector_with_id(7, 1, EngineId::PG);
    let mut batch = LocalUsageBatch::default();
    batch.insert(
      (org, db, owner, hour),
      RawUsageDelta::new(10, 20, big).with_io_byte(300, 400),
    );
    batch.insert(
      (org, db, other, hour),
      RawUsageDelta::new(30, 40, -big).with_io_byte(500, 600),
    );
    sink.try_send_batch(batch).map_err(|_| "send")?;
    collector.flush(&store, empty_budget(), &abort).await?;

    assert_eq!(
      store
        .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
        .await?,
      3
    );
    let db_summary = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("db summary")?;
    assert_eq!(db_summary.data_byte, 0);
    assert_eq!(db_summary.owner_user_id, owner.get());
    let owner_space = store
      .read_user_space(target, org, owner, empty_budget(), &abort)
      .await?
      .ok_or("owner space")?;
    assert_eq!(owner_space.data_byte, 0);
    let month = month_of_hour(hour);
    let owner_month = store
      .read_user_month(
        usage_ctx(target, org, empty_budget(), &abort),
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
        usage_ctx(target, org, empty_budget(), &abort),
        other,
        month,
        hour + 1,
      )
      .await?
      .ok_or("other month")?;
    assert_eq!(other_month.read_row_cnt, 30);
    assert_eq!(other_month.write_byte, 600);

    // Verify fold emitted usage_pub (table 13) rows.
    let pub_rows = store
      .scan_range(
        target,
        &tenant_table_range(org.get(), &USAGE_PUB_SCHEMA),
        empty_budget(),
        &abort,
      )
      .await?;
    assert!(pub_rows.iter().any(|row| row.key
      == usage_pub_key(
        org.get(),
        u64::from(month),
        EngineId::PG.get(),
        SUBJECT_TENANT,
        org.get()
      )));

    assert!(
      store
        .scan_range(
          target,
          &tenant_table_range(org.get(), &USAGE_DELTA_SCHEMA),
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
  block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let hour = 50_u64;
    let row = meta_row(target, hour, 9, 12, MetaUsageDelta::new(4_096, 0, 0, 3));
    store
      .write_target(target, &[row], empty_budget(), &abort)
      .await?;
    assert!(
      store
        .scan_range(
          target,
          &tenant_table_range(9, &USAGE_DELTA_SCHEMA),
          empty_budget(),
          &abort
        )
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
          &tenant_table_range(9, &USAGE_META_DELTA_SCHEMA),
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
    assert_eq!((db.meta_byte, db.table_cnt, db.obj_cnt), (4_096, 0, 3));
    let org_space = store
      .read_org_space(target, OrgId::new(9), empty_budget(), &abort)
      .await?
      .ok_or("org")?;
    assert_eq!(org_space.meta_byte, 4_096);
    assert_eq!(org_space.db_cnt, 0);
    assert_eq!(org_space.table_cnt, 0);
    assert_eq!(org_space.obj_cnt, 3);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn idle_entities_settle_without_folding_writes() -> TestResult {
  block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let hour = 720_u64;
    let month = month_of_hour(0);
    let total = 3 * 1024 * 1024_i64;
    let org = OrgId::new(5);
    let user = UserId::new(6);
    let eng = EngineId::PG.get();
    let rows = vec![
      UsageRow {
        target,
        key: usage_rollup_key(
          org.get(),
          SUBJECT_USER,
          user.get(),
          eng,
          GRANULARITY_LIFETIME,
          0,
        ),
        value: encode_usage_rollup_row(&UsageRollupRow {
          tenant_id: org.get(),
          subject_kind: SUBJECT_USER,
          subject_id: user.get(),
          engine_id: eng,
          granularity: GRANULARITY_LIFETIME,
          period_ts: 0,
          obj_cnt: 0,
          byte_cnt: total,
          req_cnt: 0,
          in_byte: 0,
          out_byte: 0,
        })?,
      },
      UsageRow {
        target,
        key: usage_rollup_key(
          org.get(),
          SUBJECT_USER,
          user.get(),
          eng,
          GRANULARITY_MONTH,
          u64::from(month),
        ),
        value: encode_usage_rollup_row(&UsageRollupRow {
          tenant_id: org.get(),
          subject_kind: SUBJECT_USER,
          subject_id: user.get(),
          engine_id: eng,
          granularity: GRANULARITY_MONTH,
          period_ts: u64::from(month),
          obj_cnt: 0,
          byte_cnt: 0,
          req_cnt: 0,
          in_byte: 0,
          out_byte: 0,
        })?,
      },
      UsageRow {
        target,
        key: usage_rollup_key(
          org.get(),
          SUBJECT_TENANT,
          org.get(),
          eng,
          GRANULARITY_LIFETIME,
          0,
        ),
        value: encode_usage_rollup_row(&UsageRollupRow {
          tenant_id: org.get(),
          subject_kind: SUBJECT_TENANT,
          subject_id: org.get(),
          engine_id: eng,
          granularity: GRANULARITY_LIFETIME,
          period_ts: 0,
          obj_cnt: 0,
          byte_cnt: total,
          req_cnt: 0,
          in_byte: 0,
          out_byte: 0,
        })?,
      },
      UsageRow {
        target,
        key: usage_rollup_key(
          org.get(),
          SUBJECT_TENANT,
          org.get(),
          eng,
          GRANULARITY_MONTH,
          u64::from(month),
        ),
        value: encode_usage_rollup_row(&UsageRollupRow {
          tenant_id: org.get(),
          subject_kind: SUBJECT_TENANT,
          subject_id: org.get(),
          engine_id: eng,
          granularity: GRANULARITY_MONTH,
          period_ts: u64::from(month),
          obj_cnt: 0,
          byte_cnt: 0,
          req_cnt: 0,
          in_byte: 0,
          out_byte: 0,
        })?,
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
      u128::try_from(total)? * u128::from(hour)
    );
    let org_month = store
      .read_org_month(usage_ctx(target, org, empty_budget(), &abort), month, hour)
      .await?
      .ok_or("org month")?;
    assert_eq!(
      org_month.settled_byte_hour,
      u128::try_from(total)? * u128::from(hour)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn transfer_and_retire_conserve_org_user_and_metadata_totals() -> TestResult {
  block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let org = OrgId::new(10);
    let db = DatabaseId::new(20);
    let from = UserId::new(1);
    let to = UserId::new(2);
    let eng = EngineId::PG.get();
    let rows = vec![
      UsageRow {
        target,
        key: usage_rollup_key(
          org.get(),
          SUBJECT_DB,
          db.get(),
          eng,
          GRANULARITY_LIFETIME,
          0,
        ),
        value: encode_usage_rollup_row(&UsageRollupRow {
          tenant_id: org.get(),
          subject_kind: SUBJECT_DB,
          subject_id: db.get(),
          engine_id: eng,
          granularity: GRANULARITY_LIFETIME,
          period_ts: 0,
          obj_cnt: 3,
          byte_cnt: 1_000,
          req_cnt: 1,
          in_byte: from.get(),
          out_byte: u64::MAX,
        })?,
      },
      UsageRow {
        target,
        key: usage_rollup_key(
          org.get(),
          SUBJECT_DB,
          db.get(),
          eng,
          GRANULARITY_META_EXTRA,
          0,
        ),
        value: encode_usage_rollup_row(&UsageRollupRow {
          tenant_id: org.get(),
          subject_kind: SUBJECT_DB,
          subject_id: db.get(),
          engine_id: eng,
          granularity: GRANULARITY_META_EXTRA,
          period_ts: 0,
          obj_cnt: 2,
          byte_cnt: 500,
          req_cnt: 0,
          in_byte: 0,
          out_byte: 0,
        })?,
      },
      UsageRow {
        target,
        key: usage_rollup_key(
          org.get(),
          SUBJECT_USER,
          from.get(),
          eng,
          GRANULARITY_LIFETIME,
          0,
        ),
        value: encode_usage_rollup_row(&UsageRollupRow {
          tenant_id: org.get(),
          subject_kind: SUBJECT_USER,
          subject_id: from.get(),
          engine_id: eng,
          granularity: GRANULARITY_LIFETIME,
          period_ts: 0,
          obj_cnt: 3,
          byte_cnt: 1_000,
          req_cnt: 1,
          in_byte: 1,
          out_byte: 0,
        })?,
      },
      UsageRow {
        target,
        key: usage_rollup_key(
          org.get(),
          SUBJECT_USER,
          from.get(),
          eng,
          GRANULARITY_META_EXTRA,
          0,
        ),
        value: encode_usage_rollup_row(&UsageRollupRow {
          tenant_id: org.get(),
          subject_kind: SUBJECT_USER,
          subject_id: from.get(),
          engine_id: eng,
          granularity: GRANULARITY_META_EXTRA,
          period_ts: 0,
          obj_cnt: 2,
          byte_cnt: 500,
          req_cnt: 0,
          in_byte: 0,
          out_byte: 0,
        })?,
      },
      UsageRow {
        target,
        key: usage_rollup_key(
          org.get(),
          SUBJECT_TENANT,
          org.get(),
          eng,
          GRANULARITY_LIFETIME,
          0,
        ),
        value: encode_usage_rollup_row(&UsageRollupRow {
          tenant_id: org.get(),
          subject_kind: SUBJECT_TENANT,
          subject_id: org.get(),
          engine_id: eng,
          granularity: GRANULARITY_LIFETIME,
          period_ts: 0,
          obj_cnt: 3,
          byte_cnt: 1_000,
          req_cnt: 1,
          in_byte: 1,
          out_byte: 0,
        })?,
      },
      UsageRow {
        target,
        key: usage_rollup_key(
          org.get(),
          SUBJECT_TENANT,
          org.get(),
          eng,
          GRANULARITY_META_EXTRA,
          0,
        ),
        value: encode_usage_rollup_row(&UsageRollupRow {
          tenant_id: org.get(),
          subject_kind: SUBJECT_TENANT,
          subject_id: org.get(),
          engine_id: eng,
          granularity: GRANULARITY_META_EXTRA,
          period_ts: 0,
          obj_cnt: 2,
          byte_cnt: 500,
          req_cnt: 0,
          in_byte: 77,
          out_byte: 0,
        })?,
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

    store
      .retire_db_summary(usage_ctx(target, org, empty_budget(), &abort), db, 60)
      .await?;
    assert!(
      store
        .read_db_summary(target, org, db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    let (owner_id, retired_at, has_usage) =
      read_db_summary_raw(&store, target, org, db, empty_budget(), &abort)
        .await?
        .ok_or("tombstone")?;
    assert_eq!(owner_id, to.get());
    assert_eq!(retired_at, Some(60));
    assert!(!has_usage);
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
  block_on(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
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
