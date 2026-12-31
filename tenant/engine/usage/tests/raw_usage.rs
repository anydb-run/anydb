//! Integration tests for raw R03 usage accounting, folding, lifecycle and cross-month rollover.

use core::{
  cell::{Cell, RefCell},
  slice::from_ref,
  time::Duration,
};
use std::{error, result::Result as StdResult};

use anydb_base::{
  DatabaseId, KeyRange, MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget, UserId,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_rel_sys::{
  USAGE_DELTA_SCHEMA, USAGE_META_DELTA_SCHEMA, USAGE_PUB_SCHEMA, USAGE_ROLLUP_SCHEMA,
  UsageDeltaRow, UsageDeltaRowKey, UsageMetaDeltaRow, UsageMetaDeltaRowKey, UsageRollupRow,
};
use anydb_spi_rel::{RelKey, RelRow};
use anydb_spi_type::EngineId;
use anydb_usage::{
  Error as UsageError, FlushAt, GRANULARITY_LIFETIME, GRANULARITY_MONTH, KvUsageStore,
  LocalMetaUsageBatch, LocalUsageBatch, Result, SUBJECT_DB, SUBJECT_TENANT, SUBJECT_USER, UsageCtx,
  UsageRow, UsageStore, UsageTarget, all_colocated_range, channel_pair, current_hour_ms,
  decode_usage_delta_row, decode_usage_meta_delta_row, decode_usage_rollup_row,
  encode_usage_rollup_row, meta_delta_from_row, month_end_hour, month_of_hour, month_start_hour,
  parse_colocated_usage_key, raw_delta_from_row, tenant_table_range, usage_pub_key,
  usage_rollup_key,
};
use hio_sync::AbortToken;

#[path = "raw_usage/cancel.rs"]
mod cancel;
#[path = "raw_usage/lifecycle.rs"]
mod lifecycle;
#[path = "raw_usage/rollover.rs"]
mod rollover;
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
  let decoded = decode_usage_rollup_row(found.key.as_slice(), found.value.as_slice())?;
  let retired = (decoded.out_byte != u64::MAX).then_some(decoded.out_byte);
  let has_usage = decoded.byte_cnt > 0 || decoded.obj_cnt > 0;
  Ok(Some((decoded.in_byte, retired, has_usage)))
}

#[test]
fn collector_flushes_raw_and_meta_ledgers_independently() -> TestResult {
  block_on(Box::pin(async {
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
        parse_colocated_usage_key(rows[0].key.as_slice()).ok_or("colocated key")?;
      assert_eq!(table_id, UsageMetaDeltaRow::TABLE);
      assert_eq!(tag, b'r');
      let pk = UsageMetaDeltaRowKey::decode(&rows[0].key.as_slice()[19..])?;
      assert_eq!(pk.resource_id, 2);
      assert_eq!(pk.boot_epoch, 42);
      let row = decode_usage_meta_delta_row(rows[0].key.as_slice(), rows[0].value.as_slice())?;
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
        .ok_or("user usage_delta row")?;
      let decoded = decode_usage_delta_row(user_row.key.as_slice(), user_row.value.as_slice())?;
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
  }))?;
  Ok(())
}

#[test]
fn sink_timeout_send_preserves_rejected_raw_batch_on_closed_channel() -> TestResult {
  let (sender, receiver) = channel_pair(1);
  let sink = sender.sink();
  let hour = current_hour_ms() / anydb_usage::HOUR_MS;
  let mut batch = LocalUsageBatch::default();
  batch.insert(
    (OrgId::new(1), DatabaseId::new(2), UserId::new(4), hour),
    RawUsageDelta::new(7, 0, 0),
  );
  drop(receiver);
  let Err(rejected) = block_on(Box::pin(
    sink.send_batch_timeout(batch, Duration::from_millis(1)),
  )) else {
    return Err("closed sink must return the unsent batch".into());
  };
  assert_eq!(rejected.len(), 1);
  assert!(rejected.values().any(|delta| delta.read_row_cnt == 7));
  Ok(())
}

#[test]
fn fold_multi_user_storage_conserves_and_tracks_traffic() -> TestResult {
  block_on(Box::pin(async {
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
      RawUsageDelta {
        lua_cpu_ns: 125_000,
        ..RawUsageDelta::new(10, 20, big).with_io_byte(300, 400)
      },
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
    assert_eq!(owner_month.lua_cpu_ns, 125_000);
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
  }))?;
  Ok(())
}

#[test]
fn fold_meta_only_updates_database_user_and_org_without_raw_rows() -> TestResult {
  block_on(Box::pin(async {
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
  }))?;
  Ok(())
}

#[test]
fn idle_entities_settle_without_folding_writes() -> TestResult {
  block_on(Box::pin(async {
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
          lua_cpu_ns: 0,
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
          lua_cpu_ns: 0,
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
          lua_cpu_ns: 0,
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
          lua_cpu_ns: 0,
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
  }))?;
  Ok(())
}

#[test]
fn valkey_independent_collectors_retry_and_fold_without_pg_traffic() -> TestResult {
  block_on(Box::pin(async {
    let (_, store) = open_store().await?;
    let store = store.with_shared_engine(EngineId::VALKEY, EngineId::PG);
    let target = UsageTarget::Engine(EngineId::VALKEY);
    let (_source, abort) = test_abort();
    let org = OrgId::new(7);
    let db = DatabaseId::new(16);
    let user = UserId::new(11);
    let hour = 100;
    let key = (org, db, user, hour);
    for epoch in [1, 2, 1] {
      let (sender, receiver) = channel_pair(2);
      let mut collector = receiver.into_collector_with_id(3, epoch, EngineId::VALKEY);
      let mut batch = LocalUsageBatch::default();
      batch.insert(
        key,
        RawUsageDelta {
          lua_cpu_ns: epoch * 100,
          ..RawUsageDelta::default().with_io_byte(12, 20)
        },
      );
      sender.sink().try_send_batch(batch).map_err(|_| "send")?;
      collector.flush(&store, empty_budget(), &abort).await?;
    }
    assert_eq!(
      store
        .fold_sealed_hours(
          [UsageTarget::Engine(EngineId::PG)],
          hour + 1,
          empty_budget(),
          &abort
        )
        .await?,
      0
    );
    assert_eq!(
      store
        .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
        .await?,
      4
    );
    let summary = store
      .read_user_month(
        usage_ctx(target, org, empty_budget(), &abort),
        user,
        month_of_hour(hour),
        hour + 1,
      )
      .await?
      .ok_or("month")?;
    assert_eq!(
      (summary.read_byte, summary.write_byte, summary.lua_cpu_ns),
      (24, 40, 300)
    );
    assert_eq!((summary.read_row_cnt, summary.write_row_cnt), (0, 0));
    Ok(())
  }))
}

#[test]
fn partial_flush_preserves_clean_contributions_to_shared_subjects() -> TestResult {
  block_on(Box::pin(async {
    let store = MemoryStore::new();
    let (sender, receiver) = channel_pair(2);
    let mut collector = receiver.into_collector_with_id(1, 9, EngineId::VALKEY);
    let (_source, abort) = test_abort();
    let hour = current_hour_ms() / anydb_usage::HOUR_MS;
    let key = |db, user| (OrgId::new(1), DatabaseId::new(db), UserId::new(user), hour);
    let delta = |n| RawUsageDelta::default().with_io_byte(n, 0);
    let mut initial = LocalUsageBatch::default();
    initial.insert(key(1, 1), delta(10));
    initial.insert(key(1, 2), delta(20));
    initial.insert(key(2, 1), delta(30));
    sender.sink().try_send_batch(initial).map_err(|_| "send")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 4);
    store.rows.borrow_mut().clear();
    let mut update = LocalUsageBatch::default();
    update.insert(key(1, 1), delta(1));
    sender.sink().try_send_batch(update).map_err(|_| "send")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 2);
    for r in store.rows.borrow().iter() {
      let row = decode_usage_delta_row(&r.key, &r.value)?;
      assert_eq!(row.subject_id, 1);
      assert_eq!(
        row.in_byte,
        if row.subject_kind == SUBJECT_DB {
          31
        } else {
          41
        }
      );
    }
    Ok(())
  }))
}

#[test]
fn colocated_engines_share_one_scan_and_only_pg_folds_metadata() -> TestResult {
  block_on(Box::pin(async {
    let (cluster, store) = open_store().await?;
    let store = store.with_shared_engine(EngineId::VALKEY, EngineId::PG);
    let pg = UsageTarget::Engine(EngineId::PG);
    let vk = UsageTarget::Engine(EngineId::VALKEY);
    let (_source, abort) = test_abort();
    let before = cluster.scan_call_cnt();
    assert_eq!(
      store
        .fold_sealed_hours([pg, vk], 1, empty_budget(), &abort)
        .await?,
      0
    );
    assert_eq!(cluster.scan_call_cnt() - before, 1);
    let org = OrgId::new(1);
    let db = DatabaseId::new(2);
    let user = UserId::new(4);
    for engine in [EngineId::VALKEY, EngineId::PG] {
      let (sender, receiver) = channel_pair(2);
      let mut collector = receiver.into_collector_with_id(1, 2, engine);
      let mut batch = LocalUsageBatch::default();
      batch.insert(
        (org, db, user, if engine == EngineId::PG { 99 } else { 100 }),
        RawUsageDelta::default().with_io_byte(u64::from(engine.get()), 4),
      );
      sender.sink().try_send_batch(batch).map_err(|_| "send")?;
      if engine == EngineId::PG {
        let mut meta = LocalMetaUsageBatch::default();
        meta.insert((org, db, 99), MetaUsageDelta::new(256, 0, 0, 3));
        sender
          .sink()
          .try_send_meta_batch(meta)
          .map_err(|_| "send")?;
      }
      collector.flush(&store, empty_budget(), &abort).await?;
    }
    assert_eq!(
      store
        .fold_sealed_hours([vk], 100, empty_budget(), &abort)
        .await?,
      0
    );
    let range = all_colocated_range();
    store
      .delete_range(vk, &range, empty_budget(), &abort)
      .await?;
    let mut own = store.scan_range(pg, &range, empty_budget(), &abort).await?;
    assert_eq!(own.len(), 3);
    assert_eq!(
      store
        .scan_range(vk, &range, empty_budget(), &abort)
        .await?
        .len(),
      2
    );
    for row in &mut own {
      row.target = vk;
    }
    assert!(matches!(
      store.write_target(vk, &own, empty_budget(), &abort).await,
      Err(UsageError::InvalidUsage)
    ));
    assert_eq!(
      store
        .fold_sealed_hours([vk, pg], 101, empty_budget(), &abort)
        .await?,
      5
    );
    for engine in [EngineId::VALKEY, EngineId::PG] {
      let target = UsageTarget::Engine(engine);
      let month = store
        .read_user_month(
          usage_ctx(target, org, empty_budget(), &abort),
          user,
          month_of_hour(100),
          101,
        )
        .await?
        .ok_or("month")?;
      assert_eq!(month.read_byte, u64::from(engine.get()));
    }
    Ok(())
  }))
}

#[test]
fn cancelling_signed_delta_keeps_other_users_in_resource_total() -> TestResult {
  block_on(Box::pin(async {
    let store = MemoryStore::new();
    let (sender, receiver) = channel_pair(2);
    let mut collector = receiver.into_collector_with_id(1, 9, EngineId::PG);
    let (_source, abort) = test_abort();
    let hour = current_hour_ms() / anydb_usage::HOUR_MS;
    let key = |user| (OrgId::new(1), DatabaseId::new(1), UserId::new(user), hour);
    for changes in [&[(1, 10), (2, 20)][..], &[(1, -10)][..]] {
      let mut batch = LocalUsageBatch::default();
      for &(user, n) in changes {
        batch.insert(key(user), RawUsageDelta::new(0, 0, n));
      }
      sender.sink().try_send_batch(batch).map_err(|_| "send")?;
      store.rows.borrow_mut().clear();
      collector.flush(&store, empty_budget(), &abort).await?;
    }
    let rows = store.rows.borrow();
    assert_eq!(rows.len(), 2);
    for r in rows.iter() {
      let row = decode_usage_delta_row(&r.key, &r.value)?;
      assert_eq!(
        row.byte_cnt,
        if row.subject_kind == SUBJECT_DB {
          20
        } else {
          0
        }
      );
    }
    Ok(())
  }))
}

#[test]
fn shutdown_makes_room_for_final_batch_after_backpressure() -> TestResult {
  block_on(Box::pin(async {
    let store = MemoryStore::new();
    let (sender, receiver) = channel_pair(2);
    let sink = sender.sink();
    let mut collector = receiver
      .into_collector_with_id(1, 9, EngineId::VALKEY)
      .with_batch_limits(1, 8);
    let (_source, abort) = test_abort();
    let key = (
      OrgId::new(1),
      DatabaseId::new(1),
      UserId::new(1),
      current_hour_ms() / anydb_usage::HOUR_MS,
    );
    let send = || {
      let mut batch = LocalUsageBatch::default();
      batch.insert(key, RawUsageDelta::default().with_io_byte(1, 0));
      sink.try_send_batch(batch).map_err(|_| "full")
    };
    send()?;
    store.fail_next.set(true);
    assert!(
      collector
        .flush(&store, empty_budget(), &abort)
        .await
        .is_err()
    );
    assert!(collector.backpressured());
    send()?;
    send()?;
    assert!(send().is_err());
    assert_eq!(collector.drain(), 0);
    assert_eq!(collector.finish_input(), 2);
    send()?;
    collector
      .flush_ready(
        &store,
        Duration::from_secs(120),
        true,
        empty_budget(),
        &abort,
      )
      .await?;
    let rows = store.rows.borrow();
    assert_eq!(rows.len(), 2);
    for r in rows.iter() {
      assert_eq!(decode_usage_delta_row(&r.key, &r.value)?.in_byte, 4);
    }
    Ok(())
  }))
}
