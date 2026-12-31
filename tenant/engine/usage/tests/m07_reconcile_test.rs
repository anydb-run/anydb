//! M07 integration tests for bottommost stock reconciliation and targeted prefix
//! stock recalculation over the R03 `usage_rollup` summaries.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{error, result::Result as StdResult};

use anydb_base::{
  DatabaseId, KeyRange, MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget, UserId,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_rel_sys::{USAGE_DELTA_SCHEMA, USAGE_ROLLUP_SCHEMA, UsageRollupRow};
use anydb_spi_type::EngineId;
use anydb_usage::{
  BottommostStockEntry, BottommostStockReport, Error as UsageError, GRANULARITY_LIFETIME,
  KvUsageStore, PrefixStockKind, ReconcileOutcome, Result, SUBJECT_DB, SUBJECT_USER, UsageCtx,
  UsageRow, UsageStore, UsageTarget, decode_usage_rollup_row, delta_to_usage_row,
  encode_usage_delta_row, encode_usage_meta_delta_row, meta_delta_to_row, month_of_hour,
  namespace_bytes_to_usage_deltas, tenant_table_range, usage_delta_key, usage_meta_delta_key,
  usage_rollup_key,
};
use hio_sync::{AbortSource, AbortToken};

type TestResult = StdResult<(), Box<dyn error::Error>>;

/// Hour at which every seeded fixture folds its delta rows.
const SEED_HOUR: u64 = 30;
/// Synthetic node identifier of seeded metadata rows.
const NODE_ID: u64 = 1;
/// Synthetic boot epoch of seeded metadata rows.
const BOOT_EPOCH: u64 = 2;

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
  }
}

fn empty_budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn test_abort() -> (AbortSource, AbortToken) {
  let src = AbortSource::new();
  let token = src.token();
  (src, token)
}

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

async fn open_store() -> Result<(MockKvCluster, KvUsageStore<ScopedMemKvStore>)> {
  let cluster = MockKvCluster::new();
  let sys = cluster.scoped_by_name("anydb")?;
  let engine = cluster.scoped_by_name("anydb_pg")?;
  Ok((
    cluster,
    KvUsageStore::new(sys).with_engine(EngineId::PG, engine),
  ))
}

fn engine_of(target: UsageTarget) -> EngineId {
  match target {
    UsageTarget::Sys => EngineId::SYS,
    UsageTarget::Engine(id) => id,
  }
}

fn delta_row(
  target: UsageTarget,
  hour: u64,
  org: u64,
  subject: (u8, u64),
  delta: RawUsageDelta,
) -> UsageRow {
  let (subject_kind, subject_id) = subject;
  let engine = engine_of(target);
  let row = delta_to_usage_row(org, subject_kind, subject_id, engine, hour, delta);
  UsageRow {
    target,
    key: usage_delta_key(org, subject_kind, subject_id, engine.get(), hour),
    value: encode_usage_delta_row(&row).expect("encode delta row"),
  }
}

fn meta_row(target: UsageTarget, hour: u64, org: u64, db: u64, delta: MetaUsageDelta) -> UsageRow {
  let row = meta_delta_to_row(org, db, NODE_ID, BOOT_EPOCH, hour, delta);
  UsageRow {
    target,
    key: usage_meta_delta_key(org, db, NODE_ID, BOOT_EPOCH, hour),
    value: encode_usage_meta_delta_row(&row).expect("encode meta row"),
  }
}

/// Delta rows of one owned fixture database holding 4,000 data bytes, 2,048 metadata
/// bytes and 5 objects (`usage_meta_delta` does not carry `table_cnt`).
fn owned_rows(target: UsageTarget, org: u64, db: u64, owner: u64) -> Vec<UsageRow> {
  vec![
    delta_row(
      target,
      SEED_HOUR,
      org,
      (SUBJECT_DB, db),
      RawUsageDelta::new(0, 0, 4_000),
    ),
    delta_row(
      target,
      SEED_HOUR,
      org,
      (SUBJECT_USER, owner),
      RawUsageDelta::new(0, 0, 4_000),
    ),
    meta_row(
      target,
      SEED_HOUR,
      org,
      db,
      MetaUsageDelta::new(2_048, 0, 3, 5),
    ),
  ]
}

/// Writes `rows` and folds them up to `SEED_HOUR + 1`.
async fn seed_fold(
  store: &KvUsageStore<ScopedMemKvStore>,
  target: UsageTarget,
  rows: &[UsageRow],
  abort: &AbortToken,
) -> Result<()> {
  store
    .write_target(target, rows, empty_budget(), abort)
    .await?;
  store
    .fold_sealed_hours([target], SEED_HOUR + 1, empty_budget(), abort)
    .await?;
  Ok(())
}

/// Reads one raw lifetime database rollup row straight from the store.
async fn raw_db_summary(
  store: &KvUsageStore<ScopedMemKvStore>,
  target: UsageTarget,
  org: OrgId,
  db: DatabaseId,
  abort: &AbortToken,
) -> Result<Option<UsageRollupRow>> {
  let key = usage_rollup_key(
    org.get(),
    SUBJECT_DB,
    db.get(),
    engine_of(target).get(),
    GRANULARITY_LIFETIME,
    0,
  );
  let rows = store
    .scan_range(
      target,
      &tenant_table_range(org.get(), &USAGE_ROLLUP_SCHEMA),
      empty_budget(),
      abort,
    )
    .await?;
  match rows.into_iter().find(|row| row.key == key) {
    Some(row) => Ok(Some(decode_usage_rollup_row(
      row.key.as_slice(),
      row.value.as_slice(),
    )?)),
    None => Ok(None),
  }
}

#[test]
fn bottommost_reconcile_converges_drift_and_settles_idle_months() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let org = OrgId::new(40);
    let owner = UserId::new(11);
    let owned_db = DatabaseId::new(50);
    let orphan_db = DatabaseId::new(51);
    let as_of = 40_u64;
    store
      .register_db_owner(
        usage_ctx(target, org, empty_budget(), &abort),
        owned_db,
        owner,
        SEED_HOUR,
      )
      .await?;

    let mut rows = owned_rows(target, org.get(), owned_db.get(), owner.get());
    rows.extend([
      delta_row(
        target,
        SEED_HOUR,
        org.get(),
        (SUBJECT_DB, orphan_db.get()),
        RawUsageDelta::new(0, 0, 500),
      ),
      meta_row(
        target,
        SEED_HOUR,
        org.get(),
        orphan_db.get(),
        MetaUsageDelta::new(700, 0, 2, 3),
      ),
      meta_row(
        target,
        SEED_HOUR,
        org.get(),
        0,
        MetaUsageDelta::new(900, 0, 0, 0),
      ),
    ]);
    seed_fold(&store, target, &rows, &abort).await?;

    let entries = [
      BottommostStockEntry {
        db_id: owned_db.get(),
        data_byte: 5_000,
        meta_byte: 3_000,
        obj_cnt: 7,
      },
      BottommostStockEntry {
        db_id: orphan_db.get(),
        data_byte: 300,
        meta_byte: 900,
        obj_cnt: 1,
      },
    ];
    let report = BottommostStockReport {
      job_id: 100,
      full_bottommost_coverage: true,
      as_of_hour: as_of,
      entries: &entries,
      org_meta_byte: Some(1_200),
    };
    let ctx = usage_ctx(target, org, empty_budget(), &abort);
    let outcome = store.reconcile_bottommost_stock(ctx, report).await?;
    assert!(outcome.applied);
    assert_eq!(outcome.adjusted_db_cnt, 2);
    assert_eq!(outcome.data_byte_delta, 800);
    assert_eq!(outcome.meta_byte_delta, 1_452);
    assert_eq!(outcome.obj_cnt_delta, 0);

    let owned = store
      .read_db_summary(target, org, owned_db, empty_budget(), &abort)
      .await?
      .ok_or("owned db summary")?;
    assert_eq!(
      (
        owned.data_byte,
        owned.meta_byte,
        owned.table_cnt,
        owned.obj_cnt,
        owned.as_of_hour
      ),
      (5_000, 3_000, 0, 7, as_of)
    );
    let orphan = store
      .read_db_summary(target, org, orphan_db, empty_budget(), &abort)
      .await?
      .ok_or("orphan db summary")?;
    assert_eq!(
      (orphan.data_byte, orphan.meta_byte, orphan.obj_cnt),
      (300, 900, 1)
    );
    let space = store
      .read_user_space(target, org, owner, empty_budget(), &abort)
      .await?
      .ok_or("owner space")?;
    assert_eq!(
      (
        space.data_byte,
        space.meta_byte,
        space.obj_cnt,
        space.db_cnt,
        space.as_of_hour
      ),
      (5_000, 3_000, 7, 1, as_of)
    );
    let org_after = store
      .read_org_space(target, org, empty_budget(), &abort)
      .await?
      .ok_or("org space")?;
    assert_eq!(
      (
        org_after.data_byte,
        org_after.meta_byte,
        org_after.org_meta_byte,
        org_after.obj_cnt,
        org_after.table_cnt,
        org_after.db_cnt,
      ),
      (5_300, 3_900, 1_200, 8, 0, 1)
    );

    // Idle hours settle at the stock recorded before reconciliation.
    let month = month_of_hour(as_of);
    let settled_hours = u128::from(as_of - SEED_HOUR);
    let user_month = store
      .read_user_month(ctx, owner, month, as_of)
      .await?
      .ok_or("user month")?;
    assert_eq!(
      user_month.settled_byte_hour,
      u128::from(4_000_u32 + 2_048) * settled_hours
    );
    let org_month = store
      .read_org_month(ctx, month, as_of)
      .await?
      .ok_or("org month")?;
    assert_eq!(
      org_month.settled_byte_hour,
      u128::from(4_500_u32 + 2_748 + 900) * settled_hours
    );
    Ok(())
  }))
}

#[test]
fn bottommost_reconcile_skips_partial_coverage_reports() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let org = OrgId::new(41);
    let db = DatabaseId::new(60);

    let rows = vec![
      delta_row(
        target,
        SEED_HOUR,
        org.get(),
        (SUBJECT_DB, db.get()),
        RawUsageDelta::new(0, 0, 1_000),
      ),
      meta_row(
        target,
        SEED_HOUR,
        org.get(),
        db.get(),
        MetaUsageDelta::new(500, 0, 2, 4),
      ),
    ];
    seed_fold(&store, target, &rows, &abort).await?;

    let entries = [BottommostStockEntry {
      db_id: db.get(),
      data_byte: 9_999,
      meta_byte: 9_999,
      obj_cnt: 99,
    }];
    let partial = BottommostStockReport {
      job_id: 200,
      full_bottommost_coverage: false,
      as_of_hour: 55,
      entries: &entries,
      org_meta_byte: Some(4_242),
    };
    let ctx = usage_ctx(target, org, empty_budget(), &abort);
    let skipped = store.reconcile_bottommost_stock(ctx, partial).await?;
    assert_eq!(skipped, ReconcileOutcome::default());
    assert!(!skipped.applied);

    let unchanged = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("db summary")?;
    assert_eq!(
      (
        unchanged.data_byte,
        unchanged.meta_byte,
        unchanged.obj_cnt,
        unchanged.as_of_hour
      ),
      (1_000, 500, 4, SEED_HOUR + 1)
    );

    // The skipped report must not consume the job id: a full report with the same
    // job id still applies.
    let full = BottommostStockReport {
      full_bottommost_coverage: true,
      ..partial
    };
    let applied = store.reconcile_bottommost_stock(ctx, full).await?;
    assert!(applied.applied);
    assert_eq!(applied.adjusted_db_cnt, 1);
    let converged = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("db summary")?;
    assert_eq!((converged.data_byte, converged.meta_byte), (9_999, 9_999));
    assert_eq!(converged.obj_cnt, 99);
    Ok(())
  }))
}

#[test]
fn bottommost_reconcile_replays_are_idempotent_and_preserve_later_writes() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let org = OrgId::new(42);
    let owner = UserId::new(21);
    let db = DatabaseId::new(70);
    store
      .register_db_owner(
        usage_ctx(target, org, empty_budget(), &abort),
        db,
        owner,
        SEED_HOUR,
      )
      .await?;
    let rows = owned_rows(target, org.get(), db.get(), owner.get());
    seed_fold(&store, target, &rows, &abort).await?;
    let ctx = usage_ctx(target, org, empty_budget(), &abort);

    let entries = [BottommostStockEntry {
      db_id: db.get(),
      data_byte: 5_000,
      meta_byte: 3_000,
      obj_cnt: 7,
    }];
    let first = BottommostStockReport {
      job_id: 100,
      full_bottommost_coverage: true,
      as_of_hour: 40,
      entries: &entries,
      org_meta_byte: None,
    };
    let applied = store.reconcile_bottommost_stock(ctx, first).await?;
    assert!(applied.applied);
    assert_eq!(applied.data_byte_delta, 1_000);
    assert_eq!(applied.meta_byte_delta, 952);
    assert_eq!(applied.obj_cnt_delta, 2);

    let replay = store.reconcile_bottommost_stock(ctx, first).await?;
    assert_eq!(replay, ReconcileOutcome::default());

    let entries_new = [BottommostStockEntry {
      db_id: db.get(),
      data_byte: 6_000,
      meta_byte: 3_000,
      obj_cnt: 8,
    }];
    let second = BottommostStockReport {
      job_id: 101,
      full_bottommost_coverage: true,
      as_of_hour: 42,
      entries: &entries_new,
      org_meta_byte: None,
    };
    let applied_second = store.reconcile_bottommost_stock(ctx, second).await?;
    assert!(applied_second.applied);
    assert_eq!(applied_second.data_byte_delta, 1_000);
    assert_eq!(applied_second.obj_cnt_delta, 1);

    // A fold after the reconciliation still lands because its hour is not stale.
    let rows = vec![
      delta_row(
        target,
        50,
        org.get(),
        (SUBJECT_DB, db.get()),
        RawUsageDelta::new(0, 0, 256),
      ),
      delta_row(
        target,
        50,
        org.get(),
        (SUBJECT_USER, owner.get()),
        RawUsageDelta::new(0, 0, 256),
      ),
      meta_row(
        target,
        50,
        org.get(),
        db.get(),
        MetaUsageDelta::new(64, 0, 0, 1),
      ),
    ];
    store
      .write_target(target, &rows, empty_budget(), &abort)
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], 51, empty_budget(), &abort)
        .await?,
      3
    );
    let after_fold = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("db summary")?;
    assert_eq!(
      (
        after_fold.data_byte,
        after_fold.meta_byte,
        after_fold.obj_cnt
      ),
      (6_256, 3_064, 9)
    );

    // Replaying the older job id must not roll back the later fold.
    let stale = store.reconcile_bottommost_stock(ctx, first).await?;
    assert_eq!(stale, ReconcileOutcome::default());
    let preserved = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("db summary")?;
    assert_eq!(
      (preserved.data_byte, preserved.meta_byte, preserved.obj_cnt),
      (6_256, 3_064, 9)
    );
    Ok(())
  }))
}

#[test]
fn bottommost_reconcile_leaves_retired_tombstones_untouched() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let org = OrgId::new(43);
    let owner = UserId::new(31);
    let db = DatabaseId::new(80);
    let retired_at = 60_u64;
    let ctx = usage_ctx(target, org, empty_budget(), &abort);

    store.register_db_owner(ctx, db, owner, SEED_HOUR).await?;
    store.retire_db_summary(ctx, db, retired_at).await?;

    let entries = [BottommostStockEntry {
      db_id: db.get(),
      data_byte: 9_999,
      meta_byte: 9_999,
      obj_cnt: 99,
    }];
    let report = BottommostStockReport {
      job_id: 300,
      full_bottommost_coverage: true,
      as_of_hour: 70,
      entries: &entries,
      org_meta_byte: None,
    };
    let outcome = store.reconcile_bottommost_stock(ctx, report).await?;
    assert!(outcome.applied);
    assert_eq!(outcome.adjusted_db_cnt, 0);
    assert_eq!(outcome.data_byte_delta, 0);
    assert_eq!(outcome.meta_byte_delta, 0);
    assert_eq!(outcome.obj_cnt_delta, 0);

    assert!(
      store
        .read_db_summary(target, org, db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    let tombstone = raw_db_summary(&store, target, org, db, &abort)
      .await?
      .ok_or("retired tombstone")?;
    assert_eq!(tombstone.in_byte, owner.get());
    assert_eq!(tombstone.out_byte, retired_at);
    assert_eq!((tombstone.byte_cnt, tombstone.obj_cnt), (0, 0));
    assert_eq!(tombstone.req_cnt, retired_at);

    let owner_space = store
      .read_user_space(target, org, owner, empty_budget(), &abort)
      .await?
      .ok_or("owner space")?;
    assert_eq!(owner_space.total_byte(), 0);
    assert_eq!(
      (owner_space.db_cnt, owner_space.as_of_hour),
      (0, retired_at)
    );
    let org_after = store
      .read_org_space(target, org, empty_budget(), &abort)
      .await?
      .ok_or("org space")?;
    assert_eq!(org_after.total_byte(), 0);
    assert_eq!(org_after.as_of_hour, retired_at);

    // Even the retired-only report advanced the watermark, so it cannot replay.
    let replay = store.reconcile_bottommost_stock(ctx, report).await?;
    assert_eq!(replay, ReconcileOutcome::default());
    Ok(())
  }))
}

#[test]
fn prefix_recalculation_reports_dry_run_applies_and_rejects_bad_requests() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let org = OrgId::new(44);
    let owner = UserId::new(41);
    let db = DatabaseId::new(90);
    let as_of = 50_u64;
    let ctx = usage_ctx(target, org, empty_budget(), &abort);

    store.register_db_owner(ctx, db, owner, SEED_HOUR).await?;
    let rows = owned_rows(target, org.get(), db.get(), owner.get());
    seed_fold(&store, target, &rows, &abort).await?;

    // Prefix rows scanned by the recalculation, written outside the fold window.
    let prefix_rows = vec![
      delta_row(
        target,
        20,
        org.get(),
        (SUBJECT_DB, 900),
        RawUsageDelta::new(0, 1, 8),
      ),
      delta_row(
        target,
        21,
        org.get(),
        (SUBJECT_DB, 901),
        RawUsageDelta::new(0, 1, 8),
      ),
    ];
    store
      .write_target(target, &prefix_rows, empty_budget(), &abort)
      .await?;

    // Even trailing key bytes model business payloads, odd ones model catalog metadata.
    let classify = |key: &[u8], _val: &[u8]| -> Option<PrefixStockKind> {
      key.last().map(|last| match last % 2 {
        0 => PrefixStockKind::Data,
        _ => PrefixStockKind::Meta,
      })
    };
    let mut expected_data = 0_u64;
    let mut expected_meta = 0_u64;
    let mut expected_obj = 0_u64;
    for row in &prefix_rows {
      let bytes = (row.key.len() + row.value.len()) as u64;
      if row.key.as_slice().last().is_some_and(|last| last % 2 == 0) {
        expected_data += bytes;
        expected_obj += 1;
      } else {
        expected_meta += bytes;
      }
    }
    assert_eq!(expected_obj, 1);
    assert!(expected_data > 0 && expected_meta > 0);

    let range = tenant_table_range(org.get(), &USAGE_DELTA_SCHEMA);

    // Dry run reports the recalculated stock without touching the summaries.
    let dry = store
      .recalculate_prefix_stock(ctx, db, &range, as_of, false, classify)
      .await?;
    assert!(!dry.applied);
    assert_eq!(dry.db_id, db);
    assert_eq!(dry.scanned_key_cnt, 2);
    assert_eq!(
      (dry.data_byte, dry.meta_byte, dry.obj_cnt),
      (expected_data, expected_meta, expected_obj)
    );
    assert_eq!(
      (dry.prev_data_byte, dry.prev_meta_byte, dry.prev_obj_cnt),
      (4_000, 2_048, 5)
    );
    let unchanged = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("db summary")?;
    assert_eq!(
      (unchanged.data_byte, unchanged.as_of_hour),
      (4_000, SEED_HOUR + 1)
    );

    // Applying commits the recalculated stock into db, owner and organization summaries.
    let applied = store
      .recalculate_prefix_stock(ctx, db, &range, as_of, true, classify)
      .await?;
    assert!(applied.applied);
    assert_eq!(applied.scanned_key_cnt, 2);
    let expected = (expected_data, expected_meta, expected_obj);
    let db_after = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("db summary")?;
    assert_eq!(
      (db_after.data_byte, db_after.meta_byte, db_after.obj_cnt),
      expected
    );
    assert_eq!((db_after.table_cnt, db_after.as_of_hour), (0, as_of));
    let owner_after = store
      .read_user_space(target, org, owner, empty_budget(), &abort)
      .await?
      .ok_or("owner space")?;
    assert_eq!(
      (
        owner_after.data_byte,
        owner_after.meta_byte,
        owner_after.obj_cnt
      ),
      expected
    );
    let org_after = store
      .read_org_space(target, org, empty_budget(), &abort)
      .await?
      .ok_or("org space")?;
    assert_eq!(
      (org_after.data_byte, org_after.meta_byte, org_after.obj_cnt),
      expected
    );

    let month = month_of_hour(as_of);
    let user_month = store
      .read_user_month(ctx, owner, month, as_of)
      .await?
      .ok_or("user month")?;
    assert_eq!(
      user_month.settled_byte_hour,
      u128::from(4_000_u32 + 2_048) * u128::from(as_of - SEED_HOUR)
    );

    for bad in [
      KeyRange::all(),
      KeyRange::new(b"", b"z"),
      KeyRange::new(b"z", b"z"),
      KeyRange::prefix_range(b""),
    ] {
      assert!(matches!(
        store
          .recalculate_prefix_stock(ctx, db, &bad, as_of, false, classify)
          .await,
        Err(UsageError::InvalidUsage)
      ));
    }

    // System targets, zero job ids and duplicate database entries are rejected.
    let sys_ctx = usage_ctx(UsageTarget::Sys, org, empty_budget(), &abort);
    let one = [BottommostStockEntry {
      db_id: db.get(),
      data_byte: 1,
      meta_byte: 2,
      obj_cnt: 3,
    }];
    let dup = [one[0]; 2];
    for (bad_ctx, job_id, entries) in [
      (sys_ctx, 1_u64, &one[..]),
      (ctx, 0_u64, &one[..]),
      (ctx, 2_u64, &dup[..]),
    ] {
      let rep = BottommostStockReport {
        job_id,
        full_bottommost_coverage: true,
        as_of_hour: as_of,
        entries,
        org_meta_byte: None,
      };
      assert!(matches!(
        store.reconcile_bottommost_stock(bad_ctx, rep).await,
        Err(UsageError::InvalidUsage)
      ));
    }
    Ok(())
  }))
}

#[test]
fn namespace_bytes_to_usage_deltas_maps_rows_and_metadata() {
  let (raw, meta) = namespace_bytes_to_usage_deltas(4_096, 256, 64, 3);
  assert_eq!(raw, RawUsageDelta::new(0, 3, 4_096));
  assert_eq!((raw.read_byte, raw.write_byte), (0, 0));
  assert_eq!(meta, MetaUsageDelta::new(320, 0, 0, 3));

  let (raw_neg, meta_neg) = namespace_bytes_to_usage_deltas(-128, -16, -8, -5);
  assert_eq!(raw_neg, RawUsageDelta::new(0, 0, -128));
  assert_eq!(meta_neg, MetaUsageDelta::new(-24, 0, 0, 0));
}
