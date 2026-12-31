//! Regression tests for effective org space delta accumulation and database
//! incarnation preservation across summary read-modify-write paths.

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, UserId};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_rel_sys::{USAGE_DELTA_SCHEMA, USAGE_ROLLUP_SCHEMA};
use anydb_spi_type::EngineId;
use anydb_usage::{
  BucketIncarnationReport, Error, GRANULARITY_LIFETIME, KvUsageStore, PrefixRecalcReq, Result,
  SUBJECT_DB, UsageCtx, UsageStore, UsageTarget, decode_usage_rollup_row, tenant_table_range,
};
use hio_sync::AbortToken;

use super::{
  MetaDeltaInput, TestResult, UsageDeltaInput, block_on, empty_budget, meta_delta_row, open_store,
  seed_tenants, test_abort, usage_ctx, usage_delta_row,
};

fn bucket_report(
  bucket_id: u64,
  incarnation: u64,
  as_of_hour: u64,
  data_byte: u64,
  meta_byte: u64,
  obj_cnt: u64,
) -> BucketIncarnationReport {
  BucketIncarnationReport {
    bucket_id: DatabaseId::new(bucket_id),
    incarnation,
    as_of_hour,
    data_byte,
    meta_byte,
    obj_cnt,
  }
}

async fn read_incarnation(
  store: &KvUsageStore<ScopedMemKvStore>,
  target: UsageTarget,
  org: OrgId,
  db: DatabaseId,
  abort: &AbortToken,
) -> Result<u64> {
  let rows = store
    .scan_range(
      target,
      &tenant_table_range(org.get(), &USAGE_ROLLUP_SCHEMA),
      empty_budget(),
      abort,
    )
    .await?;
  for row in rows {
    let decoded = decode_usage_rollup_row(row.key.as_slice(), row.value.as_slice())?;
    if decoded.subject_kind == SUBJECT_DB
      && decoded.subject_id == db.get()
      && decoded.granularity != GRANULARITY_LIFETIME
    {
      return Ok(decoded.req_cnt);
    }
  }
  Err(Error::CorruptValue)
}

async fn assert_stale_incarnation_rejected(
  store: &KvUsageStore<ScopedMemKvStore>,
  ctx: UsageCtx<'_>,
  db: DatabaseId,
  label: &str,
) -> TestResult {
  let stale = store
    .reconcile_bucket_incarnation(ctx, bucket_report(db.get(), 1, 80, 9_999, 999, 99))
    .await?;
  assert!(!stale.applied, "{label}: stale report must not apply");
  assert!(
    stale.stale_incarnation,
    "{label}: stale report must be flagged"
  );
  let retired = store.retire_bucket_incarnation(ctx, db, 1, 90).await?;
  assert!(!retired, "{label}: stale retirement must be rejected");
  let summary = store
    .read_db_summary(ctx.target, ctx.org_id, db, ctx.budget, ctx.abort)
    .await?
    .ok_or("db summary must remain live")?;
  assert!(!summary.is_retired(), "{label}: db must remain live");
  Ok(())
}

#[test]
fn effective_org_space_sums_signed_deltas_and_excludes_retired_dbs() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, sys, store) = open_store().await?;
    let (_source, abort) = test_abort();
    let budget = empty_budget();
    seed_tenants(
      &sys,
      &[
        (1, 0, 0, &[1]),
        (10, 1, 1, &[1, 10]),
        (20, 10, 2, &[1, 10, 20]),
      ],
      1,
    )
    .await?;
    let s3 = UsageTarget::Engine(EngineId::S3);
    let org = OrgId::new(20);

    for (bucket_id, data_byte, meta_byte, obj_cnt) in
      [(200_u64, 100_u64, 10_u64, 1_u64), (201, 400, 40, 4)]
    {
      let outcome = store
        .reconcile_bucket_incarnation(
          usage_ctx(s3, org, budget, &abort),
          bucket_report(bucket_id, 1, 50, data_byte, meta_byte, obj_cnt),
        )
        .await?;
      assert!(outcome.applied);
    }
    assert!(
      store
        .retire_bucket_incarnation(
          usage_ctx(s3, org, budget, &abort),
          DatabaseId::new(200),
          1,
          50
        )
        .await?
    );
    let materialized = store
      .read_org_space(s3, org, budget, &abort)
      .await?
      .ok_or("materialized org space")?;
    assert_eq!(
      (
        materialized.data_byte,
        materialized.meta_byte,
        materialized.org_meta_byte,
        materialized.obj_cnt,
        materialized.as_of_hour
      ),
      (400, 40, 0, 4, 50)
    );

    let rows = vec![
      usage_delta_row(UsageDeltaInput {
        target: s3,
        hour: 50,
        org: 20,
        subject_kind: SUBJECT_DB,
        subject_id: 200,
        engine: EngineId::S3,
        delta: RawUsageDelta::new(0, 0, 999),
        sealed: false,
      }),
      meta_delta_row(MetaDeltaInput {
        target: s3,
        hour: 50,
        org: 20,
        resource_id: 200,
        meta_byte: 500,
        obj_cnt: 50,
        sealed: false,
      }),
      usage_delta_row(UsageDeltaInput {
        target: s3,
        hour: 50,
        org: 20,
        subject_kind: SUBJECT_DB,
        subject_id: 201,
        engine: EngineId::S3,
        delta: RawUsageDelta::new(0, 0, -700),
        sealed: false,
      }),
      usage_delta_row(UsageDeltaInput {
        target: s3,
        hour: 51,
        org: 20,
        subject_kind: SUBJECT_DB,
        subject_id: 201,
        engine: EngineId::S3,
        delta: RawUsageDelta::new(0, 0, 200),
        sealed: false,
      }),
      usage_delta_row(UsageDeltaInput {
        target: s3,
        hour: 50,
        org: 20,
        subject_kind: SUBJECT_DB,
        subject_id: 202,
        engine: EngineId::S3,
        delta: RawUsageDelta::new(0, 0, 300),
        sealed: false,
      }),
      meta_delta_row(MetaDeltaInput {
        target: s3,
        hour: 50,
        org: 20,
        resource_id: 201,
        meta_byte: -100,
        obj_cnt: -10,
        sealed: false,
      }),
      meta_delta_row(MetaDeltaInput {
        target: s3,
        hour: 51,
        org: 20,
        resource_id: 201,
        meta_byte: 80,
        obj_cnt: 3,
        sealed: false,
      }),
      meta_delta_row(MetaDeltaInput {
        target: s3,
        hour: 50,
        org: 20,
        resource_id: 0,
        meta_byte: -10,
        obj_cnt: -1,
        sealed: false,
      }),
      meta_delta_row(MetaDeltaInput {
        target: s3,
        hour: 51,
        org: 20,
        resource_id: 0,
        meta_byte: 35,
        obj_cnt: 5,
        sealed: false,
      }),
    ];
    store.write_target(s3, &rows, budget, &abort).await?;

    let effective = store
      .read_effective_org_space(s3, org, budget, &abort)
      .await?;
    assert_eq!(
      (
        effective.data_byte,
        effective.meta_byte,
        effective.org_meta_byte,
        effective.obj_cnt,
        effective.as_of_hour
      ),
      (200, 20, 25, 1, 50)
    );
    Ok(())
  }))
}

#[test]
fn db_incarnation_survives_summary_read_modify_write_paths() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, sys, store) = open_store().await?;
    let (_source, abort) = test_abort();
    let budget = empty_budget();
    seed_tenants(
      &sys,
      &[
        (1, 0, 0, &[1]),
        (10, 1, 1, &[1, 10]),
        (20, 10, 2, &[1, 10, 20]),
      ],
      1,
    )
    .await?;
    let s3 = UsageTarget::Engine(EngineId::S3);
    let org = OrgId::new(20);
    let db = DatabaseId::new(200);

    let outcome = store
      .reconcile_bucket_incarnation(
        usage_ctx(s3, org, budget, &abort),
        bucket_report(db.get(), 2, 50, 500, 50, 5),
      )
      .await?;
    assert!(outcome.applied);
    assert_eq!(read_incarnation(&store, s3, org, db, &abort).await?, 2);

    let fold_rows = vec![usage_delta_row(UsageDeltaInput {
      target: s3,
      hour: 50,
      org: 20,
      subject_kind: SUBJECT_DB,
      subject_id: 200,
      engine: EngineId::S3,
      delta: RawUsageDelta::new(0, 0, 10),
      sealed: false,
    })];
    store.write_target(s3, &fold_rows, budget, &abort).await?;
    store.fold_sealed_hours([s3], 51, budget, &abort).await?;
    assert_eq!(read_incarnation(&store, s3, org, db, &abort).await?, 2);
    assert_stale_incarnation_rejected(&store, usage_ctx(s3, org, budget, &abort), db, "after fold")
      .await?;

    store
      .register_db_owner(usage_ctx(s3, org, budget, &abort), db, UserId::new(7), 51)
      .await?;
    assert_eq!(read_incarnation(&store, s3, org, db, &abort).await?, 2);
    assert_stale_incarnation_rejected(
      &store,
      usage_ctx(s3, org, budget, &abort),
      db,
      "after register",
    )
    .await?;

    let range = tenant_table_range(org.get(), &USAGE_DELTA_SCHEMA);
    let prefix = store
      .recalculate_prefix_stock(
        usage_ctx(s3, org, budget, &abort),
        PrefixRecalcReq {
          db_id: db,
          prefix_range: &range,
          as_of_hour: 52,
          apply_reconcile: true,
        },
        |_, _| None,
      )
      .await?;
    assert!(prefix.applied);
    assert_eq!(read_incarnation(&store, s3, org, db, &abort).await?, 2);
    assert_stale_incarnation_rejected(
      &store,
      usage_ctx(s3, org, budget, &abort),
      db,
      "after prefix recalculation",
    )
    .await?;
    Ok(())
  }))
}
