//! Ownership transfer, retirement, and cross-month rollover usage tests.

use super::*;

#[test]
fn transfer_and_retire_conserve_org_user_and_metadata_totals() -> TestResult {
  block_on(Box::pin(async {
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
          lua_cpu_ns: 0,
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
          lua_cpu_ns: 0,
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
          lua_cpu_ns: 0,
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
          obj_cnt: 3,
          byte_cnt: 1_000,
          req_cnt: 1,
          in_byte: 1,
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
          lua_cpu_ns: 0,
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
  }))?;
  Ok(())
}

#[test]
fn cross_month_fold_freezes_old_month_and_starts_new_month() -> TestResult {
  block_on(Box::pin(async {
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
  }))?;
  Ok(())
}
