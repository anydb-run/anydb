use super::*;

#[test]
fn registered_owner_owns_folded_usage_and_transfer_retire_conserve() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let org = OrgId::new(40);
    let db = DatabaseId::new(50);
    let owner = UserId::new(11);
    let new_owner = UserId::new(12);
    let hour = 20_u64;

    store
      .register_db_owner(
        usage_ctx(target, org, empty_budget(), &abort),
        db,
        owner,
        hour,
      )
      .await?;
    let registered = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("registered summary")?;
    assert_eq!(registered.owner_user_id, owner.get());
    let owner_initial = store
      .read_user_space(target, org, owner, empty_budget(), &abort)
      .await?
      .ok_or("owner initial space")?;
    assert_eq!(owner_initial.db_cnt, 1);

    let rows = vec![
      raw_db_row(
        target,
        hour,
        org.get(),
        db.get(),
        RawUsageDelta::new(0, 0, 4_096),
      ),
      raw_user_row(
        target,
        hour,
        org.get(),
        owner.get(),
        RawUsageDelta::new(0, 0, 4_096),
      ),
      meta_row(
        target,
        hour,
        org.get(),
        db.get(),
        MetaUsageDelta::new(2_048, 1, 3, 5),
      ),
    ];
    store
      .write_target(target, &rows, empty_budget(), &abort)
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
        .await?,
      3
    );

    let db_after_fold = store
      .read_db_summary(target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("db after fold")?;
    assert_eq!(db_after_fold.owner_user_id, owner.get());
    assert_eq!(db_after_fold.total_byte(), 6_144);
    let owner_before = store
      .read_user_space(target, org, owner, empty_budget(), &abort)
      .await?
      .ok_or("owner before")?;
    assert_eq!(owner_before.total_byte(), 6_144);
    assert_eq!(owner_before.db_cnt, 1);
    let org_before = store
      .read_org_space(target, org, empty_budget(), &abort)
      .await?
      .ok_or("org before")?;
    assert_eq!(org_before.total_byte(), 6_144);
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

    store
      .retire_db_summary(usage_ctx(target, org, empty_budget(), &abort), db, hour + 3)
      .await?;
    assert!(
      store
        .read_db_summary(target, org, db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    let (_, retired_at, has_usage) =
      read_db_summary_raw(&store, target, org, db, empty_budget(), &abort)
        .await?
        .ok_or("tombstone")?;
    assert_eq!(retired_at, Some(hour + 3));
    assert!(!has_usage);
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
  }))?;
  Ok(())
}

#[test]
fn register_owner_adopts_early_fold_and_retire_ignores_stale_delta() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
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
      .unwrap_or_default();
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
    store
      .retire_db_summary(usage_ctx(target, org, empty_budget(), &abort), fresh_db, 53)
      .await?;
    assert!(
      store
        .read_db_summary(target, org, fresh_db, empty_budget(), &abort)
        .await?
        .is_none()
    );
    let (_, retired_at, has_usage) =
      read_db_summary_raw(&store, target, org, fresh_db, empty_budget(), &abort)
        .await?
        .ok_or("tombstone")?;
    assert_eq!(retired_at, Some(53));
    assert!(!has_usage);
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
    let (_, after_stale_retired, after_stale_usage) =
      read_db_summary_raw(&store, target, org, fresh_db, empty_budget(), &abort)
        .await?
        .ok_or("tombstone after stale delta")?;
    assert_eq!(after_stale_retired, Some(53));
    assert!(!after_stale_usage);
    let org_final = store
      .read_org_space(target, org, empty_budget(), &abort)
      .await?
      .ok_or("org final")?;
    assert!(org_final.data_byte <= 1_024);
    assert!(org_final.meta_byte <= 1_024);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn table_ranges_cover_all_usage_tables() {
  let range = all_colocated_range();
  let (all_start, all_end) = range
    .try_to_kv_bounds()
    .expect("all_colocated_range must produce KV bounds");
  assert_eq!(all_start.as_slice(), b"s");
  assert_eq!(all_end.as_slice(), b"t");
  for schema in [
    &USAGE_DELTA_SCHEMA,
    &USAGE_META_DELTA_SCHEMA,
    &USAGE_ROLLUP_SCHEMA,
    &USAGE_PUB_SCHEMA,
  ] {
    let (start, end) = tenant_table_range(1, schema)
      .try_to_kv_bounds()
      .expect("tenant_table_range must produce KV bounds");
    assert!(start.starts_with(b"s\x08") && start < end);
  }
}

#[test]
fn retire_tombstone_ignores_residual_positive_delta() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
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
        &raw_pair(
          target,
          hour,
          org.get(),
          db.get(),
          owner.get(),
          RawUsageDelta::new(0, 0, 4_096),
        ),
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
      2
    );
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
    assert_eq!(retired_at, Some(hour));
    assert!(!has_usage);
    assert_eq!(owner_id, owner.get());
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
  }))?;
  Ok(())
}

#[test]
fn retired_db_summary_is_hidden_and_cleaned_after_retention() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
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
    let (_, retired_at, has_usage) =
      read_db_summary_raw(&store, target, org, db, empty_budget(), &abort)
        .await?
        .ok_or("tombstone")?;
    assert_eq!(retired_at, Some(retired_hour));
    assert!(!has_usage);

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
    let (_, still_retired_at, still_has_usage) =
      read_db_summary_raw(&store, target, org, db, empty_budget(), &abort)
        .await?
        .ok_or("retained tombstone")?;
    assert_eq!(still_retired_at, Some(retired_hour));
    assert!(!still_has_usage);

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
  }))?;
  Ok(())
}

#[test]
fn register_retire_orders_keep_single_db_cnt_authority() -> TestResult {
  block_on(Box::pin(async {
    let target = UsageTarget::Engine(EngineId::PG);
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
  }))?;
  Ok(())
}

async fn assert_idle_month_integrals(
  store: &KvUsageStore<ScopedMemKvStore>,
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
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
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
        &raw_pair(
          target,
          jan_hour,
          org.get(),
          db.get(),
          owner.get(),
          RawUsageDelta::new(0, 0, total_byte),
        ),
        empty_budget(),
        &abort,
      )
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], jan_hour + 1, empty_budget(), &abort)
        .await?,
      2
    );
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
    let (_, retired_at, _) = read_db_summary_raw(&store, target, org, db, empty_budget(), &abort)
      .await?
      .ok_or("tombstone")?;
    assert_eq!(retired_at, Some(mar_start));
    let owner_after = store
      .read_user_space(target, org, owner, empty_budget(), &abort)
      .await?
      .ok_or("owner after")?;
    assert_eq!(owner_after.total_byte(), 0);
    assert_eq!(owner_after.db_cnt, 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
