//! Fail-closed regression tests for usage key scanning, watermark deletion,
//! negative rollup decoding, and dirty batch snapshot consistency.

use core::{
  future::Future,
  hint::spin_loop,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::error::Error as StdError;

use anydb_base::{DatabaseId, MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget, UserId};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_rel_sys::{USAGE_DELTA_SCHEMA, UsageDeltaRow, UsagePubRow, UsageRollupRow};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_rel::RelRow;
use anydb_spi_type::EngineId;
use anydb_usage::{
  Error, GRANULARITY_LIFETIME, GRANULARITY_META_EXTRA, GRANULARITY_MONTH, GRANULARITY_MONTH_WRITE,
  GRANULARITY_RECONCILE_WM, KvUsageStore, SUBJECT_DB, SUBJECT_TENANT, SUBJECT_USER,
  UnifiedMetaUsageBatch, UnifiedUsageBatch, UsageRollupGranularity, UsageRow, UsageStore,
  UsageTarget, all_colocated_range, decode_usage_pub_row, decode_usage_rollup_row,
  delta_to_usage_row, encode_usage_delta_row, encode_usage_pub_row, encode_usage_rollup_row,
  tenant_table_range, try_org_space_from_rollups, try_user_space_from_rollups, usage_delta_key,
  usage_pub_key, usage_rollup_key,
};
use hio_sync::AbortSource;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn colocated_custom_key(shard: &[u8], table_id: u64, tag: u8, handle: &[u8]) -> Vec<u8> {
  let mut key = Vec::with_capacity(11 + shard.len() + handle.len());
  key.push(b's');
  key.push(shard.len() as u8);
  key.extend_from_slice(shard);
  key.extend_from_slice(&table_id.to_be_bytes());
  key.push(tag);
  key.extend_from_slice(handle);
  key
}

async fn put_raw(kv: &impl KvStore, key: Vec<u8>, val: Vec<u8>) -> TestResult {
  let fence = kv.shard_fence(&key)?;
  kv.write_batch(
    &[fence],
    &[WriteItem {
      key,
      op: WriteOp::Put(val),
      cond: WriteCond::None,
    }],
    None,
  )
  .await?;
  Ok(())
}

#[test]
fn scan_stream_and_deletion_fail_closed_on_corrupt_usage_primary_keys() -> TestResult {
  block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let sys = cluster.scoped_by_name("anydb")?;
    let pg = cluster.scoped_by_name("anydb_pg")?;
    let store = KvUsageStore::new(sys)
      .with_engine(EngineId::PG, pg.clone())
      .with_shared_engine(EngineId::VALKEY, EngineId::PG);
    let abort = AbortSource::new().token();
    let budget = TimeoutBudget::empty();
    let pg_target = UsageTarget::Engine(EngineId::PG);
    let vk_target = UsageTarget::Engine(EngineId::VALKEY);

    // Non-usage colocated tables and auxiliary tags must remain skippable without error.
    let custom_table_key = colocated_custom_key(&1_u64.to_be_bytes(), 100, b'r', b"ok");
    let aux_quota_key =
      colocated_custom_key(&1_u64.to_be_bytes(), UsageDeltaRow::TABLE.get(), b'q', &[1]);
    put_raw(&pg, custom_table_key, vec![1, 2]).await?;
    put_raw(&pg, aux_quota_key, vec![3, 4]).await?;
    assert_eq!(
      store
        .scan_range(vk_target, &all_colocated_range(), budget, &abort)
        .await?
        .len(),
      2
    );

    // Advance folded watermark for PG before testing deletion_before_watermark.
    assert_eq!(
      store
        .fold_sealed_hours([pg_target], 10, budget, &abort)
        .await?,
      0
    );

    // Corrupt primary key handle in usage_delta (table 6) must fail closed on scan and delete.
    let corrupt_pk_key = colocated_custom_key(
      &2_u64.to_be_bytes(),
      UsageDeltaRow::TABLE.get(),
      b'r',
      b"short",
    );
    put_raw(&pg, corrupt_pk_key.clone(), vec![9, 9]).await?;

    let vk_scan = store
      .scan_range(vk_target, &all_colocated_range(), budget, &abort)
      .await;
    assert!(matches!(vk_scan, Err(Error::CorruptValue)));

    let pg_scan = store
      .scan_range(pg_target, &all_colocated_range(), budget, &abort)
      .await;
    assert!(matches!(pg_scan, Err(Error::CorruptValue)));

    let del_res = store
      .delete_range(pg_target, &all_colocated_range(), budget, &abort)
      .await;
    assert!(matches!(del_res, Err(Error::CorruptValue)));

    // Clean up the corrupt key and verify non-8-byte usage shard also fails closed.
    let fence = pg.shard_fence(&corrupt_pk_key)?;
    pg.delete_range(
      &[fence],
      &corrupt_pk_key,
      &[b's', 8, 0, 0, 0, 0, 0, 0, 0, 3],
      None,
    )
    .await?;
    let bad_shard_usage =
      colocated_custom_key(&[1, 2, 3, 4], UsageRollupRow::TABLE.get(), b'r', &[0; 24]);
    put_raw(&pg, bad_shard_usage, vec![7]).await?;
    let bad_shard_scan = store
      .scan_range(pg_target, &all_colocated_range(), budget, &abort)
      .await;
    assert!(matches!(bad_shard_scan, Err(Error::CorruptValue)));
    Ok(())
  }))
}

#[test]
fn rollup_decoding_and_store_reads_reject_negative_signed_counts() -> TestResult {
  let valid_row = UsageRollupRow {
    tenant_id: 1,
    subject_kind: SUBJECT_TENANT,
    subject_id: 1,
    engine_id: EngineId::PG.get(),
    granularity: GRANULARITY_LIFETIME,
    period_ts: 0,
    obj_cnt: 3,
    byte_cnt: 42,
    req_cnt: 1,
    in_byte: 5,
    out_byte: u64::MAX,
    lua_cpu_ns: 0,
  };
  let mut neg_base_bytes = valid_row.clone();
  neg_base_bytes.byte_cnt = -1;
  assert!(matches!(
    try_user_space_from_rollups(&neg_base_bytes, None),
    Err(Error::CorruptValue)
  ));
  assert!(matches!(
    try_org_space_from_rollups(&neg_base_bytes, None),
    Err(Error::CorruptValue)
  ));

  let mut neg_extra_obj = valid_row.clone();
  neg_extra_obj.obj_cnt = -7;
  assert!(matches!(
    try_user_space_from_rollups(&valid_row, Some(&neg_extra_obj)),
    Err(Error::CorruptValue)
  ));
  assert!(matches!(
    try_org_space_from_rollups(&valid_row, Some(&neg_extra_obj)),
    Err(Error::CorruptValue)
  ));

  block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let sys = cluster.scoped_by_name("anydb")?;
    let pg = cluster.scoped_by_name("anydb_pg")?;
    let store = KvUsageStore::new(sys).with_engine(EngineId::PG, pg.clone());
    let abort = AbortSource::new().token();
    let budget = TimeoutBudget::empty();
    let target = UsageTarget::Engine(EngineId::PG);

    // Seed negative DB, user, and org rollup rows and verify reads and folding reject them.
    let db_key = usage_rollup_key(
      1,
      SUBJECT_DB,
      10,
      EngineId::PG.get(),
      GRANULARITY_LIFETIME,
      0,
    );
    let db_row = UsageRollupRow {
      tenant_id: 1,
      subject_kind: SUBJECT_DB,
      subject_id: 10,
      engine_id: EngineId::PG.get(),
      granularity: GRANULARITY_LIFETIME,
      period_ts: 0,
      obj_cnt: 0,
      byte_cnt: -100,
      req_cnt: 1,
      in_byte: 1,
      out_byte: u64::MAX,
      lua_cpu_ns: 0,
    };
    put_raw(
      &pg,
      db_key.into_vec(),
      encode_usage_rollup_row(&db_row)?.into_vec(),
    )
    .await?;
    assert!(matches!(
      store
        .read_db_summary(target, OrgId::new(1), DatabaseId::new(10), budget, &abort)
        .await,
      Err(Error::CorruptValue)
    ));

    let user_key = usage_rollup_key(
      1,
      SUBJECT_USER,
      1,
      EngineId::PG.get(),
      GRANULARITY_LIFETIME,
      0,
    );
    let mut user_row = db_row.clone();
    user_row.subject_kind = SUBJECT_USER;
    user_row.subject_id = 1;
    put_raw(
      &pg,
      user_key.into_vec(),
      encode_usage_rollup_row(&user_row)?.into_vec(),
    )
    .await?;
    assert!(matches!(
      store
        .read_user_space(target, OrgId::new(1), UserId::new(1), budget, &abort)
        .await,
      Err(Error::CorruptValue)
    ));

    let org_key = usage_rollup_key(
      1,
      SUBJECT_TENANT,
      1,
      EngineId::PG.get(),
      GRANULARITY_LIFETIME,
      0,
    );
    let mut org_row = db_row;
    org_row.subject_kind = SUBJECT_TENANT;
    org_row.subject_id = 1;
    put_raw(
      &pg,
      org_key.into_vec(),
      encode_usage_rollup_row(&org_row)?.into_vec(),
    )
    .await?;
    assert!(matches!(
      store
        .read_org_space(target, OrgId::new(1), budget, &abort)
        .await,
      Err(Error::CorruptValue)
    ));

    // Folding a sealed delta against a corrupt negative DB rollup must also fail closed.
    let delta_key = usage_delta_key(1, SUBJECT_DB, 10, EngineId::PG.get(), 5);
    let delta_val = encode_usage_delta_row(&delta_to_usage_row(
      1,
      SUBJECT_DB,
      10,
      EngineId::PG,
      5,
      RawUsageDelta::new(1, 0, 10),
    ))?;
    put_raw(&pg, delta_key.into_vec(), delta_val.into_vec()).await?;
    assert!(matches!(
      store.fold_sealed_hours([target], 10, budget, &abort).await,
      Err(Error::CorruptValue)
    ));

    // Verify scan on single-table range stays clean when valid delta row is present.
    assert_eq!(
      store
        .scan_range(
          target,
          &tenant_table_range(1, &USAGE_DELTA_SCHEMA),
          budget,
          &abort
        )
        .await?
        .len(),
      1
    );
    Ok(())
  }))
}

#[test]
fn try_snapshot_dirty_li_preserves_cancelled_zero_buckets() -> TestResult {
  let mut raw = UnifiedUsageBatch::with_limits(8, 16, 16);
  let raw_k = (OrgId::new(1), DatabaseId::new(2), UserId::new(3), 40);
  assert!(raw.record(raw_k, RawUsageDelta::new(0, 0, 12)));
  assert!(raw.record(raw_k, RawUsageDelta::new(0, 0, -12)));
  let raw_snap = raw.try_snapshot_dirty_li()?;
  assert_eq!(raw_snap, vec![(raw_k, RawUsageDelta::default())]);
  raw.clear_dirty_li(&raw_snap);
  assert!(raw.try_snapshot_dirty_li()?.is_empty());
  assert!(raw.clear_if_clean());

  let mut meta = UnifiedMetaUsageBatch::with_limits(8, 16, 16);
  let meta_k = (OrgId::new(1), DatabaseId::new(2), 41);
  assert!(meta.record(meta_k, MetaUsageDelta::new(8, 0, 0, 0)));
  assert!(meta.record(meta_k, MetaUsageDelta::new(-8, 0, 0, 0)));
  let meta_snap = meta.try_snapshot_dirty_li()?;
  assert_eq!(meta_snap, vec![(meta_k, MetaUsageDelta::default())]);
  meta.clear_dirty_li(&meta_snap);
  assert!(meta.try_snapshot_dirty_li()?.is_empty());
  assert!(meta.clear_if_clean());
  Ok(())
}

#[test]
fn gv10_34_fold_fails_closed_and_preserves_unknown_or_tenant_usage_delta_rows() -> TestResult {
  block_on(Box::pin(async {
    let abort = AbortSource::new().token();
    let budget = TimeoutBudget::empty();
    let target = UsageTarget::Engine(EngineId::PG);

    // 1. Unknown subject_kind (99) fails closed and preserves raw delta row.
    {
      let cluster = MockKvCluster::new();
      let sys = cluster.scoped_by_name("anydb")?;
      let pg = cluster.scoped_by_name("anydb_pg")?;
      let store = KvUsageStore::new(sys).with_engine(EngineId::PG, pg.clone());

      let bad_key = usage_delta_key(1, 99, 10, EngineId::PG.get(), 5);
      let bad_row = delta_to_usage_row(1, 99, 10, EngineId::PG, 5, RawUsageDelta::new(1, 0, 10));
      let encoded = encode_usage_delta_row(&bad_row)?;
      assert!(matches!(
        anydb_usage::decode_usage_delta_row(bad_key.as_slice(), encoded.as_slice()),
        Err(Error::CorruptValue)
      ));
      put_raw(&pg, bad_key.clone().into_vec(), encoded.into_vec()).await?;

      let err = store.fold_sealed_hours([target], 10, budget, &abort).await;
      assert!(matches!(err, Err(Error::CorruptValue)));
      assert!(
        pg.get(bad_key.as_slice(), None, None).await?.is_some(),
        "unknown subject_kind delta row must not be deleted"
      );
    }

    // 2. Unexpected SUBJECT_TENANT in usage_delta fails closed and preserves raw delta row.
    {
      let cluster = MockKvCluster::new();
      let sys = cluster.scoped_by_name("anydb")?;
      let pg = cluster.scoped_by_name("anydb_pg")?;
      let store = KvUsageStore::new(sys).with_engine(EngineId::PG, pg.clone());

      let tenant_key = usage_delta_key(1, SUBJECT_TENANT, 1, EngineId::PG.get(), 5);
      let tenant_row = delta_to_usage_row(
        1,
        SUBJECT_TENANT,
        1,
        EngineId::PG,
        5,
        RawUsageDelta::new(2, 1, 20),
      );
      put_raw(
        &pg,
        tenant_key.clone().into_vec(),
        encode_usage_delta_row(&tenant_row)?.into_vec(),
      )
      .await?;

      let err = store.fold_sealed_hours([target], 10, budget, &abort).await;
      assert!(matches!(err, Err(Error::CorruptValue)));
      assert!(
        pg.get(tenant_key.as_slice(), None, None).await?.is_some(),
        "SUBJECT_TENANT delta row must not be deleted"
      );
    }

    Ok(())
  }))
}

#[test]
fn gv11_21_decode_rollup_and_pub_reject_unknown_subject_kind() -> TestResult {
  let rollup_bad_key = usage_rollup_key(1, 99, 10, EngineId::PG.get(), GRANULARITY_LIFETIME, 0);
  let rollup_bad = UsageRollupRow {
    tenant_id: 1,
    subject_kind: 99,
    subject_id: 10,
    engine_id: EngineId::PG.get(),
    granularity: GRANULARITY_LIFETIME,
    period_ts: 0,
    ..UsageRollupRow::default()
  };
  let rollup_bad_bytes = encode_usage_rollup_row(&rollup_bad)?;
  assert!(matches!(
    decode_usage_rollup_row(rollup_bad_key.as_slice(), rollup_bad_bytes.as_slice()),
    Err(Error::CorruptValue)
  ));

  let rollup_ok_key = usage_rollup_key(
    1,
    SUBJECT_DB,
    10,
    EngineId::PG.get(),
    GRANULARITY_LIFETIME,
    0,
  );
  let rollup_ok = UsageRollupRow {
    subject_kind: SUBJECT_DB,
    ..rollup_bad
  };
  let rollup_ok_bytes = encode_usage_rollup_row(&rollup_ok)?;
  assert_eq!(
    decode_usage_rollup_row(rollup_ok_key.as_slice(), rollup_ok_bytes.as_slice())?,
    rollup_ok
  );

  let pub_bad_key = usage_pub_key(1, 5, EngineId::PG.get(), 99, 10);
  let pub_bad = UsagePubRow {
    tenant_id: 1,
    period_ts: 5,
    engine_id: EngineId::PG.get(),
    subject_kind: 99,
    subject_id: 10,
    ..UsagePubRow::default()
  };
  let pub_bad_bytes = encode_usage_pub_row(&pub_bad)?;
  assert!(matches!(
    decode_usage_pub_row(pub_bad_key.as_slice(), pub_bad_bytes.as_slice()),
    Err(Error::CorruptValue)
  ));

  let pub_ok_key = usage_pub_key(1, 5, EngineId::PG.get(), SUBJECT_DB, 10);
  let pub_ok = UsagePubRow {
    subject_kind: SUBJECT_DB,
    ..pub_bad
  };
  let pub_ok_bytes = encode_usage_pub_row(&pub_ok)?;
  assert_eq!(
    decode_usage_pub_row(pub_ok_key.as_slice(), pub_ok_bytes.as_slice())?,
    pub_ok
  );
  Ok(())
}

#[test]
fn gv11_35_decode_and_write_rollup_reject_invalid_granularity() -> TestResult {
  assert_eq!(
    UsageRollupGranularity::from_u8(GRANULARITY_LIFETIME),
    Some(UsageRollupGranularity::Lifetime)
  );
  assert_eq!(
    UsageRollupGranularity::from_u8(GRANULARITY_MONTH),
    Some(UsageRollupGranularity::Month)
  );
  assert_eq!(
    UsageRollupGranularity::from_u8(GRANULARITY_MONTH_WRITE),
    Some(UsageRollupGranularity::MonthWrite)
  );
  assert_eq!(
    UsageRollupGranularity::from_u8(GRANULARITY_META_EXTRA),
    Some(UsageRollupGranularity::MetaExtra)
  );
  assert_eq!(
    UsageRollupGranularity::from_u8(GRANULARITY_RECONCILE_WM),
    Some(UsageRollupGranularity::ReconcileWatermark)
  );
  for bad in [1_u8, 6, 99, u8::MAX] {
    assert_eq!(UsageRollupGranularity::from_u8(bad), None);
    let key = usage_rollup_key(1, SUBJECT_DB, 10, EngineId::PG.get(), bad, 0);
    let row = UsageRollupRow {
      tenant_id: 1,
      subject_kind: SUBJECT_DB,
      subject_id: 10,
      engine_id: EngineId::PG.get(),
      granularity: bad,
      period_ts: 0,
      ..UsageRollupRow::default()
    };
    let encoded = encode_usage_rollup_row(&row)?;
    assert!(
      matches!(
        decode_usage_rollup_row(key.as_slice(), encoded.as_slice()),
        Err(Error::CorruptValue)
      ),
      "granularity={bad} must fail closed on decode"
    );
  }

  for (gran, subject_kind, subject_id, period_ts) in [
    (GRANULARITY_LIFETIME, SUBJECT_DB, 10, 0),
    (GRANULARITY_MONTH, SUBJECT_USER, 10, 600),
    (GRANULARITY_MONTH_WRITE, SUBJECT_USER, 10, 600),
    (GRANULARITY_META_EXTRA, SUBJECT_DB, 10, 0),
    (GRANULARITY_RECONCILE_WM, SUBJECT_TENANT, 1, 0),
  ] {
    let key = usage_rollup_key(
      1,
      subject_kind,
      subject_id,
      EngineId::PG.get(),
      gran,
      period_ts,
    );
    let row = UsageRollupRow {
      tenant_id: 1,
      subject_kind,
      subject_id,
      engine_id: EngineId::PG.get(),
      granularity: gran,
      period_ts,
      ..UsageRollupRow::default()
    };
    let encoded = encode_usage_rollup_row(&row)?;
    assert_eq!(
      decode_usage_rollup_row(key.as_slice(), encoded.as_slice())?,
      row
    );
  }

  block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let sys = cluster.scoped_by_name("anydb")?;
    let pg = cluster.scoped_by_name("anydb_pg")?;
    let store = KvUsageStore::new(sys).with_engine(EngineId::PG, pg.clone());
    let abort = AbortSource::new().token();
    let budget = TimeoutBudget::empty();
    let target = UsageTarget::Engine(EngineId::PG);

    for bad in [1_u8, 6, 99] {
      let bad_key = usage_rollup_key(1, SUBJECT_DB, 10, EngineId::PG.get(), bad, 0);
      let bad_row = UsageRollupRow {
        tenant_id: 1,
        subject_kind: SUBJECT_DB,
        subject_id: 10,
        engine_id: EngineId::PG.get(),
        granularity: bad,
        period_ts: 0,
        ..UsageRollupRow::default()
      };
      let bad_bytes = encode_usage_rollup_row(&bad_row)?;
      let err = store
        .write_target(
          target,
          &[UsageRow {
            target,
            key: bad_key.clone(),
            value: bad_bytes,
          }],
          budget,
          &abort,
        )
        .await;
      assert!(
        matches!(err, Err(Error::CorruptValue)),
        "write_target must reject invalid granularity={bad}"
      );
      assert!(
        pg.get(bad_key.as_slice(), None, None).await?.is_none(),
        "invalid granularity={bad} row must not be persisted"
      );
    }

    // Even if a pre-existing corrupt granularity=1 row exists at GRANULARITY_LIFETIME slot
    // or a corrupt row is decoded on read path, decode_usage_rollup_row rejects it fail-closed.
    let raw_key = usage_rollup_key(
      1,
      SUBJECT_DB,
      10,
      EngineId::PG.get(),
      GRANULARITY_LIFETIME,
      0,
    );
    let mut corrupt_row = UsageRollupRow {
      tenant_id: 1,
      subject_kind: SUBJECT_DB,
      subject_id: 10,
      engine_id: EngineId::PG.get(),
      granularity: 1,
      period_ts: 0,
      ..UsageRollupRow::default()
    };
    // Match the physical AAD key to isolate the granularity check from key/value AAD mismatch.
    let corrupt_key = usage_rollup_key(1, SUBJECT_DB, 10, EngineId::PG.get(), 1, 0);
    let corrupt_bytes = encode_usage_rollup_row(&corrupt_row)?;
    put_raw(
      &pg,
      corrupt_key.clone().into_vec(),
      corrupt_bytes.into_vec(),
    )
    .await?;
    let scanned = pg
      .get(corrupt_key.as_slice(), None, None)
      .await?
      .ok_or("missing corrupt row")?;
    assert!(matches!(
      decode_usage_rollup_row(corrupt_key.as_slice(), scanned.as_slice()),
      Err(Error::CorruptValue)
    ));
    corrupt_row.granularity = GRANULARITY_LIFETIME;
    let valid_bytes = encode_usage_rollup_row(&corrupt_row)?;
    assert_eq!(
      decode_usage_rollup_row(raw_key.as_slice(), valid_bytes.as_slice())?,
      corrupt_row
    );
    Ok(())
  }))
}
