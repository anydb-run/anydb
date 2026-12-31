//! U05 tenant integration tests: multi-level async rollup, shared-pool quotas and retirement.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{error, result::Result as StdResult};

use anydb_base::{DatabaseId, MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget, UserId};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_rel_sys::{TenantRow, TenantRowKey};
use anydb_spi_kv::{KvResult, KvStore, KvTxn, ShardFence};
use anydb_spi_rel::{RelKey, RelRow, RowBuilder, RowKeyAad, SpiRowCodec};
use anydb_spi_type::{EngineId, KeyspaceId, RowScratch};
use anydb_usage::{
  Error, KvUsageStore, Result, SUBJECT_DB, TenantQuotaPolicy, UsageCtx, UsageRow, UsageStore,
  UsageTarget, delta_to_usage_row, encode_usage_delta_row, encode_usage_meta_delta_row,
  meta_delta_to_row, month_of_hour, normalize_quota_policies, usage_delta_key,
  usage_meta_delta_key,
};
use hio_sync::{AbortSource, AbortToken};

type TestResult = StdResult<(), Box<dyn error::Error>>;
type RawEntry = (Vec<u8>, Vec<u8>);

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

async fn open_store() -> Result<(
  MockKvCluster,
  ScopedMemKvStore,
  KvUsageStore<ScopedMemKvStore>,
)> {
  let cluster = MockKvCluster::new();
  let sys = cluster.scoped_by_name("anydb")?;
  let pg = cluster.scoped_by_name("anydb_pg")?;
  let s3 = cluster.scoped_by_name("anydb_s3")?;
  let store = KvUsageStore::new(sys.clone())
    .with_engine(EngineId::PG, pg)
    .with_engine(EngineId::S3, s3);
  Ok((cluster, sys, store))
}

fn tenant_colocated_key(tenant_id: u64) -> Vec<u8> {
  let handle = TenantRowKey { tenant_id }.to_handle();
  let mut key = Vec::with_capacity(19 + handle.as_slice().len());
  key.push(b's');
  key.push(8);
  key.extend_from_slice(&tenant_id.to_be_bytes());
  key.extend_from_slice(&1_u64.to_be_bytes());
  key.push(b'r');
  key.extend_from_slice(handle.as_slice());
  key
}

async fn put_raw_batch(kv: &ScopedMemKvStore, entries: Vec<RawEntry>) -> KvResult<()> {
  for chunk in entries.chunks(128) {
    let mut txn = kv.begin(None).await?;
    let mut fences: Vec<ShardFence> = Vec::new();
    for (key, val) in chunk {
      let fence = kv.shard_fence(key)?;
      if !fences.iter().any(|existing| existing.shard == fence.shard) {
        fences.push(fence);
      }
      txn.put(key.clone(), val.clone())?;
    }
    txn.commit(&fences, None).await?;
  }
  Ok(())
}

async fn seed_tenants(
  sys: &ScopedMemKvStore,
  rows: &[(u64, u64, u8, &[u64])],
  epoch: u64,
) -> KvResult<()> {
  let mut entries = Vec::with_capacity(rows.len());
  for &(tenant_id, parent_id, depth, path) in rows {
    let row = TenantRow {
      tenant_id,
      parent_id,
      depth,
      ancestor_path: path.to_vec(),
      name: format!("t{tenant_id}"),
      epoch,
      ..TenantRow::default()
    };
    let key = tenant_colocated_key(tenant_id);
    let mut out = Vec::new();
    let aad = RowKeyAad::new(KeyspaceId::default(), &key);
    let mut builder = RowBuilder::new_with_aad(&mut out, aad);
    row.encode(&mut builder).expect("encode tenant row");
    entries.push((key, out));
  }
  put_raw_batch(sys, entries).await
}

async fn read_tenant(sys: &ScopedMemKvStore, tenant_id: u64) -> Result<TenantRow> {
  let raw = sys
    .get(&tenant_colocated_key(tenant_id), None, None)
    .await
    .map_err(Error::Kv)?
    .ok_or(Error::InvalidUsage)?;
  let mut scratch = RowScratch::new();
  let key = tenant_colocated_key(tenant_id);
  let aad = RowKeyAad::new(KeyspaceId::default(), &key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], &raw, &[], &mut scratch, aad)
    .map_err(|_| Error::CorruptValue)?;
  TenantRow::decode(&decoded).map_err(|_| Error::CorruptValue)
}

fn engine_of(target: UsageTarget) -> EngineId {
  match target {
    UsageTarget::Sys => EngineId::SYS,
    UsageTarget::Engine(id) => id,
  }
}

fn raw_db_row(target: UsageTarget, hour: u64, org: u64, db: u64, delta: RawUsageDelta) -> UsageRow {
  let engine = engine_of(target);
  let row = delta_to_usage_row(org, SUBJECT_DB, db, engine, hour, delta);
  UsageRow {
    target,
    key: usage_delta_key(org, SUBJECT_DB, db, engine.get(), hour),
    value: encode_usage_delta_row(&row).expect("encode delta row"),
  }
}

fn meta_row(
  target: UsageTarget,
  hour: u64,
  org: u64,
  db: u64,
  meta_byte: i64,
  obj_cnt: i64,
) -> UsageRow {
  let row = meta_delta_to_row(
    org,
    db,
    1,
    2,
    hour,
    MetaUsageDelta::new(meta_byte, 0, 0, obj_cnt),
  );
  UsageRow {
    target,
    key: usage_meta_delta_key(org, db, 1, 2, hour),
    value: encode_usage_meta_delta_row(&row).expect("encode meta row"),
  }
}

#[test]
fn multi_level_tree_rolls_up_without_double_counting_or_sibling_bleed() -> TestResult {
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
        (30, 20, 3, &[1, 10, 20, 30]),
        (40, 30, 4, &[1, 10, 20, 30, 40]),
        (50, 10, 2, &[1, 10, 50]),
      ],
      1,
    )
    .await?;

    let pg = UsageTarget::Engine(EngineId::PG);
    let s3 = UsageTarget::Engine(EngineId::S3);
    let hour = 100_u64;
    let rows = vec![
      raw_db_row(
        pg,
        hour,
        40,
        400,
        RawUsageDelta::new(5, 7, 1_000).with_io_byte(300, 400),
      ),
      meta_row(pg, hour, 40, 400, 200, 3),
      raw_db_row(
        pg,
        hour,
        50,
        500,
        RawUsageDelta::new(2, 3, 70).with_io_byte(30, 40),
      ),
      meta_row(pg, hour, 50, 500, 10, 1),
      raw_db_row(
        s3,
        hour,
        20,
        200,
        RawUsageDelta::new(1, 4, 500).with_io_byte(50, 60),
      ),
      meta_row(s3, hour, 20, 200, 120, 2),
    ];
    store.write_target(pg, &rows, budget, &abort).await?;
    store.write_target(s3, &rows, budget, &abort).await?;
    assert_eq!(
      store
        .fold_sealed_hours([pg, s3], hour + 1, budget, &abort)
        .await?,
      6
    );

    for (org, expected) in [
      (40, (1_000, 200, 3)),
      (30, (1_000, 200, 3)),
      (20, (1_000, 200, 3)),
      (10, (1_070, 210, 4)),
      (1, (1_070, 210, 4)),
      (50, (70, 10, 1)),
    ] {
      let space = store
        .read_org_space(pg, OrgId::new(org), budget, &abort)
        .await?
        .ok_or("expected pg org space")?;
      assert_eq!(
        (space.data_byte, space.meta_byte, space.obj_cnt),
        expected,
        "pg org {org}"
      );
    }
    for (org, expected) in [(20, (500, 120, 2)), (10, (500, 120, 2)), (1, (500, 120, 2))] {
      let space = store
        .read_org_space(s3, OrgId::new(org), budget, &abort)
        .await?
        .ok_or("expected s3 org space")?;
      assert_eq!(
        (space.data_byte, space.meta_byte, space.obj_cnt),
        expected,
        "s3 org {org}"
      );
    }
    for org in [30_u64, 40, 50] {
      assert!(
        store
          .read_org_space(s3, OrgId::new(org), budget, &abort)
          .await?
          .is_none(),
        "s3 org {org} must not receive foreign branch usage"
      );
    }

    let combined = store
      .read_tenant_space_all_engines(OrgId::new(10), budget, &abort)
      .await?;
    assert_eq!(
      (
        combined.data_byte,
        combined.meta_byte,
        combined.org_meta_byte,
        combined.obj_cnt
      ),
      (1_570, 330, 0, 6)
    );
    assert_eq!(combined.total_byte(), 1_900);

    let month = month_of_hour(hour);
    let l1_month = store
      .read_org_month(
        usage_ctx(pg, OrgId::new(10), budget, &abort),
        month,
        hour + 1,
      )
      .await?
      .ok_or("l1 month")?;
    assert_eq!(
      (
        l1_month.read_row_cnt,
        l1_month.write_row_cnt,
        l1_month.read_byte,
        l1_month.write_byte
      ),
      (7, 10, 330, 440)
    );
    let l2_month = store
      .read_org_month(
        usage_ctx(pg, OrgId::new(20), budget, &abort),
        month,
        hour + 1,
      )
      .await?
      .ok_or("l2 month")?;
    assert_eq!(
      (
        l2_month.read_row_cnt,
        l2_month.write_row_cnt,
        l2_month.read_byte,
        l2_month.write_byte
      ),
      (5, 7, 300, 400)
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn shared_pool_quota_gate_writes_once_and_clears_after_retirement() -> TestResult {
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
        (30, 20, 3, &[1, 10, 20, 30]),
        (40, 30, 4, &[1, 10, 20, 30, 40]),
      ],
      5,
    )
    .await?;
    let pg = UsageTarget::Engine(EngineId::PG);
    let s3 = UsageTarget::Engine(EngineId::S3);
    let hour = 100_u64;
    let rows = vec![
      raw_db_row(pg, hour, 40, 400, RawUsageDelta::new(0, 0, 600)),
      meta_row(pg, hour, 40, 400, 100, 2),
      raw_db_row(s3, hour, 20, 200, RawUsageDelta::new(0, 0, 500)),
      meta_row(s3, hour, 20, 200, 50, 1),
    ];
    store.write_target(pg, &rows, budget, &abort).await?;
    store.write_target(s3, &rows, budget, &abort).await?;
    let policies = [TenantQuotaPolicy {
      tenant_id: OrgId::new(10),
      hard_byte_limit: 1_000,
    }];
    let (removed, status_li) = store
      .fold_sealed_hours_with_quotas([pg, s3], hour + 1, &policies, budget, &abort)
      .await?;
    assert_eq!(removed, 4);
    assert_eq!(status_li.len(), 1);
    let status = status_li[0];
    assert_eq!(status.tenant_id, OrgId::new(10));
    assert_eq!(status.total_bytes, 1_250);
    assert_eq!(status.hard_byte_limit, 1_000);
    assert!(status.exceeded);
    assert!(status.gate_updated);
    let row = read_tenant(&sys, 10).await?;
    assert!(row.quota_exceeded);
    assert_eq!(row.epoch, 6);

    let again = store
      .evaluate_tenant_quota(policies[0], &[pg, s3], budget, &abort)
      .await?;
    assert_eq!(again.total_bytes, 1_250);
    assert!(again.exceeded);
    assert!(!again.gate_updated);
    assert_eq!(read_tenant(&sys, 10).await?.epoch, 6);

    store
      .retire_db_summary(
        usage_ctx(pg, OrgId::new(40), budget, &abort),
        DatabaseId::new(400),
        hour + 2,
      )
      .await?;
    store
      .retire_db_summary(
        usage_ctx(s3, OrgId::new(20), budget, &abort),
        DatabaseId::new(200),
        hour + 2,
      )
      .await?;
    let cleared = store
      .evaluate_tenant_quota_batch(&policies, &[pg, s3], budget, &abort)
      .await?;
    assert_eq!(cleared.len(), 1);
    assert_eq!(cleared[0].total_bytes, 0);
    assert!(!cleared[0].exceeded);
    assert!(cleared[0].gate_updated);
    let row = read_tenant(&sys, 10).await?;
    assert!(!row.quota_exceeded);
    assert_eq!(row.epoch, 7);

    let final_status = store
      .evaluate_tenant_quota(policies[0], &[pg, s3], budget, &abort)
      .await?;
    assert!(!final_status.exceeded);
    assert!(!final_status.gate_updated);
    assert_eq!(read_tenant(&sys, 10).await?.epoch, 7);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn retire_db_subtracts_space_from_owner_leaf_and_all_ancestors() -> TestResult {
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
        (30, 20, 3, &[1, 10, 20, 30]),
        (40, 30, 4, &[1, 10, 20, 30, 40]),
      ],
      1,
    )
    .await?;
    let pg = UsageTarget::Engine(EngineId::PG);
    let hour = 100_u64;
    let org = OrgId::new(40);
    let db = DatabaseId::new(400);
    let owner = UserId::new(7);
    store
      .register_db_owner(usage_ctx(pg, org, budget, &abort), db, owner, hour)
      .await?;
    let rows = vec![
      raw_db_row(pg, hour, 40, 400, RawUsageDelta::new(0, 0, 1_000)),
      meta_row(pg, hour, 40, 400, 200, 3),
    ];
    store.write_target(pg, &rows, budget, &abort).await?;
    assert_eq!(
      store
        .fold_sealed_hours([pg], hour + 1, budget, &abort)
        .await?,
      2
    );
    for org_id in [40_u64, 30, 20, 10, 1] {
      let space = store
        .read_org_space(pg, OrgId::new(org_id), budget, &abort)
        .await?
        .ok_or("pre-retire org space")?;
      assert_eq!(
        (space.data_byte, space.meta_byte, space.obj_cnt),
        (1_000, 200, 3),
        "pre-retire org {org_id}"
      );
    }
    let owner_space = store
      .read_user_space(pg, org, owner, budget, &abort)
      .await?
      .ok_or("owner space")?;
    assert_eq!(
      (
        owner_space.data_byte,
        owner_space.meta_byte,
        owner_space.obj_cnt,
        owner_space.db_cnt
      ),
      (1_000, 200, 3, 1)
    );

    store
      .retire_db_summary(usage_ctx(pg, org, budget, &abort), db, hour + 10)
      .await?;
    assert!(
      store
        .read_db_summary(pg, org, db, budget, &abort)
        .await?
        .is_none()
    );
    let owner_after = store
      .read_user_space(pg, org, owner, budget, &abort)
      .await?
      .ok_or("owner space after retire")?;
    assert_eq!(
      (
        owner_after.data_byte,
        owner_after.meta_byte,
        owner_after.obj_cnt,
        owner_after.db_cnt
      ),
      (0, 0, 0, 0)
    );
    for org_id in [40_u64, 30, 20, 10, 1] {
      let space = store
        .read_org_space(pg, OrgId::new(org_id), budget, &abort)
        .await?
        .ok_or("post-retire org space")?;
      assert_eq!(
        (space.data_byte, space.meta_byte, space.obj_cnt),
        (0, 0, 0),
        "post-retire org {org_id}"
      );
    }
    let leaf = store
      .read_org_space(pg, org, budget, &abort)
      .await?
      .ok_or("leaf org")?;
    assert_eq!(leaf.db_cnt, 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn normalize_quota_policies_filters_zero_dedups_latest_and_sorts_ascending() {
  let normalized = normalize_quota_policies(&[
    (30, 3_000),
    (0, 9_999),
    (10, 1_000),
    (30, 4_500),
    (20, 0),
    (0, 0),
    (10, 2_000),
  ]);
  assert_eq!(
    normalized,
    vec![
      TenantQuotaPolicy {
        tenant_id: OrgId::new(10),
        hard_byte_limit: 2_000,
      },
      TenantQuotaPolicy {
        tenant_id: OrgId::new(20),
        hard_byte_limit: 0,
      },
      TenantQuotaPolicy {
        tenant_id: OrgId::new(30),
        hard_byte_limit: 4_500,
      },
    ]
  );
  assert!(normalize_quota_policies(&[]).is_empty());
  assert!(normalize_quota_policies(&[(0, 1), (0, 2)]).is_empty());
}
