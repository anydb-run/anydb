//! S11 tenant integration tests: S3/KV reconciliation, bucket incarnations and effective space.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{error, result::Result as StdResult};

use anydb_base::{DatabaseId, MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_rel_sys::{TenantRow, TenantRowKey, USAGE_ROLLUP_SCHEMA, UsageRollupRow};
use anydb_spi_kv::{KvResult, KvStore, KvTxn, ShardFence};
use anydb_spi_rel::{RelKey, RelRow, RowBuilder, RowKeyAad};
use anydb_spi_type::{EngineId, KeyspaceId};
use anydb_usage::{
  BottommostStockEntry, BottommostStockReport, BucketIncarnationReport, GRANULARITY_LIFETIME,
  KvUsageStore, Result, SUBJECT_DB, UsageCtx, UsageRow, UsageStore, UsageTarget,
  decode_usage_rollup_row, delta_to_usage_row, encode_usage_delta_row, encode_usage_meta_delta_row,
  meta_delta_to_row, tenant_table_range, usage_delta_key, usage_meta_delta_key, usage_rollup_key,
};
use hio_sync::{AbortSource, AbortToken};

#[path = "s11_reconcile_test/regression.rs"]
mod regression;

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
  let s3 = cluster.scoped_by_name("anydb_s3")?;
  let store = KvUsageStore::new(sys.clone()).with_engine(EngineId::S3, s3);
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

async fn read_raw_rollup(
  store: &KvUsageStore<ScopedMemKvStore>,
  target: UsageTarget,
  org: u64,
  subject: (u8, u64),
  engine: EngineId,
  abort: &AbortToken,
) -> Result<Option<UsageRollupRow>> {
  let (subject_kind, subject_id) = subject;
  let key = usage_rollup_key(
    org,
    subject_kind,
    subject_id,
    engine.get(),
    GRANULARITY_LIFETIME,
    0,
  );
  let rows = store
    .scan_range(
      target,
      &tenant_table_range(org, &USAGE_ROLLUP_SCHEMA),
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

struct UsageDeltaInput {
  target: UsageTarget,
  hour: u64,
  org: u64,
  subject_kind: u8,
  subject_id: u64,
  engine: EngineId,
  delta: RawUsageDelta,
  sealed: bool,
}

fn usage_delta_row(input: UsageDeltaInput) -> UsageRow {
  let UsageDeltaInput {
    target,
    hour,
    org,
    subject_kind,
    subject_id,
    engine,
    delta,
    sealed,
  } = input;
  let mut row = delta_to_usage_row(org, subject_kind, subject_id, engine, hour, delta);
  row.sealed = sealed;
  UsageRow {
    target,
    key: usage_delta_key(org, subject_kind, subject_id, engine.get(), hour),
    value: encode_usage_delta_row(&row).expect("encode delta row"),
  }
}

struct MetaDeltaInput {
  target: UsageTarget,
  hour: u64,
  org: u64,
  resource_id: u64,
  meta_byte: i64,
  obj_cnt: i64,
  sealed: bool,
}

fn meta_delta_row(input: MetaDeltaInput) -> UsageRow {
  let mut row = meta_delta_to_row(
    input.org,
    input.resource_id,
    1,
    2,
    input.hour,
    MetaUsageDelta::new(input.meta_byte, 0, 0, input.obj_cnt),
  );
  row.sealed = input.sealed;
  UsageRow {
    target: input.target,
    key: usage_meta_delta_key(input.org, input.resource_id, 1, 2, input.hour),
    value: encode_usage_meta_delta_row(&row).expect("encode meta row"),
  }
}

#[test]
fn cold_start_bottommost_materializes_stock_propagates_ancestors_and_keeps_tombstones() -> TestResult
{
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
    let entries = [BottommostStockEntry {
      db_id: 200,
      data_byte: 4_000,
      meta_byte: 1_000,
      obj_cnt: 5,
    }];
    let report = BottommostStockReport {
      job_id: 1,
      full_bottommost_coverage: true,
      as_of_hour: 50,
      entries: &entries,
      org_meta_byte: Some(300),
    };
    let outcome = store
      .reconcile_bottommost_stock(usage_ctx(s3, org, budget, &abort), report)
      .await?;
    assert!(outcome.applied);
    assert_eq!(outcome.adjusted_db_cnt, 1);
    assert_eq!(outcome.data_byte_delta, 4_000);
    assert_eq!(outcome.meta_byte_delta, 1_300);
    assert_eq!(outcome.obj_cnt_delta, 5);

    let db = store
      .read_db_summary(s3, org, DatabaseId::new(200), budget, &abort)
      .await?
      .ok_or("materialized cold s3 db")?;
    assert_eq!(
      (db.data_byte, db.meta_byte, db.obj_cnt, db.as_of_hour),
      (4_000, 1_000, 5, 50)
    );
    for org_id in [20_u64, 10, 1] {
      let space = store
        .read_org_space(s3, OrgId::new(org_id), budget, &abort)
        .await?
        .ok_or("propagated org space")?;
      assert_eq!(
        (
          space.data_byte,
          space.meta_byte,
          space.org_meta_byte,
          space.obj_cnt
        ),
        (4_000, 1_000, 300, 5),
        "org {org_id}"
      );
    }

    store
      .retire_db_summary(usage_ctx(s3, org, budget, &abort), DatabaseId::new(200), 60)
      .await?;
    let tombstone = read_raw_rollup(&store, s3, 20, (SUBJECT_DB, 200), EngineId::S3, &abort)
      .await?
      .ok_or("retired tombstone")?;
    assert_ne!(tombstone.out_byte, u64::MAX);
    assert_eq!((tombstone.byte_cnt, tombstone.obj_cnt), (0, 0));

    let replay_entries = [BottommostStockEntry {
      db_id: 200,
      data_byte: 9_999,
      meta_byte: 999,
      obj_cnt: 99,
    }];
    let replay = BottommostStockReport {
      job_id: 2,
      full_bottommost_coverage: true,
      as_of_hour: 70,
      entries: &replay_entries,
      org_meta_byte: None,
    };
    let replay_outcome = store
      .reconcile_bottommost_stock(usage_ctx(s3, org, budget, &abort), replay)
      .await?;
    assert!(replay_outcome.applied);
    assert_eq!(replay_outcome.adjusted_db_cnt, 0);
    assert_eq!(
      (
        replay_outcome.data_byte_delta,
        replay_outcome.meta_byte_delta,
        replay_outcome.obj_cnt_delta
      ),
      (0, 0, 0)
    );
    assert!(
      store
        .read_db_summary(s3, org, DatabaseId::new(200), budget, &abort)
        .await?
        .is_none()
    );
    for org_id in [20_u64, 10, 1] {
      let space = store
        .read_org_space(s3, OrgId::new(org_id), budget, &abort)
        .await?
        .ok_or("org space after tombstone replay")?;
      assert_eq!(
        (
          space.data_byte,
          space.meta_byte,
          space.org_meta_byte,
          space.obj_cnt
        ),
        (0, 0, 300, 0),
        "org {org_id} after tombstone replay"
      );
    }
    let preserved = read_raw_rollup(&store, s3, 20, (SUBJECT_DB, 200), EngineId::S3, &abort)
      .await?
      .ok_or("preserved tombstone")?;
    assert_ne!(preserved.out_byte, u64::MAX);
    assert_eq!((preserved.byte_cnt, preserved.obj_cnt), (0, 0));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn bucket_incarnation_isolates_recreate_and_stale_operations() -> TestResult {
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
        (2, 0, 0, &[2]),
        (30, 2, 1, &[2, 30]),
      ],
      1,
    )
    .await?;
    let s3 = UsageTarget::Engine(EngineId::S3);
    let org_a = OrgId::new(20);
    let org_b = OrgId::new(30);

    let b_report = BucketIncarnationReport {
      bucket_id: DatabaseId::new(300),
      incarnation: 1,
      as_of_hour: 50,
      data_byte: 777,
      meta_byte: 77,
      obj_cnt: 7,
    };
    let b_outcome = store
      .reconcile_bucket_incarnation(usage_ctx(s3, org_b, budget, &abort), b_report)
      .await?;
    assert!(b_outcome.applied);
    assert_eq!(
      (
        b_outcome.data_byte_delta,
        b_outcome.meta_byte_delta,
        b_outcome.obj_cnt_delta
      ),
      (777, 77, 7)
    );

    let inc1 = BucketIncarnationReport {
      bucket_id: DatabaseId::new(200),
      incarnation: 1,
      as_of_hour: 50,
      data_byte: 1_000,
      meta_byte: 100,
      obj_cnt: 2,
    };
    let outcome = store
      .reconcile_bucket_incarnation(usage_ctx(s3, org_a, budget, &abort), inc1)
      .await?;
    assert!(outcome.applied);
    assert!(!outcome.stale_incarnation);
    assert!(!outcome.retired);
    assert_eq!(
      (
        outcome.data_byte_delta,
        outcome.meta_byte_delta,
        outcome.obj_cnt_delta
      ),
      (1_000, 100, 2)
    );
    let db = store
      .read_db_summary(s3, org_a, DatabaseId::new(200), budget, &abort)
      .await?
      .ok_or("incarnation 1 db")?;
    assert_eq!((db.data_byte, db.meta_byte, db.obj_cnt), (1_000, 100, 2));
    assert_eq!(
      store
        .read_org_space(s3, org_a, budget, &abort)
        .await?
        .ok_or("org a")?
        .data_byte,
      1_000
    );
    assert_eq!(
      store
        .read_org_space(s3, OrgId::new(10), budget, &abort)
        .await?
        .ok_or("l1")?
        .data_byte,
      1_000
    );
    assert_eq!(
      store
        .read_org_space(s3, OrgId::new(1), budget, &abort)
        .await?
        .ok_or("root a")?
        .data_byte,
      1_000
    );
    for org_id in [30_u64, 2] {
      let space = store
        .read_org_space(s3, OrgId::new(org_id), budget, &abort)
        .await?
        .ok_or("org b")?;
      assert_eq!(
        (space.data_byte, space.meta_byte, space.obj_cnt),
        (777, 77, 7),
        "org {org_id} before account a changes"
      );
    }

    assert!(
      store
        .retire_bucket_incarnation(
          usage_ctx(s3, org_a, budget, &abort),
          DatabaseId::new(200),
          1,
          60
        )
        .await?
    );
    assert!(
      store
        .read_db_summary(s3, org_a, DatabaseId::new(200), budget, &abort)
        .await?
        .is_none()
    );
    for org_id in [20_u64, 10, 1] {
      let space = store
        .read_org_space(s3, OrgId::new(org_id), budget, &abort)
        .await?
        .ok_or("org a retired")?;
      assert_eq!(
        (space.data_byte, space.meta_byte, space.obj_cnt),
        (0, 0, 0),
        "org {org_id} after retire"
      );
    }

    let inc2 = BucketIncarnationReport {
      bucket_id: DatabaseId::new(200),
      incarnation: 2,
      as_of_hour: 70,
      data_byte: 500,
      meta_byte: 50,
      obj_cnt: 1,
    };
    let recreated = store
      .reconcile_bucket_incarnation(usage_ctx(s3, org_a, budget, &abort), inc2)
      .await?;
    assert!(recreated.applied);
    assert!(!recreated.stale_incarnation);
    assert!(!recreated.retired);
    assert_eq!(
      (
        recreated.data_byte_delta,
        recreated.meta_byte_delta,
        recreated.obj_cnt_delta
      ),
      (500, 50, 1)
    );
    let db2 = store
      .read_db_summary(s3, org_a, DatabaseId::new(200), budget, &abort)
      .await?
      .ok_or("incarnation 2 db")?;
    assert_eq!(
      (db2.data_byte, db2.meta_byte, db2.obj_cnt, db2.as_of_hour),
      (500, 50, 1, 70)
    );

    let stale_inc1 = BucketIncarnationReport {
      bucket_id: DatabaseId::new(200),
      incarnation: 1,
      as_of_hour: 80,
      data_byte: 9_999,
      meta_byte: 999,
      obj_cnt: 99,
    };
    let stale = store
      .reconcile_bucket_incarnation(usage_ctx(s3, org_a, budget, &abort), stale_inc1)
      .await?;
    assert!(!stale.applied);
    assert!(stale.stale_incarnation);
    assert!(!stale.retired);
    assert_eq!(
      (
        stale.data_byte_delta,
        stale.meta_byte_delta,
        stale.obj_cnt_delta
      ),
      (0, 0, 0)
    );
    assert!(
      !store
        .retire_bucket_incarnation(
          usage_ctx(s3, org_a, budget, &abort),
          DatabaseId::new(200),
          1,
          90
        )
        .await?
    );
    let db2_after = store
      .read_db_summary(s3, org_a, DatabaseId::new(200), budget, &abort)
      .await?
      .ok_or("incarnation 2 db after stale")?;
    assert_eq!(
      (db2_after.data_byte, db2_after.meta_byte, db2_after.obj_cnt),
      (500, 50, 1)
    );
    for org_id in [20_u64, 10, 1] {
      let space = store
        .read_org_space(s3, OrgId::new(org_id), budget, &abort)
        .await?
        .ok_or("org a after stale")?;
      assert_eq!(
        (space.data_byte, space.meta_byte, space.obj_cnt),
        (500, 50, 1),
        "org {org_id} after stale rejection"
      );
    }
    for org_id in [30_u64, 2] {
      let space = store
        .read_org_space(s3, OrgId::new(org_id), budget, &abort)
        .await?
        .ok_or("org b after account a stale")?;
      assert_eq!(
        (space.data_byte, space.meta_byte, space.obj_cnt),
        (777, 77, 7),
        "org {org_id} must not be corrupted by account a"
      );
    }

    assert!(
      store
        .retire_bucket_incarnation(
          usage_ctx(s3, org_b, budget, &abort),
          DatabaseId::new(300),
          1,
          60
        )
        .await?
    );
    let retired_skip = store
      .reconcile_bucket_incarnation(
        usage_ctx(s3, org_b, budget, &abort),
        BucketIncarnationReport {
          bucket_id: DatabaseId::new(300),
          incarnation: 1,
          as_of_hour: 70,
          data_byte: 1_234,
          meta_byte: 12,
          obj_cnt: 3,
        },
      )
      .await?;
    assert!(!retired_skip.applied);
    assert!(retired_skip.retired);
    assert!(!retired_skip.stale_incarnation);
    for org_id in [30_u64, 2] {
      let space = store
        .read_org_space(s3, OrgId::new(org_id), budget, &abort)
        .await?
        .ok_or("org b after retire")?;
      assert_eq!(
        (space.data_byte, space.meta_byte, space.obj_cnt),
        (0, 0, 0),
        "org {org_id} after retire"
      );
    }
    assert_eq!(
      store
        .read_org_space(s3, org_a, budget, &abort)
        .await?
        .ok_or("org a final")?
        .data_byte,
      500
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn effective_org_space_combines_materialized_and_unsealed_deltas() -> TestResult {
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
    let base = BucketIncarnationReport {
      bucket_id: DatabaseId::new(200),
      incarnation: 1,
      as_of_hour: 70,
      data_byte: 500,
      meta_byte: 50,
      obj_cnt: 1,
    };
    assert!(
      store
        .reconcile_bucket_incarnation(usage_ctx(s3, org, budget, &abort), base)
        .await?
        .applied
    );

    let rows = vec![
      usage_delta_row(UsageDeltaInput {
        target: s3,
        hour: 70,
        org: 20,
        subject_kind: SUBJECT_DB,
        subject_id: 200,
        engine: EngineId::S3,
        delta: RawUsageDelta::new(0, 0, 300),
        sealed: false,
      }),
      usage_delta_row(UsageDeltaInput {
        target: s3,
        hour: 69,
        org: 20,
        subject_kind: SUBJECT_DB,
        subject_id: 200,
        engine: EngineId::S3,
        delta: RawUsageDelta::new(0, 0, 999),
        sealed: false,
      }),
      usage_delta_row(UsageDeltaInput {
        target: s3,
        hour: 75,
        org: 20,
        subject_kind: SUBJECT_DB,
        subject_id: 200,
        engine: EngineId::S3,
        delta: RawUsageDelta::new(0, 0, 888),
        sealed: true,
      }),
      usage_delta_row(UsageDeltaInput {
        target: s3,
        hour: 75,
        org: 20,
        subject_kind: SUBJECT_DB,
        subject_id: 200,
        engine: EngineId::PG,
        delta: RawUsageDelta::new(0, 0, 777),
        sealed: false,
      }),
      meta_delta_row(MetaDeltaInput {
        target: s3,
        hour: 70,
        org: 20,
        resource_id: 200,
        meta_byte: 40,
        obj_cnt: 3,
        sealed: false,
      }),
      meta_delta_row(MetaDeltaInput {
        target: s3,
        hour: 70,
        org: 20,
        resource_id: 0,
        meta_byte: 25,
        obj_cnt: 0,
        sealed: false,
      }),
      meta_delta_row(MetaDeltaInput {
        target: s3,
        hour: 69,
        org: 20,
        resource_id: 201,
        meta_byte: 500,
        obj_cnt: 9,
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
        effective.db_cnt,
        effective.table_cnt,
        effective.as_of_hour
      ),
      (800, 90, 25, 4, 0, 0, 70)
    );
    let materialized = store
      .read_org_space(s3, org, budget, &abort)
      .await?
      .ok_or("materialized org")?;
    assert_eq!(
      (
        materialized.data_byte,
        materialized.meta_byte,
        materialized.org_meta_byte,
        materialized.obj_cnt
      ),
      (500, 50, 0, 1)
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
