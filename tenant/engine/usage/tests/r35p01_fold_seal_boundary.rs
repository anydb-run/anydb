//! Integration regression covering R03 sealed-hour folding vs unsealed live reads.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{error, result::Result as StdResult};

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, TimeoutBudget, UserId};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_rel_sys::USAGE_DELTA_SCHEMA;
use anydb_spi_type::EngineId;
use anydb_usage::{
  KvUsageStore, Result, SUBJECT_DB, SUBJECT_USER, UsageCtx, UsageRow, UsageStore, UsageTarget,
  delta_to_usage_row, encode_usage_delta_row, month_end_hour, month_of_hour, month_start_hour,
  tenant_table_range, usage_delta_key,
};
use hio_sync::{AbortSource, AbortToken};

type TestResult = StdResult<(), Box<dyn error::Error>>;

const TARGET: UsageTarget = UsageTarget::Engine(EngineId::PG);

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

async fn open_store() -> Result<(MockKvCluster, KvUsageStore<ScopedMemKvStore>)> {
  let cluster = MockKvCluster::new();
  let sys = cluster.scoped_by_name("anydb")?;
  let engine = cluster.scoped_by_name("anydb_pg")?;
  Ok((
    cluster,
    KvUsageStore::new(sys).with_engine(EngineId::PG, engine),
  ))
}

fn usage_ctx<'a>(org_id: OrgId, budget: TimeoutBudget, abort: &'a AbortToken) -> UsageCtx<'a> {
  UsageCtx {
    target: TARGET,
    org_id,
    budget,
    abort,
  }
}

fn raw_row(hour: u64, org: u64, db: u64, user: u64, delta: RawUsageDelta) -> Vec<UsageRow> {
  let engine = EngineId::PG;
  let db_row = delta_to_usage_row(org, SUBJECT_DB, db, engine, hour, delta);
  let user_row = delta_to_usage_row(org, SUBJECT_USER, user, engine, hour, delta);
  vec![
    UsageRow {
      target: TARGET,
      key: usage_delta_key(org, SUBJECT_DB, db, engine.get(), hour),
      value: encode_usage_delta_row(&db_row).expect("valid db delta row"),
    },
    UsageRow {
      target: TARGET,
      key: usage_delta_key(org, SUBJECT_USER, user, engine.get(), hour),
      value: encode_usage_delta_row(&user_row).expect("valid user delta row"),
    },
  ]
}

#[test]
fn management_boundary_keeps_current_hour_and_late_writes_accrue() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let (_source, abort) = test_abort();
    let budget = empty_budget();
    let org = OrgId::new(10);
    let db = 20_u64;
    let user = UserId::new(30);
    let hour = 100_u64;
    let month = month_of_hour(hour);
    let delta_range = tenant_table_range(org.get(), &USAGE_DELTA_SCHEMA);

    store
      .register_db_owner(
        usage_ctx(org, budget, &abort),
        DatabaseId::new(db),
        user,
        hour,
      )
      .await?;

    // Worker reports first write inside the still-open `hour`.
    let first = raw_row(
      hour,
      org.get(),
      db,
      user.get(),
      RawUsageDelta::new(10, 20, 1_000).with_io_byte(300, 400),
    );
    store.write_target(TARGET, &first, budget, &abort).await?;

    // Repeated management-style folds only cover sealed hours before `hour`,
    // so the in-flight hour raw row and its pending summary stay untouched.
    for _ in 0..3 {
      assert_eq!(
        store
          .fold_sealed_hours([TARGET], hour, budget, &abort)
          .await?,
        0
      );
      assert!(
        store
          .read_org_month(usage_ctx(org, budget, &abort), month, hour)
          .await?
          .is_none()
      );
      let raw_li = store
        .scan_range(TARGET, &delta_range, budget, &abort)
        .await?;
      assert_eq!(raw_li.len(), 2);
    }

    // Worker writes an updated snapshot into a distinct DB + user row inside the same open hour.
    let second = raw_row(
      hour,
      org.get(),
      db + 1,
      user.get() + 1,
      RawUsageDelta::new(5, 6, 500).with_io_byte(7, 8),
    );
    store
      .register_db_owner(
        usage_ctx(org, budget, &abort),
        DatabaseId::new(db + 1),
        UserId::new(user.get() + 1),
        hour,
      )
      .await?;
    store.write_target(TARGET, &second, budget, &abort).await?;

    // Once the hour becomes sealable both rows fold into the integral.
    assert_eq!(
      store
        .fold_sealed_hours([TARGET], hour + 1, budget, &abort)
        .await?,
      4
    );
    assert!(
      store
        .scan_range(TARGET, &delta_range, budget, &abort)
        .await?
        .is_empty()
    );
    let sealed = store
      .read_org_month(usage_ctx(org, budget, &abort), month, hour + 1)
      .await?
      .ok_or("sealed org month summary")?;
    assert_eq!(sealed.settled_until_hour, hour + 1);
    assert_eq!(sealed.read_row_cnt, 15);
    assert_eq!(sealed.write_row_cnt, 26);
    assert_eq!(sealed.read_byte, 307);
    assert_eq!(sealed.write_byte, 408);
    assert_eq!(sealed.settled_byte_hour, 1_500);

    // Read-side pending accrual beyond the sealed hour is never persisted.
    let pending = store
      .read_org_month(usage_ctx(org, budget, &abort), month, hour + 5)
      .await?
      .ok_or("pending org month summary")?;
    assert_eq!(pending.settled_until_hour, hour + 5);
    assert_eq!(pending.settled_byte_hour, 1_500 * 5);
    let reread = store
      .read_org_month(usage_ctx(org, budget, &abort), month, hour + 1)
      .await?
      .ok_or("reread org month summary")?;
    assert_eq!(reread.settled_until_hour, hour + 1);
    assert_eq!(reread.settled_byte_hour, 1_500);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn management_reads_preserve_cross_month_seal_boundary() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let (_source, abort) = test_abort();
    let budget = empty_budget();
    let org = OrgId::new(30);
    let db = 40_u64;
    let user = UserId::new(50);
    let jan_last = month_end_hour(202601) - 1;
    let feb_hour = month_start_hour(202602) + 10;

    store
      .register_db_owner(
        usage_ctx(org, budget, &abort),
        DatabaseId::new(db),
        user,
        jan_last,
      )
      .await?;

    store
      .write_target(
        TARGET,
        &raw_row(
          jan_last,
          org.get(),
          db,
          user.get(),
          RawUsageDelta::new(0, 0, 1_000),
        ),
        budget,
        &abort,
      )
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([TARGET], jan_last, budget, &abort)
        .await?,
      0
    );
    assert_eq!(
      store
        .fold_sealed_hours([TARGET], jan_last + 1, budget, &abort)
        .await?,
      2
    );
    let jan_before = store
      .read_org_month(usage_ctx(org, budget, &abort), 202601, feb_hour)
      .await?
      .ok_or("january summary")?;
    assert_eq!(jan_before.settled_byte_hour, 1_000);

    store
      .write_target(
        TARGET,
        &raw_row(
          feb_hour,
          org.get(),
          db,
          user.get(),
          RawUsageDelta::new(0, 0, 1_000),
        ),
        budget,
        &abort,
      )
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([TARGET], feb_hour, budget, &abort)
        .await?,
      0
    );
    assert!(
      store
        .read_org_month(usage_ctx(org, budget, &abort), 202602, feb_hour)
        .await?
        .is_none()
    );
    assert_eq!(
      store
        .fold_sealed_hours([TARGET], feb_hour + 1, budget, &abort)
        .await?,
      2
    );
    let jan_after = store
      .read_org_month(usage_ctx(org, budget, &abort), 202601, feb_hour + 1)
      .await?
      .ok_or("january summary after february")?;
    let feb = store
      .read_org_month(usage_ctx(org, budget, &abort), 202602, feb_hour + 1)
      .await?
      .ok_or("february summary")?;
    assert_eq!(jan_after.settled_byte_hour, 1_000);
    assert_eq!(feb.settled_byte_hour, 1_000 * 10 + 2_000);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
