//! Regression coverage for sealed-hour fold boundaries on management reads.

use std::{error, result::Result as StdResult};

use anydb_base::{EngineKind, OrgId, RawUsageDelta, TimeoutBudget, UserId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_usage::{
  RawUsageKey, Result, TiKvUsageStore, UsageCtx, UsageRow, UsageStore, UsageTarget,
  encode_raw_delta, month_end_hour, month_of_hour, month_start_hour, raw_hour_range,
  raw_hourly_key,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

type TestResult = StdResult<(), Box<dyn error::Error>>;

const TARGET: UsageTarget = UsageTarget::Engine(EngineKind::Pg);

fn empty_budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn test_abort() -> (AbortSource, AbortToken) {
  let source = AbortSource::new();
  let token = source.token();
  (source, token)
}

async fn open_store() -> Result<(MockCluster, TiKvUsageStore<MockTiKvClient>)> {
  let cluster = MockCluster::new();
  cluster.add_keyspace("anydb_pg");
  let sys = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
  let engine = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb_pg")?);
  Ok((
    cluster,
    TiKvUsageStore::new(sys).with_engine(EngineKind::Pg, engine),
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

fn raw_row(
  hour: u64,
  node_id: u64,
  org: u64,
  db: u64,
  user: u64,
  delta: RawUsageDelta,
) -> UsageRow {
  let key = raw_hourly_key(&RawUsageKey {
    hour,
    org_id: org,
    db_id: db,
    user_id: user,
    node_id,
    boot_epoch: 1,
  });
  UsageRow::from_parts(TARGET, key.as_slice(), &encode_raw_delta(delta))
}

#[test]
fn management_boundary_keeps_current_hour_and_late_writes_accrue() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let (_source, abort) = test_abort();
    let budget = empty_budget();
    let org = OrgId::new(1);
    let db = 2_u64;
    let user = UserId::new(3);
    let hour = 100_u64;
    let month = month_of_hour(hour);

    store
      .write_target(
        TARGET,
        &[raw_row(
          hour,
          1,
          org.get(),
          db,
          user.get(),
          RawUsageDelta::new(10, 20, 1_000).with_io_byte(300, 400),
        )],
        budget,
        &abort,
      )
      .await?;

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
        .scan_range(TARGET, &raw_hour_range(hour, hour + 1), budget, &abort)
        .await?;
      assert_eq!(raw_li.len(), 1);
    }

    // A worker appends more usage to the same in-flight hour after the reads.
    store
      .write_target(
        TARGET,
        &[raw_row(
          hour,
          2,
          org.get(),
          db,
          user.get(),
          RawUsageDelta::new(5, 6, 500).with_io_byte(7, 8),
        )],
        budget,
        &abort,
      )
      .await?;

    // Once the hour becomes sealable both writes fold into the integral.
    assert_eq!(
      store
        .fold_sealed_hours([TARGET], hour + 1, budget, &abort)
        .await?,
      2
    );
    assert!(
      store
        .scan_range(TARGET, &raw_hour_range(hour, hour + 1), budget, &abort)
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
  })?;
  Ok(())
}

#[test]
fn management_reads_preserve_cross_month_seal_boundary() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = open_store().await?;
    let (_source, abort) = test_abort();
    let budget = empty_budget();
    let org = OrgId::new(30);
    let db = 40_u64;
    let user = UserId::new(50);
    let jan_last = month_end_hour(202601) - 1;
    let feb_hour = month_start_hour(202602) + 10;

    store
      .write_target(
        TARGET,
        &[raw_row(
          jan_last,
          1,
          org.get(),
          db,
          user.get(),
          RawUsageDelta::new(0, 0, 1_000),
        )],
        budget,
        &abort,
      )
      .await?;
    // The management read at the grace boundary leaves January's last hour
    // unsealed until a later sealed fold covers it.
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
      1
    );
    let jan_before = store
      .read_org_month(usage_ctx(org, budget, &abort), 202601, feb_hour)
      .await?
      .ok_or("january summary")?;
    assert_eq!(jan_before.settled_byte_hour, 1_000);

    store
      .write_target(
        TARGET,
        &[raw_row(
          feb_hour,
          1,
          org.get(),
          db,
          user.get(),
          RawUsageDelta::new(0, 0, 1_000),
        )],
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
      1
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
  })?;
  Ok(())
}
