//! Confirmed storage checkpoints and bounded retention of production ledgers.

#[path = "support/clock_client.rs"]
mod clock_client;

use anydb_base::{DatabaseId, EngineKind, OrgId, TimeoutBudget, UserId};
use anydb_kv_mock::MockCluster;
use anydb_tuple::KeyBuf;
use anydb_usage::{
  HOUR_MS, Result, SYS_USAGE_CPU_HOURLY, SYS_USAGE_STORAGE_HOURLY, StorageObject,
  StorageTransition, TiKvUsageStore, UsageOwner, UsageRow, UsageStore, UsageTarget,
  active_bucket_key, channel_pair, table_range,
};
use clock_client::{ClockClient, clock_hour};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

const ORG: u64 = 5;
const DB: u64 = 6;

fn client(cluster: &MockCluster, name: &str) -> ClockClient {
  if cluster.codec(name).is_err() {
    cluster.add_keyspace(name);
  }
  let codec = cluster.codec(name).expect("keyspace codec");
  ClockClient::new(cluster.clone(), codec)
}

fn store(cluster: &MockCluster) -> TiKvUsageStore<ClockClient> {
  TiKvUsageStore::new(client(cluster, "anydb_sys"))
    .with_engine(EngineKind::Pg, client(cluster, "anydb_pg"))
}

fn owner() -> UsageOwner {
  UsageOwner {
    org_id: OrgId::new(ORG),
    engine: EngineKind::Pg,
    db_id: DatabaseId::new(DB),
    user_id: Some(UserId::new(1)),
  }
}

fn grow(owner: UsageOwner, hour: u64, before: u64, after: u64) -> StorageTransition {
  StorageTransition {
    at_ms: hour * HOUR_MS,
    before: (before != 0).then_some(StorageObject {
      owner,
      byte: before,
    }),
    after: (after != 0).then_some(StorageObject { owner, byte: after }),
  }
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  (TimeoutBudget::empty(), AbortSource::new().token())
}

async fn seed_active(store: &TiKvUsageStore<ClockClient>, bucket: u64) -> Result<()> {
  let (budget, abort) = budget_and_abort();
  store
    .write_target(
      UsageTarget::Sys,
      &[UsageRow {
        target: UsageTarget::Sys,
        key: active_bucket_key(ORG, bucket),
        value: KeyBuf::new(),
      }],
      budget,
      &abort,
    )
    .await
}

fn key_hour(key: &[u8], table: i64) -> u64 {
  let offset = if table == SYS_USAGE_CPU_HOURLY {
    key.len() - 32
  } else {
    key.len() - 24
  };
  u64::from_be_bytes(
    key[offset..offset + 8]
      .try_into()
      .expect("eight hour bytes"),
  )
}

async fn ledger_hour_li(store: &TiKvUsageStore<ClockClient>, table: i64) -> Result<Vec<u64>> {
  let (budget, abort) = budget_and_abort();
  let mut hour_li: Vec<u64> = store
    .scan_range(
      UsageTarget::Engine(EngineKind::Pg),
      &table_range(table),
      budget,
      &abort,
    )
    .await?
    .iter()
    .map(|row| key_hour(&row.key, table))
    .collect();
  hour_li.sort_unstable();
  Ok(hour_li)
}

#[test]
fn r9k12b_checkpoint_skips_expired_rows_and_keeps_query_equal() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster);
    let (budget, abort) = budget_and_abort();
    let owner = owner();
    clock_hour(0);
    let (_tx, rx) = channel_pair(16);
    let mut collector = rx.into_billing_collector(1);
    let mut prev = 0_u64;
    for hour in 0..6 {
      let next = prev + 100;
      collector.storage.record(grow(owner, hour, prev, next))?;
      prev = next;
    }
    clock_hour(6);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;

    let before_report = store.storage_report(owner, 5, 6, budget, &abort).await?;
    let before_opening = store.storage_opening(owner, 6, budget, &abort).await?;
    assert_eq!(before_report.usage.closing_byte, 600);

    seed_active(&store, 3).await?;
    store
      .sweep_expired([UsageTarget::Engine(EngineKind::Pg)], 0, 4, budget, &abort)
      .await?;

    assert_eq!(
      ledger_hour_li(&store, SYS_USAGE_STORAGE_HOURLY).await?,
      vec![4, 5]
    );
    let after_report = store.storage_report(owner, 5, 6, budget, &abort).await?;
    let after_opening = store.storage_opening(owner, 6, budget, &abort).await?;
    assert_eq!(after_report, before_report);
    assert_eq!(after_opening, before_opening);
    Ok(())
  })
}
