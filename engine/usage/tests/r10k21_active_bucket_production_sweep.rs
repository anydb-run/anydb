//! Production billing-only flushes maintain the active-org index and sweep
//! expired ledger rows after writing a durable storage checkpoint.

#[path = "support/clock_client.rs"]
mod clock_client;

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UsageSlice, UserId};
use anydb_kv_mock::MockCluster;
use anydb_usage::{
  HOUR_MS, Result, SYS_USAGE_CPU_HOURLY, SYS_USAGE_STORAGE_HOURLY, StorageObject,
  StorageTransition, TiKvUsageStore, UsageOwner, UsageStore, UsageTarget, channel_pair, table_range,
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

fn slice(hour: u64, cpu_ns: u64) -> UsageSlice {
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    1,
    OrgId::new(ORG),
    DatabaseId::new(DB),
    RoleId::new(7),
  );
  slice.user_id = 1;
  slice.cpu_ns = cpu_ns;
  slice.window_start_ms = hour.saturating_mul(HOUR_MS);
  slice
}

fn grow(owner: UsageOwner, hour: u64, before: u64, after: u64) -> StorageTransition {
  StorageTransition {
    at_ms: hour.saturating_mul(HOUR_MS) + 500,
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

fn key_hour(key: &[u8], table: i64) -> u64 {
  let offset = if table == SYS_USAGE_CPU_HOURLY {
    key.len() - 16
  } else {
    key.len() - 8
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
fn billing_only_flush_indexes_active_orgs_and_sweep_checkpoints() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster);
    let (budget, abort) = budget_and_abort();
    let owner = owner();
    clock_hour(0);
    let (_tx, rx) = channel_pair(16);
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    let mut prev = 0_u64;
    for hour in 0..6 {
      let next = prev + 100;
      collector.storage.record(grow(owner, hour, prev, next))?;
      collector.ingest(slice(hour, 10));
      prev = next;
    }
    collector.storage.advance(6 * HOUR_MS)?;
    clock_hour(6);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;

    // The production billing-only flush is the sole writer of the index.
    assert_eq!(
      store.active_org_li(0, 6, budget, &abort).await?,
      vec![(ORG, 0), (ORG, 1), (ORG, 2), (ORG, 3), (ORG, 4), (ORG, 5)]
    );
    assert_eq!(ledger_hour_li(&store, SYS_USAGE_CPU_HOURLY).await?, vec![
      0, 1, 2, 3, 4, 5
    ]);

    let before_report = store.storage_report(owner, 4, 6, budget, &abort).await?;
    store
      .sweep_expired(
        [UsageTarget::Sys, UsageTarget::Engine(EngineKind::Pg)],
        0,
        4,
        budget,
        &abort,
      )
      .await?;

    // Hour four is a durable checkpoint; expired ledger rows and markers are gone.
    let opening = store.storage_opening(owner, 4, budget, &abort).await?;
    assert_eq!(opening.opening_byte, 400);
    assert_eq!(opening.confirmed_until_hour, 6);
    assert_eq!(ledger_hour_li(&store, SYS_USAGE_CPU_HOURLY).await?, vec![
      4, 5
    ]);
    assert_eq!(
      ledger_hour_li(&store, SYS_USAGE_STORAGE_HOURLY).await?,
      vec![4, 5]
    );
    assert_eq!(
      store.active_org_li(0, 6, budget, &abort).await?,
      vec![(ORG, 4), (ORG, 5)]
    );
    let after_report = store.storage_report(owner, 4, 6, budget, &abort).await?;
    assert_eq!(after_report, before_report);
    Ok(())
  })
}
