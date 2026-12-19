//! r10a4: idle storage checkpoints stay billed, unresolved gaps block
//! checkpoint rollover and retention, and gap scans cover the query opening.

#[path = "support/clock_client.rs"]
mod clock_client;
#[path = "support/gap_seed.rs"]
mod gap_seed;

use anydb_base::{DatabaseId, EngineKind, OrgId, TimeoutBudget, UserId};
use anydb_kv_mock::MockCluster;
use anydb_usage::{
  HOUR_MS, Result, SYS_USAGE_STORAGE_CHECKPOINT, SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY,
  StorageGap, StorageGapKind, StorageObject, StorageState, StorageTransition, TiKvUsageStore,
  UsageOwner, UsageStore, UsageTarget, channel_pair, table_range,
};
use clock_client::{ClockClient, clock_hour};
use gap_seed::put_gap_row;
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

const ORG: u64 = 5;
const DB: u64 = 6;
const USER: u64 = 1;
const GIB: u64 = 1_000_000_000;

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
    user_id: Some(UserId::new(USER)),
  }
}

fn org_owner() -> UsageOwner {
  UsageOwner {
    user_id: None,
    ..owner()
  }
}

fn create(owner: UsageOwner, at_ms: u64, byte: u64) -> StorageTransition {
  StorageTransition {
    at_ms,
    before: None,
    after: Some(StorageObject { owner, byte }),
  }
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  (TimeoutBudget::empty(), AbortSource::new().token())
}

/// Seeds a confirmed writer with an opening storage change in `hour`.
async fn seed_storage(
  store: &TiKvUsageStore<ClockClient>,
  budget: TimeoutBudget,
  abort: &AbortToken,
  hour: u64,
  byte: u64,
) -> Result<anydb_usage::UsageCollector> {
  clock_hour(hour);
  let (_tx, rx) = channel_pair(8);
  let mut collector = rx.into_metered(
    store
      .register_writer(EngineKind::Pg, 1, budget, abort)
      .await?,
  );
  collector
    .storage
    .record(create(owner(), hour * HOUR_MS, byte))?;
  Ok(collector)
}

#[test]
fn idle_holder_with_checkpoint_still_bills_after_sweep() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster);
    let (budget, abort) = budget_and_abort();
    let byte = 10 * GIB;
    let mut collector = seed_storage(&store, budget, &abort, 5, byte).await?;
    // Flushing at hour seven persists hour five and confirms up to hour seven.
    clock_hour(7);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;

    let removed = store
      .sweep_expired(
        [UsageTarget::Sys, UsageTarget::Engine(EngineKind::Pg)],
        0,
        6,
        budget,
        &abort,
      )
      .await?;
    assert_eq!(removed, 1);
    let hourly = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_STORAGE_HOURLY),
        budget,
        &abort,
      )
      .await?;
    assert!(hourly.is_empty());
    let checkpoint = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_STORAGE_CHECKPOINT),
        budget,
        &abort,
      )
      .await?;
    assert_eq!(checkpoint.len(), 1);

    // The quiet holder exists only in the checkpoint table but must still bill.
    let usage = store
      .confirmed_usage(org_owner(), 6, 7, budget, &abort)
      .await?;
    let share = usage
      .get(&Some(UserId::new(USER)))
      .expect("idle checkpoint holder returned");
    assert_eq!(share.storage.closing_byte, byte);
    assert_eq!(
      share.storage.byte_ms,
      u128::from(byte) * u128::from(HOUR_MS)
    );
    Ok(())
  })
}

#[test]
fn unresolved_gap_blocks_checkpoint_and_expired_cleanup() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster);
    let (budget, abort) = budget_and_abort();
    let mut collector = seed_storage(&store, budget, &abort, 5, GIB).await?;
    collector
      .storage
      .record_gap(owner(), 5, StorageGapKind::Rejected)?;
    clock_hour(6);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    clock_hour(7);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;

    let removed = store
      .sweep_expired(
        [UsageTarget::Sys, UsageTarget::Engine(EngineKind::Pg)],
        0,
        6,
        budget,
        &abort,
      )
      .await?;
    assert_eq!(removed, 1);
    let gap = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_STORAGE_GAP),
        budget,
        &abort,
      )
      .await?;
    assert_eq!(gap.len(), 1);
    let hourly = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_STORAGE_HOURLY),
        budget,
        &abort,
      )
      .await?;
    assert_eq!(hourly.len(), 1);
    let checkpoint = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_STORAGE_CHECKPOINT),
        budget,
        &abort,
      )
      .await?;
    assert!(checkpoint.is_empty());

    let report = store.storage_report(owner(), 5, 6, budget, &abort).await?;
    assert_eq!(report.state(6), StorageState::Missing);
    assert_eq!(report.gap_li.len(), 1);
    Ok(())
  })
}

#[test]
fn gap_scan_starts_at_begin_hour_checkpoint_not_end_hour() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let pg = client(&cluster, "anydb_pg");
    let store =
      TiKvUsageStore::new(client(&cluster, "anydb_sys")).with_engine(EngineKind::Pg, pg.clone());
    let (budget, abort) = budget_and_abort();
    let mut collector = seed_storage(&store, budget, &abort, 3, GIB).await?;
    clock_hour(9);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    // Sweep creates a confirmed checkpoint at hour four and expires hour three.
    store
      .sweep_expired(
        [UsageTarget::Sys, UsageTarget::Engine(EngineKind::Pg)],
        0,
        4,
        budget,
        &abort,
      )
      .await?;
    // Seed a historical gap earlier than the mid-window checkpoint.
    put_gap_row(&pg, owner(), 1, 1).await;
    clock_hour(10);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;

    let report = store.storage_report(owner(), 0, 4, budget, &abort).await?;
    assert_eq!(report.state(4), StorageState::Missing);
    assert_eq!(
      report.gap_li,
      vec![StorageGap {
        begin_hour: 1,
        end_hour: 2,
        kind: StorageGapKind::Rejected,
      }]
    );
    Ok(())
  })
}
