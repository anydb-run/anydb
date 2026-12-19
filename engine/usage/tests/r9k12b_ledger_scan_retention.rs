//! Confirmed storage checkpoints and bounded retention of production ledgers.

#[path = "support/clock_client.rs"]
mod clock_client;
#[path = "support/gap_seed.rs"]
mod gap_seed;

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UsageSlice, UserId};
use anydb_kv_mock::MockCluster;
use anydb_tuple::KeyBuf;
use anydb_usage::{
  FlushToken, HOUR_MS, Result, SYS_USAGE_CPU_HOURLY, SYS_USAGE_STORAGE_GAP,
  SYS_USAGE_STORAGE_HOURLY, StorageGapKind, StorageObject, StorageTransition, TiKvUsageStore,
  UsageOwner, UsageRow, UsageStore, UsageTarget, active_bucket_key, channel_pair, table_range,
};
use clock_client::{ClockClient, clock_hour};
use gap_seed::put_gap_row;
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

async fn seed_active(store: &TiKvUsageStore<ClockClient>, bucket: u64) -> Result<()> {
  let (budget, abort) = budget_and_abort();
  let token = FlushToken {
    node_id: 9,
    boot_epoch: 3,
    seq: 1,
  };
  store
    .merge_target(
      UsageTarget::Sys,
      token,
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
fn r9k12b_checkpoint_skips_expired_rows_and_keeps_query_equal() -> Result<()> {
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
      prev = next;
    }
    collector.storage.advance(6 * HOUR_MS)?;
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

    // Expired hours are reclaimed after the checkpoint at hour four.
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

#[test]
fn r9k12b_retention_stops_at_confirmed_hour_and_keeps_unconfirmed_ledger() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let pg = client(&cluster, "anydb_pg");
    let store =
      TiKvUsageStore::new(client(&cluster, "anydb_sys")).with_engine(EngineKind::Pg, pg.clone());
    let (budget, abort) = budget_and_abort();
    let owner = owner();
    clock_hour(0);
    let (_tx, rx) = channel_pair(16);
    let mut first = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    let mut prev = 0_u64;
    for hour in 0..6 {
      let next = prev + 100;
      first.storage.record(grow(owner, hour, prev, next))?;
      first.ingest(slice(hour, 10));
      prev = next;
    }
    first.storage.advance(6 * HOUR_MS)?;
    clock_hour(6);
    first.flush_metered(&store, budget, &abort, |_| {}).await?;

    // Node two writes hour six without advancing the confirmed watermark.
    let (_tx2, rx2) = channel_pair(16);
    let mut second = rx2.into_metered(
      store
        .register_writer(EngineKind::Pg, 2, budget, &abort)
        .await?,
    );
    second.storage.record(grow(owner, 6, 600, 700))?;
    second
      .storage
      .record_gap(owner, 6, StorageGapKind::Replay)?;
    second.storage.advance(7 * HOUR_MS)?;
    second.ingest(slice(6, 10));
    second.flush_metered(&store, budget, &abort, |_| {}).await?;
    put_gap_row(&pg, owner, 1, 1).await;

    let before = store.storage_report(owner, 6, 7, budget, &abort).await?;
    let before_opening = store.storage_opening(owner, 6, budget, &abort).await?;
    seed_active(&store, 9).await?;
    store
      .sweep_expired([UsageTarget::Engine(EngineKind::Pg)], 0, 10, budget, &abort)
      .await?;

    // The sweep requested hour ten but confirmation stopped at hour six.
    // An unresolved gap before the cutoff blocks the storage checkpoint and
    // keeps that holder's expired storage ledger and gap rows, while CPU
    // retention still stops at the confirmed hour.
    assert_eq!(
      ledger_hour_li(&store, SYS_USAGE_STORAGE_HOURLY).await?,
      vec![0, 1, 2, 3, 4, 5, 6]
    );
    assert_eq!(ledger_hour_li(&store, SYS_USAGE_CPU_HOURLY).await?, vec![6]);
    assert_eq!(
      ledger_hour_li(&store, SYS_USAGE_STORAGE_GAP).await?,
      vec![1, 6]
    );
    let after = store.storage_report(owner, 6, 7, budget, &abort).await?;
    let after_opening = store.storage_opening(owner, 6, budget, &abort).await?;
    assert_eq!(after.usage, before.usage);
    assert_eq!(after.opening_byte, before.opening_byte);
    assert_eq!(after_opening, before_opening);
    Ok(())
  })
}
