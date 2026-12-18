//! Billing hour boundaries follow the PD TSO physical clock, never a node clock.

#[path = "support/clock_client.rs"]
mod clock_client;

use anydb_base::{
  DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UsageSlice,
};
use anydb_kv_mock::MockCluster;
use anydb_usage::{
  Error, HOUR_MS, Progress, StorageObject, StorageTransition, TiKvUsageStore, UsageOwner,
  channel_pair,
};
use hio::{MockRuntime, time::try_set_wall_clock_us};
use hio_sync::{AbortSource, AbortToken};
use clock_client::{ClockClient, clock_hour};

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
    org_id: OrgId::new(5),
    engine: EngineKind::Pg,
    db_id: DatabaseId::new(6),
    user_id: None,
  }
}

fn slice(hour: u64) -> UsageSlice {
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    1,
    OrgId::new(5),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  slice.cpu_ns = 100;
  slice.window_start_ms = hour.saturating_mul(HOUR_MS);
  slice
}

fn storage_change(at_ms: u64, byte: u64) -> StorageTransition {
  StorageTransition {
    at_ms,
    before: None,
    after: Some(StorageObject {
      owner: owner(),
      byte,
    }),
  }
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  (TimeoutBudget::empty(), AbortSource::new().token())
}

#[test]
fn r9k12a_local_wall_clock_cannot_shift_or_reject_tso_billing() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster);
    let (budget, abort) = budget_and_abort();
    let owner = owner();

    // TSO is at hour six while node A's local wall clock is one hour fast.
    clock_hour(6);
    try_set_wall_clock_us(7 * HOUR_MS * 1000).expect("wall clock");

    let (_tx, rx) = channel_pair(16);
    let mut node_a = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    assert_eq!(
      source_li
        .iter()
        .find(|source| source.node_id == 1)
        .map(|source| source.progress),
      Some(Progress::Active(6))
    );
    node_a
      .storage
      .record(storage_change(6 * HOUR_MS + 500, 1024))?;
    node_a.ingest(slice(6));
    node_a.finish_input(|_| {});
    node_a
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;

    // The fast wall clock must not seal or confirm the unfinished TSO hour.
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    assert_eq!(
      source_li
        .iter()
        .find(|source| source.node_id == 1)
        .map(|source| source.progress),
      Some(Progress::Closed(6))
    );
    assert!(matches!(
      store.confirmed_usage(owner, 0, 7, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));

    // Node B inherits the watermark while its local wall clock is one hour
    // slow, yet a legitimate change at the current TSO hour is still accepted.
    try_set_wall_clock_us(5 * HOUR_MS * 1000).expect("wall clock");
    let (_tx, rx) = channel_pair(16);
    let mut node_b = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 2, budget, &abort)
        .await?,
    );
    node_b.storage.record(storage_change(6 * HOUR_MS + 1_500, 2048))?;
    node_b.ingest(slice(6));
    node_b.finish_input(|_| {});
    node_b
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    assert_eq!(
      source_li
        .iter()
        .find(|source| source.node_id == 2)
        .map(|source| source.progress),
      Some(Progress::Closed(6))
    );

    // With the TSO advanced and the wall clock unchanged, both nodes confirm
    // hour six normally.
    clock_hour(7);
    let (_tx, rx) = channel_pair(16);
    let mut node_c = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 3, budget, &abort)
        .await?,
    );
    node_c.ingest(slice(7));
    node_c.finish_input(|_| {});
    node_c
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let confirmed = store.confirmed_usage(owner, 0, 7, budget, &abort).await?;
    assert_eq!(confirmed[&None].cpu_ns, 200);
    Ok(())
  })
}

#[test]
fn r9k12a_normal_wall_clock_billing_is_unchanged() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster);
    let (budget, abort) = budget_and_abort();
    let owner = owner();

    clock_hour(6);
    try_set_wall_clock_us(6 * HOUR_MS * 1000).expect("wall clock");
    let (_tx, rx) = channel_pair(16);
    let mut first = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    first
      .storage
      .record(storage_change(6 * HOUR_MS + 500, 1024))?;
    first.ingest(slice(6));
    clock_hour(7);
    try_set_wall_clock_us(7 * HOUR_MS * 1000).expect("wall clock");
    first.finish_input(|_| {});
    first
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let confirmed = store.confirmed_usage(owner, 0, 7, budget, &abort).await?;
    assert_eq!(confirmed[&None].cpu_ns, 100);

    // A normal-clock takeover can accept the next TSO hour's changes.
    let (_tx, rx) = channel_pair(16);
    let mut second = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 2, budget, &abort)
        .await?,
    );
    second
      .storage
      .record(storage_change(7 * HOUR_MS + 500, 2048))?;
    second.ingest(slice(7));
    clock_hour(8);
    try_set_wall_clock_us(8 * HOUR_MS * 1000).expect("wall clock");
    second.finish_input(|_| {});
    second
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let confirmed = store.confirmed_usage(owner, 0, 8, budget, &abort).await?;
    assert_eq!(confirmed[&None].cpu_ns, 200);
    Ok(())
  })
}
