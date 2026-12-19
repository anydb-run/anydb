//! Storage usage must reject earlier gaps that affect the opening balance.

#[path = "support/clock_client.rs"]
mod clock_client;

use anydb_base::{DatabaseId, EngineKind, OrgId, TimeoutBudget, UserId};
use anydb_kv_mock::MockCluster;
use anydb_usage::{
  Error, Result, StorageGap, StorageGapKind, StoragePeriod, StorageState, StorageUsage,
  TiKvUsageStore, UsageOwner, channel_pair,
};
use clock_client::{ClockClient, clock_hour};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

fn client(cluster: &MockCluster, name: &str) -> ClockClient {
  if cluster.codec(name).is_err() {
    cluster.add_keyspace(name);
  }
  let codec = cluster.codec(name).expect("keyspace codec");
  ClockClient::new(cluster.clone(), codec)
}

fn tikv_store(cluster: &MockCluster) -> TiKvUsageStore<ClockClient> {
  TiKvUsageStore::new(client(cluster, "anydb_sys"))
    .with_engine(EngineKind::Pg, client(cluster, "anydb_pg"))
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  (TimeoutBudget::empty(), AbortSource::new().token())
}

fn holder(id: u64) -> UsageOwner {
  UsageOwner {
    org_id: OrgId::new(5),
    engine: EngineKind::Pg,
    db_id: DatabaseId::new(6),
    user_id: Some(UserId::new(id)),
  }
}

#[test]
fn earlier_gap_without_checkpoint_blocks_later_storage_usage() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store(&cluster);
    let (budget, abort) = budget_and_abort();
    let owner = holder(1);
    let other = holder(2);
    clock_hour(30);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    collector
      .storage
      .record_gap(owner, 10, StorageGapKind::Rejected)?;
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;

    // The gap lies before the queried window and no checkpoint covers it.
    assert!(
      store
        .storage_gap_li(owner, 20, 30, budget, &abort)
        .await?
        .is_empty()
    );
    let report = store.storage_report(owner, 20, 30, budget, &abort).await?;
    assert_eq!(report.state(30), StorageState::Missing);
    assert_eq!(
      report.gap_li,
      vec![StorageGap {
        begin_hour: 10,
        end_hour: 11,
        kind: StorageGapKind::Rejected,
      }]
    );
    let period = StoragePeriod {
      begin_hour: 20,
      end_hour: 30,
      confirmed_until_hour: 30,
    };
    assert!(matches!(
      store.storage_usage(owner, period, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));

    // A holder without gaps still reads a confirmed empty window.
    assert_eq!(
      store.storage_usage(other, period, budget, &abort).await?,
      StorageUsage::default()
    );
    Ok(())
  })
}
