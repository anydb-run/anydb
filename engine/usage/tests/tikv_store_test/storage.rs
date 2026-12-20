//! Node-exclusive storage occupancy, unified flush cadence and multi-node aggregation tests.

use std::time::{Duration, Instant};

use anydb_base::{DatabaseId, EngineKind, OrgId, UserId};
use anydb_kv_mock::MockCluster;
use anydb_usage::{
  Error, HOUR_MS, SYS_USAGE_STORAGE_HOURLY, StorageObject, StoragePeriod, StorageTransition,
  StorageUsage, TiKvUsageStore, UsageOwner, UsageStore, UsageTarget, channel_with_id, table_range,
};
use hio::MockRuntime;

use super::{budget_and_abort, client, tikv_store};

pub(super) fn resize(owner: UsageOwner, at_ms: u64, before: u64, after: u64) -> StorageTransition {
  StorageTransition {
    at_ms,
    before: (before != 0).then_some(StorageObject {
      owner,
      byte: before,
    }),
    after: (after != 0).then_some(StorageObject { owner, byte: after }),
  }
}

pub(super) fn holder(id: u64) -> UsageOwner {
  UsageOwner {
    org_id: OrgId::new(5),
    db_id: DatabaseId::new(6),
    user_id: Some(UserId::new(id)),
    engine: EngineKind::Pg,
  }
}

pub(super) fn period(begin_hour: u64, end_hour: u64) -> StoragePeriod {
  StoragePeriod {
    begin_hour,
    end_hour,
    confirmed_until_hour: end_hour,
  }
}

#[test]
fn storage_shares_cpu_minute_flush_cadence_and_overwrites_in_place() -> anydb_usage::Result<()> {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let (_sink, c) = channel_with_id(8, 9, 7);
    let mut c = c.billing_only();
    let owner = holder(1);
    let size = 128_000_000_u64;
    c.storage.record(resize(owner, 0, 0, size - 1))?;
    // Unified cadence waits for the minute interval instead of bypassing it.
    let now = Instant::now();
    assert_eq!(
      c.flush_in(now, Duration::from_secs(60)),
      Some(Duration::from_secs(60))
    );
    assert_eq!(c.flush(&store, budget, &abort).await?, 2);
    c.storage.record(resize(owner, 60_000, size - 1, size))?;
    assert_eq!(c.flush(&store, budget, &abort).await?, 1);
    // Same (node, epoch) overwrites the exact same row in place.
    assert_eq!(
      store
        .scan_range(
          UsageTarget::Engine(EngineKind::Pg),
          &table_range(SYS_USAGE_STORAGE_HOURLY),
          budget,
          &abort
        )
        .await?
        .len(),
      1
    );
    c.storage.record(resize(owner, 120_000, size, 0))?;
    c.storage.record(resize(owner, 180_000, 0, 1))?;
    c.storage.record(resize(owner, HOUR_MS - 1, 1, 2))?;
    c.flush(&store, budget, &abort).await?;
    let usage = store
      .storage_usage(owner, period(0, 1), budget, &abort)
      .await?;
    assert_eq!(
      usage,
      StorageUsage {
        closing_byte: 2,
        byte_ms: u128::from(size * 120_000 - 60_000 + HOUR_MS - 180_000 + 1)
      }
    );
    let usage = store
      .storage_usage(owner, period(1, 25), budget, &abort)
      .await?;
    assert_eq!(usage.byte_ms, u128::from(48 * HOUR_MS));
    Ok(())
  })
}

#[test]
fn storage_merges_across_nodes_and_preserves_restart_segments() -> anydb_usage::Result<()> {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let owner = holder(1);
    let size = 100_000_000_u64;
    // Node 1 epoch 9 creates +size, Node 2 epoch 9 deletes -size mid-hour,
    // and Node 1 epoch 10 (after restart) creates another +size.
    let (_s1, mut c1) = channel_with_id(8, 1, 9);
    c1.storage.record(resize(owner, 0, 0, size))?;
    c1.flush(&store, budget, &abort).await?;

    let (_s2, mut c2) = channel_with_id(8, 2, 9);
    c2.storage.record(resize(owner, HOUR_MS / 2, size, 0))?;
    c2.flush(&store, budget, &abort).await?;

    let (_s3, mut c3) = channel_with_id(8, 1, 10);
    c3.storage.record(resize(owner, HOUR_MS / 2, 0, size))?;
    c3.flush(&store, budget, &abort).await?;

    let mut window = period(0, 1);
    let usage = store.storage_usage(owner, window, budget, &abort).await?;
    assert_eq!(
      usage,
      StorageUsage {
        closing_byte: size,
        byte_ms: u128::from(size * HOUR_MS)
      }
    );
    window.confirmed_until_hour = 0;
    assert!(matches!(
      store.storage_usage(owner, window, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    Ok(())
  })
}

#[test]
fn concurrent_blind_overwrite_has_zero_cross_node_conflict_and_is_idempotent()
-> anydb_usage::Result<()> {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "sys"))
      .with_engine(EngineKind::Pg, client(&cluster, "pg"));
    let (budget, abort) = budget_and_abort();
    let owner = holder(1);
    let size = 128_000_000_u64;
    let writer = |node, epoch| {
      let (_sink, mut collector) = channel_with_id(8, node, epoch);
      collector.storage.record(resize(owner, 0, 0, size))?;
      Ok::<_, Error>(collector)
    };
    let mut first = writer(1, 23)?;
    let mut second = writer(2, 23)?;
    let (left, right) = hio::join(
      first.flush(&store, budget, &abort),
      second.flush(&store, budget, &abort),
    )
    .await;
    assert_eq!((left?, right?), (2, 2));
    // Replaying the exact same cumulative batch is idempotent.
    writer(1, 23)?.flush(&store, budget, &abort).await?;
    let usage = store
      .storage_usage(owner, period(0, 1), budget, &abort)
      .await?;
    assert_eq!(usage.closing_byte, 2 * size);
    assert_eq!(usage.byte_ms, u128::from(2 * size * HOUR_MS));
    Ok(())
  })
}
