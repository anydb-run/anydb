//! Exact object/owner storage accounting acceptance tests.

use anydb_base::{DatabaseId, EngineKind, OrgId, TimeoutBudget, UserId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_usage::{
  HOUR_MS, Result, SYS_USAGE_STORAGE_HOURLY, StorageObject, StoragePeriod, StorageTransition,
  StorageTxn, StorageUsage, TiKvUsageStore, UsageOwner, UsageStore, UsageTarget, channel_with_id,
  table_range,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

const GIB: u64 = 1_000_000_000;
const MINUTE_MS: u64 = 60_000;

fn client(cluster: &MockCluster, name: &str) -> MockTiKvClient {
  cluster.add_keyspace(name);
  let codec = cluster.codec(name).expect("keyspace codec");
  MockTiKvClient::new(cluster.clone(), codec)
}

fn tikv_store(cluster: &MockCluster) -> TiKvUsageStore<MockTiKvClient> {
  TiKvUsageStore::new(client(cluster, "anydb_sys"))
    .with_engine(EngineKind::Pg, client(cluster, "anydb_pg"))
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  let source = AbortSource::new();
  (TimeoutBudget::empty(), source.token())
}

fn holder(id: u64) -> UsageOwner {
  UsageOwner {
    org_id: OrgId::new(5),
    engine: EngineKind::Pg,
    db_id: DatabaseId::new(6),
    user_id: Some(UserId::new(id)),
  }
}

fn period(begin_hour: u64, end_hour: u64, opening_byte: u64) -> StoragePeriod {
  StoragePeriod {
    begin_hour,
    end_hour,
    opening_byte,
    confirmed_until_hour: end_hour,
  }
}

fn create(owner: UsageOwner, at_ms: u64, byte: u64) -> StorageTransition {
  StorageTransition {
    at_ms,
    before: None,
    after: Some(StorageObject { owner, byte }),
  }
}

fn delete(owner: UsageOwner, at_ms: u64, byte: u64) -> StorageTransition {
  StorageTransition {
    at_ms,
    before: Some(StorageObject { owner, byte }),
    after: None,
  }
}

async fn storage_row_cnt(store: &TiKvUsageStore<MockTiKvClient>) -> Result<usize> {
  let (budget, abort) = budget_and_abort();
  Ok(
    store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_STORAGE_HOURLY),
        budget,
        &abort,
      )
      .await?
      .len(),
  )
}

#[test]
fn first_owner_is_billed_until_another_actor_deletes() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store(&cluster);
    let (budget, abort) = budget_and_abort();
    let (_sink, mut collector) = channel_with_id(8, 9, 7);
    let alice = holder(1);
    let bob = holder(2);
    let hour = 10 * HOUR_MS;
    collector.storage.record(create(alice, hour, GIB))?;
    // Bob commits the delete, but the durable object holder is still Alice.
    collector
      .storage
      .record(delete(alice, hour + 30 * MINUTE_MS, GIB))?;
    collector.storage.advance(11 * HOUR_MS)?;
    assert_eq!(collector.flush(&store, budget, &abort).await?, 2);
    let usage = store
      .storage_usage(alice, period(10, 11, 0), budget, &abort)
      .await?;
    assert_eq!(
      usage,
      StorageUsage {
        closing_byte: 0,
        byte_ms: u128::from(GIB) * u128::from(HOUR_MS / 2),
      }
    );
    assert_eq!(
      store
        .storage_usage(bob, period(10, 11, 0), budget, &abort)
        .await?,
      StorageUsage::default()
    );
    Ok(())
  })
}

#[test]
fn another_actor_update_keeps_holder_and_transfer_moves_it() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store(&cluster);
    let (budget, abort) = budget_and_abort();
    let (_sink, mut collector) = channel_with_id(8, 9, 7);
    let alice = holder(1);
    let bob = holder(2);
    let carol = holder(3);
    let base = 10 * HOUR_MS;
    let first = 800_000_000;
    let update_at = base + 15 * MINUTE_MS;
    let transfer_at = base + 30 * MINUTE_MS;
    collector.storage.record(create(alice, base, first))?;
    // Bob commits an update; Alice remains the durable holder.
    collector.storage.record(StorageTransition {
      at_ms: update_at,
      before: Some(StorageObject {
        owner: alice,
        byte: first,
      }),
      after: Some(StorageObject {
        owner: alice,
        byte: GIB,
      }),
    })?;
    collector.storage.record(StorageTransition {
      at_ms: transfer_at,
      before: Some(StorageObject {
        owner: alice,
        byte: GIB,
      }),
      after: Some(StorageObject {
        owner: carol,
        byte: GIB,
      }),
    })?;
    collector.storage.advance(11 * HOUR_MS)?;
    assert_eq!(collector.flush(&store, budget, &abort).await?, 3);
    let alice_ms = u128::from(first) * u128::from(HOUR_MS)
      + u128::from(GIB - first) * u128::from(HOUR_MS - 15 * MINUTE_MS)
      - u128::from(GIB) * u128::from(HOUR_MS - 30 * MINUTE_MS);
    assert_eq!(
      store
        .storage_usage(alice, period(10, 11, 0), budget, &abort)
        .await?,
      StorageUsage {
        closing_byte: 0,
        byte_ms: alice_ms,
      }
    );
    assert_eq!(
      store
        .storage_usage(carol, period(10, 11, 0), budget, &abort)
        .await?,
      StorageUsage {
        closing_byte: GIB,
        byte_ms: u128::from(GIB) * u128::from(HOUR_MS - 30 * MINUTE_MS),
      }
    );
    assert_eq!(
      store
        .storage_usage(bob, period(10, 11, 0), budget, &abort)
        .await?,
      StorageUsage::default()
    );
    Ok(())
  })
}

#[test]
fn idle_object_adds_no_row_and_charges_a_full_day() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store(&cluster);
    let (budget, abort) = budget_and_abort();
    let (_sink, mut collector) = channel_with_id(8, 9, 7);
    let owner = holder(1);
    collector.storage.record(create(owner, 0, GIB))?;
    collector.storage.advance(HOUR_MS)?;
    assert_eq!(collector.flush(&store, budget, &abort).await?, 2);
    collector.storage.advance(25 * HOUR_MS)?;
    assert_eq!(collector.flush(&store, budget, &abort).await?, 0);
    assert_eq!(storage_row_cnt(&store).await?, 1);
    let first = store
      .storage_usage(owner, period(0, 1, 0), budget, &abort)
      .await?;
    assert_eq!(
      first,
      StorageUsage {
        closing_byte: GIB,
        byte_ms: u128::from(GIB) * u128::from(HOUR_MS),
      }
    );
    assert_eq!(
      store
        .storage_usage(owner, period(1, 25, first.closing_byte), budget, &abort)
        .await?,
      StorageUsage {
        closing_byte: GIB,
        byte_ms: u128::from(GIB) * u128::from(24 * HOUR_MS),
      }
    );
    Ok(())
  })
}

#[test]
fn storage_txn_commit_applies_and_rollback_discards() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store(&cluster);
    let (budget, abort) = budget_and_abort();
    let (_sink, mut collector) = channel_with_id(8, 9, 7);
    let owner = holder(1);
    let mut rolled = StorageTxn::default();
    rolled.record(create(owner, 10 * HOUR_MS, GIB))?;
    rolled.record(delete(owner, 10 * HOUR_MS + 30 * MINUTE_MS, GIB))?;
    drop(rolled);
    collector.storage.advance(11 * HOUR_MS)?;
    assert_eq!(collector.flush(&store, budget, &abort).await?, 0);
    assert_eq!(storage_row_cnt(&store).await?, 0);
    assert_eq!(
      store
        .storage_usage(owner, period(10, 11, 0), budget, &abort)
        .await?,
      StorageUsage::default()
    );
    let mut committed = StorageTxn::default();
    committed.record(create(owner, 12 * HOUR_MS, GIB))?;
    committed.commit(&mut collector.storage)?;
    collector.storage.advance(13 * HOUR_MS)?;
    assert_eq!(collector.flush(&store, budget, &abort).await?, 2);
    assert_eq!(
      store
        .storage_usage(owner, period(12, 13, 0), budget, &abort)
        .await?,
      StorageUsage {
        closing_byte: GIB,
        byte_ms: u128::from(GIB) * u128::from(HOUR_MS),
      }
    );
    Ok(())
  })
}

#[test]
fn expiry_charges_until_its_effective_time() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store(&cluster);
    let (budget, abort) = budget_and_abort();
    let (_sink, mut collector) = channel_with_id(8, 9, 7);
    let owner = holder(1);
    collector.storage.record(create(owner, 10 * HOUR_MS, GIB))?;
    collector
      .storage
      .record(delete(owner, 11 * HOUR_MS + 30 * MINUTE_MS, GIB))?;
    collector.storage.advance(12 * HOUR_MS)?;
    assert_eq!(collector.flush(&store, budget, &abort).await?, 4);
    assert_eq!(
      store
        .storage_usage(owner, period(10, 12, 0), budget, &abort)
        .await?,
      StorageUsage {
        closing_byte: 0,
        byte_ms: u128::from(GIB) * u128::from(HOUR_MS + HOUR_MS / 2),
      }
    );
    Ok(())
  })
}

#[test]
fn month_boundary_carries_balance_without_new_rows() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store(&cluster);
    let (budget, abort) = budget_and_abort();
    let (_sink, mut collector) = channel_with_id(8, 9, 7);
    let owner = holder(1);
    // 743 is 1970-01-31 23:00 UTC; 744 starts February.
    collector
      .storage
      .record(create(owner, 743 * HOUR_MS, GIB))?;
    collector.storage.advance(744 * HOUR_MS)?;
    assert_eq!(collector.flush(&store, budget, &abort).await?, 2);
    assert_eq!(
      store
        .storage_usage(owner, period(743, 744, 0), budget, &abort)
        .await?,
      StorageUsage {
        closing_byte: GIB,
        byte_ms: u128::from(GIB) * u128::from(HOUR_MS),
      }
    );
    collector.storage.advance(745 * HOUR_MS)?;
    assert_eq!(collector.flush(&store, budget, &abort).await?, 0);
    assert_eq!(storage_row_cnt(&store).await?, 1);
    assert_eq!(
      store
        .storage_usage(owner, period(744, 745, GIB), budget, &abort)
        .await?,
      StorageUsage {
        closing_byte: GIB,
        byte_ms: u128::from(GIB) * u128::from(HOUR_MS),
      }
    );
    collector
      .storage
      .record(delete(owner, 756 * HOUR_MS, GIB))?;
    collector.storage.advance(757 * HOUR_MS)?;
    assert_eq!(collector.flush(&store, budget, &abort).await?, 2);
    assert_eq!(
      store
        .storage_usage(owner, period(744, 757, GIB), budget, &abort)
        .await?,
      StorageUsage {
        closing_byte: 0,
        byte_ms: u128::from(GIB) * u128::from(12 * HOUR_MS),
      }
    );
    Ok(())
  })
}

#[test]
fn restart_replay_keeps_the_exact_charge_once() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store(&cluster);
    let (budget, abort) = budget_and_abort();
    let owner = holder(1);
    let transition_li = [
      create(owner, 10 * HOUR_MS, GIB),
      delete(owner, 10 * HOUR_MS + 30 * MINUTE_MS, GIB),
    ];
    // A crash loses the staged transitions before the first durable flush.
    let (_sink, mut lost) = channel_with_id(8, 1, 77);
    for transition in transition_li {
      lost.storage.record(transition)?;
    }
    drop(lost);
    // Recovery replays the committed transitions through a fresh collector.
    let (_sink, mut recovered) = channel_with_id(8, 1, 78);
    for transition in transition_li {
      recovered.storage.record(transition)?;
    }
    recovered.storage.advance(11 * HOUR_MS)?;
    assert_eq!(recovered.flush(&store, budget, &abort).await?, 2);
    let expected = StorageUsage {
      closing_byte: 0,
      byte_ms: u128::from(GIB) * u128::from(HOUR_MS / 2),
    };
    assert_eq!(
      store
        .storage_usage(owner, period(10, 11, 0), budget, &abort)
        .await?,
      expected
    );
    // Replaying the same committed batch under the same token is idempotent.
    let prewrite = cluster.prewrite_call_cnt();
    let commit = cluster.commit_call_cnt();
    let (_sink, mut replay) = channel_with_id(8, 1, 78);
    for transition in transition_li {
      replay.storage.record(transition)?;
    }
    replay.storage.advance(11 * HOUR_MS)?;
    assert_eq!(replay.flush(&store, budget, &abort).await?, 2);
    assert_eq!(cluster.prewrite_call_cnt(), prewrite);
    assert_eq!(cluster.commit_call_cnt(), commit);
    assert_eq!(
      store
        .storage_usage(owner, period(10, 11, 0), budget, &abort)
        .await?,
      expected
    );
    Ok(())
  })
}
