//! Node-exclusive idle-holder carry-over and wall-clock grace window tests.

use anydb_base::{DatabaseId, EngineKind, OrgId, UserId};
use anydb_kv_mock::MockCluster;
use anydb_usage::{
  Error, HOUR_MS, SETTLE_GRACE_MS, StorageUsage, TiKvUsageStore, UsageOwner, UsagePeriod,
  channel_with_id, settleable_hour_from_ms,
};
use hio::MockRuntime;

use super::{
  budget_and_abort, client, slice,
  storage::{holder, resize},
  support::clock_client::clock_hour,
};

#[test]
fn database_usage_carries_idle_holders_across_periods_without_writes() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "sys"))
      .with_engine(EngineKind::Pg, client(&cluster, "pg"));
    let (budget, abort) = budget_and_abort();
    let owner = UsageOwner {
      org_id: OrgId::new(5),
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(6),
      user_id: None,
    };
    let period = UsagePeriod {
      org_id: owner.org_id,
      engine: owner.engine,
      db_id: owner.db_id,
      begin_hour: 24,
      end_hour: 26,
      confirmed_until_hour: 26,
    };
    let idle_holder = Some(UserId::new(45));
    let executor = Some(UserId::new(87));
    // Three distinct (node_id, boot_epoch) segments write independently.
    for (node, epoch) in [(1, 7), (2, 7), (1, 8)] {
      let (_, c) = channel_with_id(16, node, epoch);
      let mut c = c.billing_only();
      let mut delta = slice(1, 24 * HOUR_MS);
      delta.user_id = 87;
      delta.cpu_ns = 999;
      c.ingest(delta);
      let idle = UsageOwner {
        user_id: idle_holder,
        ..owner
      };
      c.storage.record(resize(idle, 0, 0, 10))?;
      c.storage.record(resize(owner, 23 * HOUR_MS, 0, 8))?;
      c.storage
        .record(resize(owner, 25 * HOUR_MS + HOUR_MS / 2, 8, 0))?;
      c.storage.record(resize(idle, 26 * HOUR_MS, 10, 0))?;
      c.flush(&store, budget, &abort).await?;
    }
    let before = cluster.prewrite_call_cnt();
    let share = store.database_usage(period, budget, &abort).await?;
    assert_eq!(share.len(), 3);
    assert_eq!(share[&executor].cpu_ns, 2_997);
    assert_eq!(share[&executor].storage, StorageUsage::default());
    assert_eq!(
      share[&idle_holder].storage,
      StorageUsage {
        closing_byte: 30,
        byte_ms: u128::from(60 * HOUR_MS)
      }
    );
    assert_eq!(
      share[&None].storage,
      StorageUsage {
        closing_byte: 0,
        byte_ms: u128::from(36 * HOUR_MS)
      }
    );
    let gap = UsagePeriod {
      confirmed_until_hour: 25,
      ..period
    };
    assert!(matches!(
      store.database_usage(gap, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    let next = UsagePeriod {
      begin_hour: 27,
      end_hour: 28,
      confirmed_until_hour: 28,
      ..period
    };
    assert!(store.database_usage(next, budget, &abort).await?.is_empty());
    assert_eq!(before, cluster.prewrite_call_cnt());
    Ok(())
  })
}

#[test]
fn publishable_hour_follows_utc_hour_plus_grace_window() -> anydb_usage::Result<()> {
  assert_eq!(settleable_hour_from_ms(10 * HOUR_MS, SETTLE_GRACE_MS), 9);
  assert_eq!(
    settleable_hour_from_ms(10 * HOUR_MS + SETTLE_GRACE_MS - 1, SETTLE_GRACE_MS),
    9
  );
  assert_eq!(
    settleable_hour_from_ms(10 * HOUR_MS + SETTLE_GRACE_MS, SETTLE_GRACE_MS),
    10
  );
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "sys"))
      .with_engine(EngineKind::Pg, client(&cluster, "pg"));
    let (budget, abort) = budget_and_abort();
    clock_hour(12);
    assert_eq!(
      store.publishable_hour(EngineKind::Pg, budget, &abort).await?,
      Some(11)
    );
    let owner = UsageOwner {
      user_id: None,
      ..holder(1)
    };
    assert!(matches!(
      store.confirmed_usage(owner, 0, 12, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    let _ = store.confirmed_usage(owner, 0, 11, budget, &abort).await?;
    Ok(())
  })
}
