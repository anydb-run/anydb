//! Idle-holder carry-over, gap confirmation, retry and publishable-hour tests.

use std::time::{Duration, Instant};

use anydb_base::{DatabaseId, EngineKind, KeyBound, KeyRange, OrgId, RoleId, UsageSlice, UserId};
use anydb_catalog::commit_mutation_li_at;
use anydb_engine_spi::UsageSinkSpi;
use anydb_kv::{KvClient, MutationEntry};
use anydb_kv_mock::MockCluster;
use anydb_usage::{
  Error, HOUR_MS, Progress, StorageUsage, TiKvUsageStore, UsageOwner, UsagePeriod, UsageStore,
  UsageTarget, channel_pair, channel_with_id, flush_seq_key,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::{
  budget_and_abort, client, slice,
  storage::{holder, resize},
  support::clock_client::clock_hour,
  tikv_store,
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
    let holder = Some(UserId::new(45));
    let executor = Some(UserId::new(87));
    for node in [1, 2, 1] {
      let (_, c) = channel_with_id(16, node, 7);
      let mut c = c.billing_only();
      let mut delta = slice(1, 24 * HOUR_MS);
      delta.user_id = 87;
      delta.cpu_ns = 999;
      c.ingest(delta);
      let idle = UsageOwner {
        user_id: holder,
        ..owner
      };
      c.storage.record(resize(idle, 0, 0, 10))?;
      c.storage.record(resize(owner, 23 * HOUR_MS, 0, 8))?;
      c.storage
        .record(resize(owner, 25 * HOUR_MS + HOUR_MS / 2, 8, 0))?;
      c.storage.record(resize(idle, 26 * HOUR_MS, 10, 0))?;
      c.storage.stage_pending();
      c.flush(&store, budget, &abort).await?;
    }
    let before = cluster.prewrite_call_cnt();
    let share = store.database_usage(period, budget, &abort).await?;
    assert_eq!(share.len(), 3);
    assert_eq!(share[&executor].cpu_ns, 1998);
    assert_eq!(share[&executor].storage, StorageUsage::default());
    assert_eq!(
      share[&holder].storage,
      StorageUsage {
        closing_byte: 20,
        byte_ms: u128::from(40 * HOUR_MS)
      }
    );
    assert_eq!(
      share[&None].storage,
      StorageUsage {
        closing_byte: 0,
        byte_ms: u128::from(24 * HOUR_MS)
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
fn interrupted_registration_can_retry_without_a_false_gap() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let pg = client(&cluster, "anydb_pg");
    let store =
      TiKvUsageStore::new(client(&cluster, "anydb_sys")).with_engine(EngineKind::Pg, pg.clone());
    let (budget, abort) = budget_and_abort();
    let engine = EngineKind::Pg;
    let target = UsageTarget::Engine(engine);
    clock_hour(5);
    // An empty progress value left by a crashed process forces the source
    // scan to fail after the reservation is durable.
    let key = flush_seq_key(target, 8);
    let ts = pg.tso().await?;
    commit_mutation_li_at(
      &pg,
      ts,
      vec![MutationEntry::put(key.as_slice(), &[])],
      key.as_slice(),
      budget,
      "test",
    )
    .await?;
    assert!(matches!(
      store.register_writer(engine, 7, budget, &abort).await,
      Err(Error::CorruptValue)
    ));
    for id in [8, 9] {
      let key = flush_seq_key(target, id);
      let range = KeyRange::with_bound(
        KeyBound::Included(key.to_vec()),
        KeyBound::Included(key.to_vec()),
      );
      store.delete_range(target, &range, budget, &abort).await?;
    }
    let source_li = store.source_progress(engine, budget, &abort).await?;
    assert_eq!(source_li.len(), 1);
    assert_eq!(source_li[0].engine, engine);
    assert_eq!(source_li[0].node_id, 7);
    assert_eq!(source_li[0].progress, Progress::Starting(5));
    let owner = UsageOwner {
      user_id: None,
      ..holder(1)
    };
    assert!(matches!(
      store.confirmed_usage(owner, 0, 5, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    clock_hour(6);
    let _writer = store.register_writer(engine, 7, budget, &abort).await?;
    let source_li = store.source_progress(engine, budget, &abort).await?;
    assert!(
      source_li
        .iter()
        .any(|source| { source.node_id == 7 && source.progress == Progress::Active(6) })
    );
    Ok(())
  })
}

#[test]
fn confirmation_waits_for_idle_writer_and_preserves_crash_gap() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "sys"))
      .with_engine(EngineKind::Pg, client(&cluster, "pg"));
    let (budget, abort) = budget_and_abort();
    let owner = UsageOwner {
      user_id: None,
      ..holder(1)
    };
    let read = |end| store.confirmed_usage(owner, 0, end, budget, &abort);
    assert!(matches!(read(1).await, Err(Error::InvalidUsage)));
    clock_hour(0);
    let (_tx, rx) = channel_pair(16);
    let mut a = rx.into_metered(
      store
        .register_writer(owner.engine, 1, budget, &abort)
        .await?,
    );
    let (_tx, rx) = channel_pair(16);
    let mut b = rx.into_metered(
      store
        .register_writer(owner.engine, 2, budget, &abort)
        .await?,
    );
    let before = cluster.prewrite_call_cnt();
    assert_eq!(
      b.flush_in(Instant::now(), Duration::from_secs(60)),
      Some(Duration::from_millis(HOUR_MS - 1_000_000))
    );
    b.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert_eq!(before, cluster.prewrite_call_cnt());
    let mut delta = slice(0, 0);
    delta.cpu_ns = 123;
    a.storage.record(resize(owner, 0, 0, 12))?;
    a.ingest(delta);
    clock_hour(1);
    assert_eq!(
      a.flush_in(
        Instant::now() + Duration::from_millis(HOUR_MS),
        Duration::from_secs(60)
      ),
      Some(Duration::ZERO)
    );
    a.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert!(matches!(read(1).await, Err(Error::InvalidUsage)));
    let writes = cluster.prewrite_call_cnt();
    b.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert_eq!(cluster.prewrite_call_cnt(), writes + 1);
    let share = read(1).await?;
    assert_eq!(share[&None].cpu_ns, 123);
    assert_eq!(share[&None].storage.byte_ms, u128::from(12 * HOUR_MS));
    // A worker that hands off late cannot change the sealed hour.
    a.ingest(delta);
    b.finish_input(|_| {});
    b.flush_metered(&store, budget, &abort, |_| {}).await?;
    clock_hour(2);
    a.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert_eq!(read(1).await?, share);
    assert_eq!(read(2).await?[&None].cpu_ns, 246);
    // A crash and takeover must neither erase a gap nor block new ingestion.
    clock_hour(3);
    let (_tx, rx) = channel_pair(16);
    let mut replacement = rx.into_metered(
      store
        .register_writer(owner.engine, 1, budget, &abort)
        .await?,
    );
    assert!(matches!(
      a.flush_metered(&store, budget, &abort, |_| {}).await,
      Err(Error::StaleWriter)
    ));
    assert!(a.is_fenced());
    replacement.ingest(delta);
    clock_hour(4);
    replacement.finish_input(|_| {});
    replacement
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    assert_eq!(read(2).await?[&None].cpu_ns, 246);
    assert!(matches!(read(3).await, Err(Error::InvalidUsage)));
    let (_tx, rx) = channel_pair(16);
    let mut third = rx.into_metered(
      store
        .register_writer(owner.engine, 1, budget, &abort)
        .await?,
    );
    clock_hour(5);
    third.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert!(matches!(read(5).await, Err(Error::InvalidUsage)));
    Ok(())
  })
}

#[test]
fn aborted_hour_retries_before_confirming_and_clean_restart_advances() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let owner = UsageOwner {
      user_id: None,
      ..holder(1)
    };
    clock_hour(0);
    let (_tx, rx) = channel_pair(8);
    let mut c = rx.into_metered(
      store
        .register_writer(owner.engine, 9, budget, &abort)
        .await?,
    );
    c.storage.record(resize(owner, 1, 0, 10))?;
    clock_hour(1);
    let canceled = AbortSource::new();
    canceled.abort();
    assert!(matches!(
      c.flush_metered(&store, budget, &canceled.token(), |_| {})
        .await,
      Err(Error::Canceled)
    ));
    assert!(matches!(
      store.confirmed_usage(owner, 0, 1, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    c.finish_input(|_| {});
    c.flush_metered(&store, budget, &abort, |_| {}).await?;
    let confirmed = store.confirmed_usage(owner, 0, 1, budget, &abort).await?;
    assert_eq!(confirmed[&None].storage.closing_byte, 10);
    assert!(
      store
        .confirmed_usage(owner, 0, 2, budget, &abort)
        .await
        .is_err()
    );
    clock_hour(2);
    let (_tx, rx) = channel_pair(8);
    let mut next = rx.into_metered(
      store
        .register_writer(owner.engine, 9, budget, &abort)
        .await?,
    );
    clock_hour(3);
    next.flush_metered(&store, budget, &abort, |_| {}).await?;
    let next = store.confirmed_usage(owner, 0, 3, budget, &abort).await?;
    assert_eq!(
      next[&None].storage.byte_ms,
      u128::from(10 * (3 * HOUR_MS - 1))
    );
    Ok(())
  })
}

#[test]
fn a_target_replay_is_independent_of_other_engines() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store().with_engine(EngineKind::Valkey, client(&cluster, "vk"));
    let (budget, abort) = budget_and_abort();
    let owner = UsageOwner {
      engine: EngineKind::Valkey,
      user_id: None,
      ..holder(1)
    };
    for include_pg in [false, true] {
      let (_tx, collector) = channel_with_id(8, 9, 100);
      let mut collector = collector.billing_only();
      // The PG storage target is staged first on the second run.
      if include_pg {
        collector.storage.record(resize(holder(2), 0, 0, 5))?;
      }
      collector.storage.stage_pending();
      let mut vk = UsageSlice::new(owner.engine, 9, owner.org_id, owner.db_id, RoleId::new(7));
      vk.cpu_ns = 50;
      collector.ingest(vk);
      collector.flush(&store, budget, &abort).await?;
    }
    let period = UsagePeriod {
      engine: owner.engine,
      org_id: owner.org_id,
      db_id: owner.db_id,
      begin_hour: 0,
      end_hour: 1,
      confirmed_until_hour: 1,
    };
    assert_eq!(store.cpu_usage(period, budget, &abort).await?[&None], 50);
    Ok(())
  })
}

#[test]
fn slow_joiner_cannot_reopen_a_confirmed_hour_and_interruption_is_visible()
-> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let owner = UsageOwner {
      user_id: None,
      ..holder(1)
    };
    clock_hour(2);
    let (_tx, rx) = channel_pair(8);
    let mut old = rx.into_metered(
      store
        .register_writer(owner.engine, 1, budget, &abort)
        .await?,
    );
    old.finish_input(|_| {});
    old.flush_metered(&store, budget, &abort, |_| {}).await?;
    clock_hour(1);
    let (tx, rx) = channel_pair(8);
    let mut late = rx.into_metered(
      store
        .register_writer(owner.engine, 2, budget, &abort)
        .await?,
    );
    late.storage.record(resize(owner, 2 * HOUR_MS, 0, 16))?;
    let mut delta = slice(0, HOUR_MS);
    delta.cpu_ns = 8;
    late.ingest(delta);
    late.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert!(
      store
        .confirmed_usage(owner, 0, 2, budget, &abort)
        .await?
        .is_empty()
    );
    // The slice queued before the cut belongs to hour two.
    delta.window_start_ms = 2 * HOUR_MS;
    assert!(tx.sink().record_slice(delta));
    clock_hour(3);
    late.flush_metered(&store, budget, &abort, |_| {}).await?;
    let share = store.confirmed_usage(owner, 0, 3, budget, &abort).await?;
    assert_eq!(share[&None].cpu_ns, 16);
    assert_eq!(share[&None].storage.closing_byte, 16);
    clock_hour(4);
    late.interrupt_input();
    late.flush_metered(&store, budget, &abort, |_| {}).await?;
    let source_li = store.source_progress(owner.engine, budget, &abort).await?;
    assert!(
      source_li
        .iter()
        .any(|source| { source.node_id == 1 && source.progress == Progress::Closed(2) })
    );
    assert!(
      source_li
        .iter()
        .any(|source| { source.node_id == 2 && source.progress == Progress::Gap(3) })
    );
    assert!(
      store
        .confirmed_usage(owner, 0, 4, budget, &abort)
        .await
        .is_err()
    );
    Ok(())
  })
}

#[test]
fn publishable_hour_waits_for_sources_and_pauses_on_gap() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let engine = EngineKind::Pg;
    assert_eq!(store.publishable_hour(engine, budget, &abort).await?, None);
    clock_hour(0);
    let (_tx, rx) = channel_pair(8);
    let mut first = rx.into_metered(store.register_writer(engine, 1, budget, &abort).await?);
    assert_eq!(
      store.publishable_hour(engine, budget, &abort).await?,
      Some(0)
    );
    clock_hour(1);
    first.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert_eq!(
      store.publishable_hour(engine, budget, &abort).await?,
      Some(1)
    );
    clock_hour(2);
    let (_tx, _rx) = channel_pair(8);
    let _replacement = store.register_writer(engine, 1, budget, &abort).await?;
    assert!(matches!(
      store.publishable_hour(engine, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    Ok(())
  })
}
