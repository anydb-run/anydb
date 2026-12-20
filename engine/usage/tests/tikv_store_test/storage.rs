//! Storage threshold, writer replay, boot epoch and per-user CPU billing tests.

use std::time::{Duration, Instant};

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, UsageSlice, UserId};
use anydb_engine_spi::UsageSinkSpi;
use anydb_kv_mock::MockCluster;
use anydb_tuple::KeyBuf;
use anydb_usage::{
  Error, FlushToken, HOUR_MS, STORAGE_THRESHOLD, SYS_USAGE_STORAGE_HOURLY, StorageObject,
  StoragePeriod, StorageTransition, StorageUsage, TiKvUsageStore, UsageOwner, UsagePeriod,
  UsageRow, UsageStore, UsageTarget, active_bucket_key, channel_with_id, table_range,
};
use hio::MockRuntime;

use super::{
  budget_and_abort, client, engine_row, hourly_cpu, org_hourly_cpu, slice, sys_row, tikv_store,
};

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
fn storage_flush_obeys_minute_threshold_and_hourly_tail() -> anydb_usage::Result<()> {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let (_sink, mut c) = channel_with_id(8, 9, 7);
    let owner = holder(1);
    let size = STORAGE_THRESHOLD;
    c.storage.record(resize(owner, 0, 0, size - 1))?;
    c.storage.advance(60_000)?;
    c.ingest(slice(42, 0));
    c.flush(&store, budget, &abort).await?;
    assert_eq!(hourly_cpu(&store, 0).await, Some(42));
    assert!(
      store
        .scan_range(
          UsageTarget::Engine(EngineKind::Pg),
          &table_range(SYS_USAGE_STORAGE_HOURLY),
          budget,
          &abort
        )
        .await?
        .is_empty()
    );
    c.storage.record(resize(owner, 60_000, size - 1, size))?;
    assert!(matches!(
      c.storage.advance(60_001),
      Err(Error::InvalidUsage)
    ));
    assert_eq!(c.flush(&store, budget, &abort).await?, 0);
    c.storage.advance(120_000)?;
    assert_eq!(
      c.flush_in(Instant::now(), Duration::from_secs(60)),
      Some(Duration::ZERO)
    );
    assert_eq!(c.flush(&store, budget, &abort).await?, 1);
    assert!(c.storage.record(resize(owner, 119_999, size, 1)).is_err());
    c.storage.record(resize(owner, 120_000, size, 0))?;
    c.storage.advance(180_000)?;
    assert_eq!(c.flush(&store, budget, &abort).await?, 1);
    c.storage.record(resize(owner, 180_000, 0, 1))?;
    c.storage.record(resize(owner, HOUR_MS - 1, 1, 2))?;
    c.storage.advance(HOUR_MS)?;
    assert_eq!(c.flush(&store, budget, &abort).await?, 1);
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
    c.storage.advance(25 * HOUR_MS)?;
    assert_eq!(c.flush(&store, budget, &abort).await?, 0);
    let usage = store
      .storage_usage(owner, period(1, 25), budget, &abort)
      .await?;
    assert_eq!(usage.byte_ms, u128::from(48 * HOUR_MS));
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
    Ok(())
  })
}

#[test]
fn storage_preserves_transient_occupancy_and_merges_writer_replay() -> anydb_usage::Result<()> {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let owner = holder(1);
    let size = 100_000_000;
    for node in [1, 2, 1] {
      let (_sink, mut c) = channel_with_id(8, node, 9);
      if node == 1 {
        c.storage.record(resize(owner, 0, 0, size))?;
        c.storage.record(resize(holder(2), HOUR_MS / 2, 0, size))?;
        c.storage.record(resize(holder(2), 0, 0, 0))?;
        c.storage
          .record(resize(holder(2), HOUR_MS - 500, size, 0))?;
        c.storage.record(resize(holder(3), 77, 0, size))?;
        c.storage.record(resize(holder(3), 77, size, 0))?;
      } else {
        c.storage.record(resize(owner, HOUR_MS / 2, size, 0))?;
      }
      c.storage.advance(HOUR_MS)?;
      let written = c.flush(&store, budget, &abort).await?;
      assert_eq!(written, if node == 1 { 3 } else { 2 });
    }
    let mut window = period(0, 1);
    let usage = store.storage_usage(owner, window, budget, &abort).await?;
    assert_eq!(
      usage,
      StorageUsage {
        closing_byte: 0,
        byte_ms: u128::from(size * HOUR_MS / 2)
      }
    );
    let usage = store
      .storage_usage(holder(2), window, budget, &abort)
      .await?;
    assert_eq!(usage.byte_ms, u128::from(size * (HOUR_MS / 2 - 500)));
    window.confirmed_until_hour = 0;
    assert!(matches!(
      store.storage_usage(owner, window, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    Ok(())
  })
}

#[test]
fn concurrent_equal_growth_is_additive_but_lost_ack_is_idempotent() -> anydb_usage::Result<()> {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "sys"))
      .with_engine(EngineKind::Pg, client(&cluster, "pg"));
    let (budget, abort) = budget_and_abort();
    let owner = holder(1);
    let writer = |node| {
      let (_sink, mut collector) = channel_with_id(8, node, 23);
      collector
        .storage
        .record(resize(owner, 0, 0, STORAGE_THRESHOLD))?;
      collector.storage.advance(60_000)?;
      Ok::<_, Error>(collector)
    };
    let mut first = writer(1)?;
    let mut second = writer(2)?;
    cluster.inject_prewrite_conflict();
    let (left, right) = hio::join(
      first.flush(&store, budget, &abort),
      second.flush(&store, budget, &abort),
    )
    .await;
    assert_eq!((left?, right?), (2, 2));
    // The first writer lost its reply and resends the original batch.
    let write_cnt = cluster.prewrite_call_cnt();
    let commit_cnt = cluster.commit_call_cnt();
    writer(1)?.flush(&store, budget, &abort).await?;
    assert_eq!(cluster.prewrite_call_cnt(), write_cnt);
    assert_eq!(cluster.commit_call_cnt(), commit_cnt);
    let usage = store
      .storage_usage(owner, period(0, 1), budget, &abort)
      .await?;
    assert_eq!(usage.closing_byte, 2 * STORAGE_THRESHOLD);
    assert_eq!(usage.byte_ms, u128::from(2 * STORAGE_THRESHOLD * HOUR_MS));
    Ok(())
  })
}

#[test]
fn second_writer_adds_cpu_without_rewriting_activity() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "sys"));
    let (budget, abort) = budget_and_abort();
    let marker = active_bucket_key(5, 7);
    let physical = cluster.codec("sys").expect("sys codec").pack_key(&marker);
    let row_li = [
      sys_row(7, 10),
      UsageRow {
        target: UsageTarget::Sys,
        key: marker,
        value: KeyBuf::new(),
      },
    ];
    let token = FlushToken {
      node_id: 1,
      boot_epoch: 1,
      seq: 1,
    };
    store
      .merge_target(UsageTarget::Sys, token, &row_li, budget, &abort)
      .await?;
    let ts = cluster.tso_one();
    assert_eq!(cluster.get_value(&physical, ts), Some(Vec::new()));
    let peer = FlushToken {
      node_id: 2,
      ..token
    };
    store
      .merge_target(UsageTarget::Sys, peer, &row_li, budget, &abort)
      .await?;
    assert!(!cluster.has_commit_after(&physical, ts));
    assert_eq!(org_hourly_cpu(&store, 7).await, Some(20));
    Ok(())
  })
}

#[test]
fn older_boot_cannot_reopen_a_committed_batch() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "sys"));
    let (budget, abort) = budget_and_abort();
    let row_li = [sys_row(4, 10)];
    let old = FlushToken {
      node_id: 9,
      boot_epoch: store.writer_epoch().await?,
      seq: 31,
    };
    let new = FlushToken {
      boot_epoch: store.writer_epoch().await?,
      seq: 1,
      ..old
    };
    for token in [old, new] {
      store
        .merge_target(UsageTarget::Sys, token, &row_li, budget, &abort)
        .await?;
    }
    let before = cluster.prewrite_call_cnt();
    assert!(matches!(
      store
        .merge_target(UsageTarget::Sys, old, &row_li, budget, &abort)
        .await,
      Err(Error::StaleWriter)
    ));
    store
      .merge_target(UsageTarget::Sys, new, &row_li, budget, &abort)
      .await?;
    assert_eq!(cluster.prewrite_call_cnt(), before);
    assert_eq!(org_hourly_cpu(&store, 4).await, Some(20));
    Ok(())
  })
}

#[test]
fn superseded_collector_stops_before_other_targets_and_releases_waiters() -> anydb_usage::Result<()>
{
  MockRuntime::new().expect("runtime").block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let current = FlushToken {
      node_id: 9,
      boot_epoch: 2,
      seq: 1,
    };
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        current,
        &[engine_row(0, 10)],
        budget,
        &abort,
      )
      .await?;
    let (sink, mut old) = channel_with_id(4, 9, 1);
    sink.record_slice(slice(10, 1000));
    let (worker, result) = hio::join(sink.flush(), async {
      while let Some(delta) = old.recv(budget, &abort).await.unwrap() {
        old.ingest(delta);
      }
      old.flush(&store, budget, &abort).await
    })
    .await;
    assert!(matches!(result, Err(Error::StaleWriter)));
    assert!(worker.is_err());
    assert!(old.is_fenced());
    assert_eq!(old.flush_in(Instant::now(), Duration::from_secs(60)), None);
    assert_eq!(hourly_cpu(&store, 0).await, Some(10));
    assert_eq!(org_hourly_cpu(&store, 0).await, None);
    Ok(())
  })
}

#[test]
fn cpu_by_user_is_exact_across_writers_hours_and_engines() -> anydb_usage::Result<()> {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store().with_engine(EngineKind::Valkey, client(&cluster, "vk"));
    let (budget, abort) = budget_and_abort();
    let org_id = OrgId::new(5);
    let db_id = DatabaseId::new(6);
    let period = UsagePeriod {
      org_id,
      db_id,
      engine: EngineKind::Pg,
      begin_hour: 1,
      end_hour: 2,
      confirmed_until_hour: 3,
    };
    for (node, cpu_ns) in [(1, 4_000_000), (2, 6_000_000), (1, 4_000_000)] {
      let (sink, c) = channel_with_id(16, node, 9);
      let mut collector = c.billing_only();
      for (engine, user, hour, ns, internal) in [
        (EngineKind::Pg, 17, 1, cpu_ns, false),
        (EngineKind::Pg, 17, 1, 500, false),
        (EngineKind::Pg, 18, 1, 1_000_000, false),
        (EngineKind::Pg, 0, 1, 100, false),
        (EngineKind::Pg, 17, 2, 900, false),
        (EngineKind::Pg, 17, 1, 500, true),
        (EngineKind::Pg, 19, 1, 0, false),
        (EngineKind::Valkey, 17, 1, 9, false),
      ] {
        let mut delta = UsageSlice::new(engine, node, org_id, db_id, RoleId::new(node));
        delta.user_id = user;
        delta.cpu_ns = ns;
        delta.window_start_ms = hour * HOUR_MS;
        delta.net_byte_cnt = 42;
        assert!(sink.record_slice(delta.with_internal(internal)));
      }
      collector.flush(&store, budget, &abort).await?;
      assert_eq!(collector.flush(&store, budget, &abort).await?, 0);
    }
    let usage = store.cpu_usage(period, budget, &abort).await?;
    let user = Some(UserId::new(17));
    assert_eq!(usage.len(), 3);
    assert_eq!(usage[&user], 10_001_000);
    assert_eq!(usage[&Some(UserId::new(18))], 2_000_000);
    assert_eq!(usage[&None], 200);
    assert_eq!(usage.values().sum::<u128>(), 12_001_200);
    let other = UsagePeriod {
      engine: EngineKind::Valkey,
      ..period
    };
    assert_eq!(store.cpu_usage(other, budget, &abort).await?[&user], 18);
    let next = UsagePeriod {
      begin_hour: 2,
      end_hour: 3,
      ..period
    };
    assert_eq!(store.cpu_usage(next, budget, &abort).await?[&user], 1800);
    let gap = UsagePeriod {
      confirmed_until_hour: 1,
      ..period
    };
    assert!(matches!(
      store.cpu_usage(gap, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    let other_org = UsagePeriod {
      org_id: OrgId::new(77),
      ..period
    };
    assert!(store.cpu_usage(other_org, budget, &abort).await?.is_empty());
    Ok(())
  })
}

