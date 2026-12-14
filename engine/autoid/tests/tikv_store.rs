//! Durable `SYS_AUTOID` store against the deterministic TiKV mock.

use std::{error, time::Instant};

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, AutoIdStore, BoundedAutoIdCache, FetchReq,
  TiKvAutoIdStore,
};
use anydb_base::{TimeoutBudget, TimeoutKind, now_ms};
use anydb_catalog::autoid_key;
use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Builds one column key with `table_id` zero so the sequence id survives.
fn auto_key(tenant_id: u64, db_id: u64, seq_id: u64) -> AutoIdKey {
  AutoIdKey::column(
    tenant_id,
    db_id,
    0,
    u32::try_from(seq_id).expect("sequence id must fit a column id"),
  )
  .expect("column key")
}

#[test]
fn tikv_store_reserves_rebases_and_purges() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster, codec);
    let store = TiKvAutoIdStore::new(client);
    let hot = auto_key(1, 1, 7);
    let budget = TimeoutBudget::empty();

    let (start, end, commit_ts) = store
      .fetch_add(FetchReq::new(hot, 8, 1, 1, i64::MAX), budget)
      .await?;
    assert_eq!((start, end), (1, 8));
    assert!(commit_ts > 0, "TiKV reservation must record commit_ts");

    let (start, end, commit_ts) = store
      .fetch_add(FetchReq::new(hot, 4, 1, 1, i64::MAX), budget)
      .await?;
    assert_eq!((start, end), (9, 12));
    assert!(commit_ts > 0, "TiKV reservation must record commit_ts");

    assert_eq!(store.rebase(hot, 100, i64::MAX, budget).await?, 100);
    let (start, end, commit_ts) = store
      .fetch_add(FetchReq::new(hot, 4, 1, 1, i64::MAX), budget)
      .await?;
    assert_eq!((start, end), (101, 104));
    assert!(commit_ts > 0, "TiKV reservation must record commit_ts");

    assert_eq!(store.rebase(hot, 50, i64::MAX, budget).await?, 104);
    assert!(matches!(
      store
        .fetch_add(FetchReq::new(hot, 4, 1, 1, 104), budget)
        .await,
      Err(AutoIdErr::Overflow { .. })
    ));
    assert!(matches!(
      store.rebase(hot, 105, 104, budget).await,
      Err(AutoIdErr::Overflow { .. })
    ));

    store.remove(hot, budget).await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(hot, 2, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 2)
    );

    let first = auto_key(1, 2, 1);
    let second = auto_key(1, 2, 2);
    let other = auto_key(2, 2, 1);
    store
      .fetch_add(FetchReq::new(first, 4, 1, 1, i64::MAX), budget)
      .await?;
    store
      .fetch_add(FetchReq::new(second, 4, 1, 1, i64::MAX), budget)
      .await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(other, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 4)
    );
    store.remove_tenant(1, budget).await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(first, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 4)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(second, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 4)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(other, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (5, 8)
    );
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn reset_rewrites_and_remove_db_purges_one_database() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvAutoIdStore::new(MockTiKvClient::new(cluster, codec));
    let budget = TimeoutBudget::empty();
    let hot = auto_key(1, 7, 1);
    assert_eq!(
      store
        .fetch_add(FetchReq::new(hot, 8, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 8)
    );
    assert_eq!(store.reset(hot, 0, i64::MAX, budget).await?, 0);
    assert_eq!(
      store
        .fetch_add(FetchReq::new(hot, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 4)
    );

    let first = auto_key(1, 2, 1);
    let second = auto_key(1, 2, 2);
    let kept = auto_key(1, 3, 1);
    for key in [first, second, kept] {
      store
        .fetch_add(FetchReq::new(key, 4, 1, 1, i64::MAX), budget)
        .await?;
    }
    store.remove_db(1, 2, budget).await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(first, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 4)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(second, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 4)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(kept, 4, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (5, 8)
    );
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn jittered_cas_retry_recovers_from_injected_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvAutoIdStore::new(MockTiKvClient::new(cluster.clone(), codec));
    let key = auto_key(1, 1, 3);
    cluster.inject_prewrite_conflict();
    let (start, end, commit_ts) = store
      .fetch_add(
        FetchReq::new(key, 4, 1, 1, i64::MAX),
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!((start, end), (1, 4));
    assert!(commit_ts > 0, "TiKV reservation must record commit_ts");
    assert_eq!(cluster.prewrite_call_cnt(), 2);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn cas_retry_stops_after_the_bounded_round_count() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvAutoIdStore::new(MockTiKvClient::new(cluster.clone(), codec));
    let key = auto_key(1, 1, 4);
    // A version committed above every timestamp the store can observe makes
    // each optimistic prewrite conflict, so the bounded retry loop is
    // guaranteed to exhaust instead of eventually succeeding.
    let physical = cluster.codec("anydb")?.pack_key(&autoid_key(1, 1, 4));
    cluster.commit_write(vec![(physical, Some(Vec::new()))], 0, u64::MAX, 0);
    let result = store
      .fetch_add(
        FetchReq::new(key, 4, 1, 1, i64::MAX),
        TimeoutBudget::empty(),
      )
      .await;
    assert!(
      matches!(&result, Err(AutoIdErr::Conflict { .. })),
      "unexpected {result:?}"
    );
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn expired_statement_budget_is_propagated_before_any_round_trip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvAutoIdStore::new(MockTiKvClient::new(cluster.clone(), codec));
    let key = auto_key(1, 1, 5);
    let budget = TimeoutBudget::new(Some(Instant::now()), None, None);
    assert!(matches!(
      store
        .fetch_add(FetchReq::new(key, 4, 1, 1, i64::MAX), budget)
        .await,
      Err(AutoIdErr::Kv(KvError::Timeout(TimeoutKind::Statement)))
    ));
    assert_eq!(cluster.prewrite_call_cnt(), 0);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn remove_table_drops_only_that_table_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster, codec);
    let store = TiKvAutoIdStore::new(client);
    let budget = TimeoutBudget::empty();
    let col_a = AutoIdKey::column(1, 1, 7, 1)?;
    let col_b = AutoIdKey::column(1, 1, 7, 2)?;
    let sibling = AutoIdKey::column(1, 1, 8, 1)?;
    for key in [col_a, col_b, sibling] {
      store
        .fetch_add(FetchReq::new(key, 8, 1, 1, i64::MAX), budget)
        .await?;
    }
    store.remove_table(1, 1, 7, budget).await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(col_a, 8, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 8)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(col_b, 8, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (1, 8)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(sibling, 8, 1, 1, i64::MAX), budget)
        .await
        .map(|(start, end, _)| (start, end))?,
      (9, 16),
      "a sibling table keeps its watermark"
    );
    Ok(())
  })
}

#[test]
fn delayed_older_commit_ts_watermark_does_not_evict_newer_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvAutoIdStore::new(MockTiKvClient::new(cluster, codec));
    let cache = BoundedAutoIdCache::new(store, AutoIdCfg::default())?;
    let key = auto_key(1, 9, 42);
    let now = now_ms();
    assert_eq!(cache.alloc_one(key, AutoIdKind::Int8, now).await?, 1);
    let slot = cache.slot_of(key).expect("reserved window");
    assert!(slot.commit_ts > 0, "TiKV reservation must record commit_ts");
    assert!(!cache.invalidate_if_watermark_below_at(key, 0, slot.commit_ts - 1));
    assert!(!cache.invalidate_if_watermark_below_at(key, 0, slot.commit_ts));
    // A watermark at or above the window ceiling describes this very
    // reservation, so the resident window must survive even when the event
    // commits after the reservation.
    assert!(
      !cache.invalidate_if_watermark_below_at(key, slot.end, slot.commit_ts + 1),
      "a watermark at the window ceiling must keep the cached range"
    );
    assert!(
      !cache.invalidate_if_watermark_below_at(key, slot.end.saturating_add(1), slot.commit_ts + 1),
      "a watermark above the window ceiling must keep the cached range"
    );
    assert!(
      cache.slot_of(key).is_some(),
      "a retained ceiling must not evict the resident window"
    );
    assert_eq!(
      cache.alloc_one(key, AutoIdKind::Int8, now).await?,
      2,
      "a retained ceiling must not rebase the resident window"
    );
    assert!(cache.invalidate_if_watermark_below_at(key, 0, slot.commit_ts + 1));
    assert!(cache.slot_of(key).is_none());
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}
