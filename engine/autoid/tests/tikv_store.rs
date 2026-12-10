//! Durable `SYS_AUTOID` store against the deterministic TiKV mock.

use std::{error, ops::Deref, time::Instant};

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

/// Store wrapper that hides the commit timestamp from the assertions.
struct Store(TiKvAutoIdStore<MockTiKvClient>);

impl Store {
  fn new(client: MockTiKvClient) -> Self {
    Self(TiKvAutoIdStore::new(client))
  }

  async fn fetch_add(&self, req: FetchReq) -> Result<(i64, i64), AutoIdErr> {
    let (start, end, _) = self.0.fetch_add(req, TimeoutBudget::empty()).await?;
    Ok((start, end))
  }

  async fn fetch_add_budget(
    &self,
    req: FetchReq,
    budget: TimeoutBudget,
  ) -> Result<(i64, i64), AutoIdErr> {
    let (start, end, _) = self.0.fetch_add(req, budget).await?;
    Ok((start, end))
  }
}

impl Deref for Store {
  type Target = TiKvAutoIdStore<MockTiKvClient>;

  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl AutoIdStore for Store {
  async fn fetch_add(
    &self,
    req: FetchReq,
    budget: TimeoutBudget,
  ) -> Result<(i64, i64, u64), AutoIdErr> {
    self.0.fetch_add(req, budget).await
  }

  async fn rebase(
    &self,
    key: AutoIdKey,
    min_next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> Result<i64, AutoIdErr> {
    self.0.rebase(key, min_next_val, type_max, budget).await
  }

  async fn force_rebase(
    &self,
    key: AutoIdKey,
    next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> Result<i64, AutoIdErr> {
    self.0.force_rebase(key, next_val, type_max, budget).await
  }

  async fn remove(&self, key: AutoIdKey, budget: TimeoutBudget) -> Result<(), AutoIdErr> {
    self.0.remove(key, budget).await
  }

  async fn remove_table(
    &self,
    tenant_id: u64,
    db_id: u64,
    table_id: u64,
    budget: TimeoutBudget,
  ) -> Result<(), AutoIdErr> {
    self
      .0
      .remove_table(tenant_id, db_id, table_id, budget)
      .await
  }

  async fn remove_tenant(&self, tenant_id: u64, budget: TimeoutBudget) -> Result<(), AutoIdErr> {
    self.0.remove_tenant(tenant_id, budget).await
  }

  async fn remove_db(
    &self,
    tenant_id: u64,
    db_id: u64,
    budget: TimeoutBudget,
  ) -> Result<(), AutoIdErr> {
    self.0.remove_db(tenant_id, db_id, budget).await
  }
}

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
    let store = Store::new(client);
    let hot = auto_key(1, 1, 7);

    assert_eq!(
      store
        .fetch_add(FetchReq::new(hot, 8, 1, 1, i64::MAX))
        .await?,
      (1, 8)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(hot, 4, 1, 1, i64::MAX))
        .await?,
      (9, 12)
    );
    assert_eq!(
      store
        .rebase(hot, 100, i64::MAX, TimeoutBudget::empty())
        .await?,
      100
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(hot, 4, 1, 1, i64::MAX))
        .await?,
      (101, 104)
    );
    assert_eq!(
      store
        .rebase(hot, 50, i64::MAX, TimeoutBudget::empty())
        .await?,
      104
    );
    assert!(matches!(
      store.fetch_add(FetchReq::new(hot, 4, 1, 1, 104)).await,
      Err(AutoIdErr::Overflow { .. })
    ));
    assert!(matches!(
      store.rebase(hot, 105, 104, TimeoutBudget::empty()).await,
      Err(AutoIdErr::Overflow { .. })
    ));

    store.remove(hot, TimeoutBudget::empty()).await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(hot, 2, 1, 1, i64::MAX))
        .await?,
      (1, 2)
    );

    let first = auto_key(1, 2, 1);
    let second = auto_key(1, 2, 2);
    let other = auto_key(2, 2, 1);
    store
      .fetch_add(FetchReq::new(first, 4, 1, 1, i64::MAX))
      .await?;
    store
      .fetch_add(FetchReq::new(second, 4, 1, 1, i64::MAX))
      .await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(other, 4, 1, 1, i64::MAX))
        .await?,
      (1, 4)
    );
    store.remove_tenant(1, TimeoutBudget::empty()).await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(first, 4, 1, 1, i64::MAX))
        .await?,
      (1, 4)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(second, 4, 1, 1, i64::MAX))
        .await?,
      (1, 4)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(other, 4, 1, 1, i64::MAX))
        .await?,
      (5, 8)
    );
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn force_rebase_resets_and_remove_db_purges_one_database() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = Store::new(MockTiKvClient::new(cluster, codec));
    let hot = auto_key(1, 7, 1);
    assert_eq!(
      store
        .fetch_add(FetchReq::new(hot, 8, 1, 1, i64::MAX))
        .await?,
      (1, 8)
    );
    assert_eq!(
      store
        .force_rebase(hot, 0, i64::MAX, TimeoutBudget::empty())
        .await?,
      0
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(hot, 4, 1, 1, i64::MAX))
        .await?,
      (1, 4)
    );

    let first = auto_key(1, 2, 1);
    let second = auto_key(1, 2, 2);
    let kept = auto_key(1, 3, 1);
    for key in [first, second, kept] {
      store
        .fetch_add(FetchReq::new(key, 4, 1, 1, i64::MAX))
        .await?;
    }
    store.remove_db(1, 2, TimeoutBudget::empty()).await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(first, 4, 1, 1, i64::MAX))
        .await?,
      (1, 4)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(second, 4, 1, 1, i64::MAX))
        .await?,
      (1, 4)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(kept, 4, 1, 1, i64::MAX))
        .await?,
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
    let store = Store::new(MockTiKvClient::new(cluster.clone(), codec));
    let key = auto_key(1, 1, 3);
    cluster.inject_prewrite_conflict();
    let result = store.fetch_add(FetchReq::new(key, 4, 1, 1, i64::MAX)).await;
    assert_eq!(result.as_ref().ok(), Some(&(1, 4)), "unexpected {result:?}");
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
    let store = Store::new(MockTiKvClient::new(cluster.clone(), codec));
    let key = auto_key(1, 1, 4);
    // A version committed above every timestamp the store can observe makes
    // each optimistic prewrite conflict, so the bounded retry loop is
    // guaranteed to exhaust instead of eventually succeeding.
    let physical = cluster.codec("anydb")?.pack_key(&autoid_key(1, 1, 4));
    cluster.commit_write(vec![(physical, Some(Vec::new()))], 0, u64::MAX, 0);
    let result = store.fetch_add(FetchReq::new(key, 4, 1, 1, i64::MAX)).await;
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
    let store = Store::new(MockTiKvClient::new(cluster.clone(), codec));
    let key = auto_key(1, 1, 5);
    let budget = TimeoutBudget::new(Some(Instant::now()), None, None);
    assert!(matches!(
      store
        .fetch_add_budget(FetchReq::new(key, 4, 1, 1, i64::MAX), budget)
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
    let store = Store::new(client);
    let col_a = AutoIdKey::column(1, 1, 7, 1)?;
    let col_b = AutoIdKey::column(1, 1, 7, 2)?;
    let sibling = AutoIdKey::column(1, 1, 8, 1)?;
    for key in [col_a, col_b, sibling] {
      store
        .fetch_add(FetchReq::new(key, 8, 1, 1, i64::MAX))
        .await?;
    }
    store.remove_table(1, 1, 7, TimeoutBudget::empty()).await?;
    assert_eq!(
      store
        .fetch_add(FetchReq::new(col_a, 8, 1, 1, i64::MAX))
        .await?,
      (1, 8)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(col_b, 8, 1, 1, i64::MAX))
        .await?,
      (1, 8)
    );
    assert_eq!(
      store
        .fetch_add(FetchReq::new(sibling, 8, 1, 1, i64::MAX))
        .await?,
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
    let store = Store::new(MockTiKvClient::new(cluster, codec));
    let cache = BoundedAutoIdCache::new(store, AutoIdCfg::default())?;
    let key = auto_key(1, 9, 42);
    let now = now_ms();
    assert_eq!(cache.alloc_one(key, AutoIdKind::Int8, now).await?, 1);
    let slot = cache.slot_of(key).expect("reserved window");
    assert!(slot.commit_ts > 0, "TiKV reservation must record commit_ts");
    assert!(!cache.invalidate_if_watermark_below_at(key, 0, slot.commit_ts - 1));
    assert!(!cache.invalidate_if_watermark_below_at(key, 0, slot.commit_ts));
    assert_eq!(cache.alloc_one(key, AutoIdKind::Int8, now).await?, 2);
    assert!(cache.invalidate_if_watermark_below_at(key, 0, slot.commit_ts + 1));
    assert!(cache.slot_of(key).is_none());
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}
