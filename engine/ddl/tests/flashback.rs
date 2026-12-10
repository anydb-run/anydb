//! Shared and isolated flashback tests.

mod common;

use core::cell::{Cell, RefCell};

use anydb_base::{ColId, IndexId, OwnedDatum, TimeoutBudget};
use anydb_catalog::{FIRST_USER_OID, IndexMeta};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, FlashbackTarget, RegionFlashbackHook,
  Result as DdlResult,
};
use anydb_index::{Handle, IndexEntry, IndexSpec, ScalarValue};
use anydb_kv::{GcBarrier, GcCoordinator, GcPd, GcState, KvResult, TxnSafePointAdvance};
use anydb_kv_mock::{MockCluster};
use anydb_store::TableStore;
use common::{TestResult, abort_token, backend, begin, row_a, row_n, seed_parent, table_meta};
use hio::MockRuntime;
use hio_sync::AbortToken;

fn call(abort: &AbortToken) -> DdlCall<'_> {
  DdlCall {
    budget: TimeoutBudget::empty(),
    abort,
  }
}

#[test]
fn shared_flashback_restores_the_stale_snapshot_without_freezing() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 10, 1024, Some(1));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;
    let target_ts = cluster.tso_one();

    let mut txn = begin(&cluster).await?;
    store
      .update(&mut txn, &Handle::Int(1), &row_n(1, "beta"))
      .await?;
    store.insert(&mut txn, &Handle::Int(2), &row_n(2, "new"))?;
    txn.commit().await?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let outcome = executor
      .flashback_shared(&cluster, &meta, target_ts, call(&abort))
      .await?;
    assert!(!outcome.isolated);
    assert_eq!(outcome.applied_n, 1);
    assert_eq!(outcome.deleted_n, 1);

    let mut txn = begin(&cluster).await?;
    let restored = store
      .get(&mut txn, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("missing row")?;
    assert_eq!(restored[0].1, OwnedDatum::Text("alpha".into()));
    assert!(
      store
        .get(&mut txn, &Handle::Int(2), &[ColId::new(1)])
        .await?
        .is_none()
    );
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn shared_flashback_restores_secondary_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 10, 2048, Some(7));
    meta.index_li.push(IndexMeta::new(
      IndexId::new(7),
      "idx",
      FIRST_USER_OID + 20,
      vec![ColId::new(2)],
    ));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_n(1, "alpha"))?;
    txn.commit().await?;
    let target_ts = cluster.tso_one();

    let mut txn = begin(&cluster).await?;
    store
      .update(&mut txn, &Handle::Int(1), &row_n(1, "beta"))
      .await?;
    txn.commit().await?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    executor
      .flashback_shared(&cluster, &meta, target_ts, call(&abort))
      .await?;

    let mut txn = begin(&cluster).await?;
    let index = &meta.index_li[0];
    let entry_li = store
      .scan_index(&mut txn, index, (None, None), 100, false)
      .await?;
    assert_eq!(entry_li.len(), 1);
    let spec = IndexSpec::from_meta(
      meta.tenant_id,
      meta.phys_table_id,
      meta.scope_id,
      index,
      None,
      None,
    )?;
    let decoded = spec.decode(&IndexEntry {
      key: entry_li[0].0.clone(),
      value: entry_li[0].1.clone(),
    })?;
    assert_eq!(decoded.key_li, vec![ScalarValue::Raw(b"alpha".to_vec())]);
    txn.rollback().await?;

    let mut txn = begin(&cluster).await?;
    let row_li = store
      .scan(&mut txn, None, None, 100, &[ColId::new(2)])
      .await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0].1[0].1, OwnedDatum::Text("alpha".into()));
    txn.rollback().await?;
    Ok(())
  })
}

/// GcPd wrapper that records every barrier identifier of a flashback.
struct RecordingPd<'a> {
  inner: &'a MockCluster,
  set_li: RefCell<Vec<String>>,
  del_li: RefCell<Vec<String>>,
}

impl<'a> RecordingPd<'a> {
  fn new(inner: &'a MockCluster) -> Self {
    Self {
      inner,
      set_li: RefCell::new(Vec::new()),
      del_li: RefCell::new(Vec::new()),
    }
  }
}

impl GcPd for RecordingPd<'_> {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    self.inner.get_gc_state(keyspace_id).await
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    self.inner.advance_txn_safe_point(keyspace_id, target).await
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    self.set_li.borrow_mut().push(barrier_id.to_owned());
    self
      .inner
      .set_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_second)
      .await
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<GcBarrier> {
    self.del_li.borrow_mut().push(barrier_id.to_owned());
    self.inner.delete_gc_barrier(keyspace_id, barrier_id).await
  }
}

#[test]
fn shared_flashback_uses_a_unique_barrier_and_removes_it() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 11, 2304, Some(2));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_n(1, "alpha"))?;
    txn.commit().await?;
    let target_ts = cluster.tso_one();
    let mut txn = begin(&cluster).await?;
    store
      .update(&mut txn, &Handle::Int(1), &row_n(1, "beta"))
      .await?;
    txn.commit().await?;
    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let pd = RecordingPd::new(&cluster);
    executor
      .flashback_shared(&pd, &meta, target_ts, call(&abort))
      .await?;
    executor
      .flashback_shared(&pd, &meta, target_ts, call(&abort))
      .await?;
    let set_li = pd.set_li.borrow().clone();
    let del_li = pd.del_li.borrow().clone();
    assert_eq!(set_li.len(), 2);
    assert_eq!(del_li.as_slice(), set_li.as_slice());
    assert_ne!(set_li[0], set_li[1]);
    let keyspace_id = cluster.codec("anydb")?.id().get();
    for barrier_id in set_li.iter() {
      assert!(barrier_id.starts_with(&format!("anydb_ks{keyspace_id}_sys_node_")));
    }
    let state = cluster.get_gc_state(keyspace_id).await?;
    assert!(state.barrier_li.is_empty());
    Ok(())
  })
}

#[derive(Default)]
struct RecordingHook {
  prepare_n: Cell<u32>,
  flashback_n: Cell<u32>,
}

impl RegionFlashbackHook for RecordingHook {
  async fn prepare(
    &mut self,
    _phys_table_id: i64,
    _target_ts: u64,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> DdlResult<()> {
    self.prepare_n.set(self.prepare_n.get() + 1);
    Ok(())
  }

  async fn flashback(
    &mut self,
    _phys_table_id: i64,
    _target_ts: u64,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> DdlResult<u64> {
    self.flashback_n.set(self.flashback_n.get() + 1);
    Ok(1)
  }
}

#[test]
fn isolated_flashback_requires_admin_and_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    coordinator
      .advance(&cluster, 20, 600, TimeoutBudget::empty(), Some(&abort))
      .await?;
    let meta = table_meta(1, 10, 1024, None);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let mut hook = RecordingHook::default();
    let abort = abort_token();
    let err = executor
      .flashback_isolated(
        &cluster,
        &meta,
        FlashbackTarget {
          target_ts: 10,
          authorized: true,
        },
        &mut hook,
        call(&abort),
      )
      .await
      .err()
      .ok_or("expected safe-point rejection")?;
    assert_eq!(err.sqlstate(), "0A000");
    let err = executor
      .flashback_isolated(
        &cluster,
        &meta,
        FlashbackTarget {
          target_ts: 30,
          authorized: false,
        },
        &mut hook,
        call(&abort),
      )
      .await
      .err()
      .ok_or("expected authorization rejection")?;
    assert_eq!(err.sqlstate(), "42501");
    let outcome = executor
      .flashback_isolated(
        &cluster,
        &meta,
        FlashbackTarget {
          target_ts: 30,
          authorized: true,
        },
        &mut hook,
        call(&abort),
      )
      .await?;
    assert!(outcome.isolated);
    assert_eq!(hook.prepare_n.get(), 1);
    assert_eq!(hook.flashback_n.get(), 1);
    Ok(())
  })
}
