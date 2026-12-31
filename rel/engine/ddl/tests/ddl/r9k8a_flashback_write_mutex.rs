//! Shared flashback write mutex, SSI epoch and auto-increment watermark restore.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{ColId, LeaseOwnerId, NodeId, OwnedDatum, TimeoutBudget};
use anydb_catalog::{
  AUTOID_KIND_COLUMN, Catalog, FIRST_NORMAL_TXID, NodeLease, TableLockAcquire, TableLockHolderId,
  TableLockScope, advisory_owner_raw, autoid_key, db_key, node_lease_key, schema_key,
};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor};
use anydb_index::Handle;
use anydb_spi_kv::{KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, WriteItem};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore, row_prefix, ssi_write_key};
use hio::{MockRuntime, join};
use hio_chan::{
  oneshot,
  oneshot::{OneshotRx, OneshotTx},
};
use hlc_clock::HlcTs;

use super::common::{
  DB_ID, SCHEMA_ID, TestCluster, TestError, TestResult, TestStore, TestTxn, abort_token, backend,
  begin, call, node_lock_owner, row_a, row_n, seed_node_lease, seed_parent, table_meta,
};

/// Store double that parks the flashback on its first user-table scan after lock acquisition.
#[derive(Clone)]
struct PausingScanStore {
  inner: TestStore,
  table_prefix: Vec<u8>,
  entered: Rc<RefCell<Option<OneshotTx<()>>>>,
  release: Rc<RefCell<Option<OneshotRx<()>>>>,
}

impl PausingScanStore {
  async fn gate(&self) {
    if let Some(tx) = self.entered.borrow_mut().take() {
      let _ = tx.send(());
    }
    let release = self.release.borrow_mut().take();
    if let Some(rx) = release {
      let _ = rx.await;
    }
  }
}

impl KvStore for PausingScanStore {
  type Txn = TestTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<anydb_spi_kv::ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if range.start.starts_with(&self.table_prefix) {
      self.gate().await;
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if range.start.starts_with(&self.table_prefix) {
      self.gate().await;
    }
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }
}

#[test]
fn r9k8a_flashback_holds_exclusive_table_lock_and_releases_it() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    seed_node_lease(&backend(&cluster)?, 1).await?;
    let meta = table_meta(1, 40, 40_960);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let abort = abort_token();
    let (entered_tx, entered_rx) = oneshot::channel::<()>();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let pausing = PausingScanStore {
      inner: backend(&cluster)?,
      table_prefix: row_prefix(meta.phys_table_id),
      entered: Rc::new(RefCell::new(Some(entered_tx))),
      release: Rc::new(RefCell::new(Some(release_rx))),
    };
    let executor = DdlExecutor::new(pausing, DEFAULT_DDL_SHARD_CNT, 1)?;
    let budget = TimeoutBudget::empty();
    executor.create_table(&meta, budget).await?;

    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;
    let target_ts = cluster.tso_one().await?;
    let mut txn = begin(&cluster).await?;
    store
      .update(&mut txn, &Handle::Int(1), &row_n(1, "beta"))
      .await?;
    txn.commit().await?;

    let probe_catalog = Catalog::new(backend(&cluster)?)?;
    let scope = TableLockScope {
      org_id: 1,
      db_id: DB_ID,
      table_id: 40,
    };
    let dml_holder = TableLockHolderId {
      holder_id: 7,
      owner_id: LeaseOwnerId::new([7; 16]),
    };

    let flashback = executor.flashback_shared(
      &cluster,
      &meta,
      target_ts,
      node_lock_owner(1)?,
      call(&abort),
    );
    let probe = async {
      let _ = entered_rx.await;
      // A concurrent DML statement requesting ROW EXCLUSIVE (rank 2) must
      // conflict with the flashback's ACCESS EXCLUSIVE holder.
      assert_eq!(
        probe_catalog
          .check_table_lock_conflict(scope, dml_holder, 2, budget)
          .await?,
        TableLockAcquire::Conflict
      );
      assert_eq!(
        probe_catalog
          .acquire_table_lock(scope, dml_holder, 2, budget)
          .await?,
        TableLockAcquire::Conflict
      );
      let _ = release_tx.send(());
      Ok::<(), TestError>(())
    };
    let (outcome, probe_result) = join(flashback, probe).await;
    probe_result?;
    let outcome = outcome?;
    assert_eq!(outcome.applied_n, 1);
    assert_eq!(outcome.deleted_n, 0);

    // The lock must be released after the flashback returns.
    assert_eq!(
      probe_catalog
        .check_table_lock_conflict(scope, dml_holder, 2, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(
      probe_catalog
        .acquire_table_lock(scope, dml_holder, 2, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert!(
      probe_catalog
        .release_table_lock(scope, dml_holder, 2, budget)
        .await?
    );

    let mut txn = begin(&cluster).await?;
    let restored = store
      .get(&mut txn, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("missing restored row")?;
    assert_eq!(restored[0].1, OwnedDatum::Text("alpha".into()));
    txn.rollback().await?;

    // A write accepted after the lock release must persist, not be overwritten.
    let mut txn = begin(&cluster).await?;
    store
      .update(&mut txn, &Handle::Int(1), &row_n(1, "gamma"))
      .await?;
    txn.commit().await?;
    let mut txn = begin(&cluster).await?;
    let latest = store
      .get(&mut txn, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("missing post-flashback row")?;
    assert_eq!(latest[0].1, OwnedDatum::Text("gamma".into()));
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn flashback_restores_sys_autoid_on_control_plane_keyspace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let sys_codec = cluster.codec("anydb")?;
    let data_codec = cluster.add_keyspace("anydb_pg")?;
    let sys = backend(&cluster)?;
    let data = cluster.scoped(data_codec.clone());
    let budget = TimeoutBudget::empty();
    let data_catalog = Catalog::new(data.clone())?;
    let sys_catalog = Catalog::new(sys.clone())?;
    seed_node_lease(&data, 1).await?;
    data_catalog
      .put_raw(&db_key(1, DB_ID), b"db", budget)
      .await?;
    data_catalog
      .put_raw(&schema_key(1, DB_ID, SCHEMA_ID), b"schema", budget)
      .await?;
    let meta = table_meta(1, 41, 41_984);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let executor = DdlExecutor::new(data.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_keyspace(data_codec)
      .with_sys_backend(sys.clone())?
      .with_sys_keyspace(sys_codec);
    executor.create_table(&meta, budget).await?;

    let mut txn = SqlTxn::begin(data.clone(), SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;
    let auto = autoid_key(1, DB_ID, AUTOID_KIND_COLUMN, 41, 1);
    sys_catalog
      .put_raw(&auto, &5_i64.to_be_bytes(), budget)
      .await?;
    let target_ts = cluster.tso_one().await?;

    let mut txn = SqlTxn::begin(data.clone(), SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    store
      .update(&mut txn, &Handle::Int(1), &row_n(1, "beta"))
      .await?;
    txn.commit().await?;
    let auto_extra = autoid_key(1, DB_ID, AUTOID_KIND_COLUMN, 41, 2);
    sys_catalog
      .put_raw_li(
        &[
          (auto.clone(), 15_i64.to_be_bytes().to_vec()),
          (auto_extra.clone(), 30_i64.to_be_bytes().to_vec()),
        ],
        budget,
      )
      .await?;

    let abort = abort_token();
    executor
      .flashback_shared(
        &cluster,
        &meta,
        target_ts,
        node_lock_owner(1)?,
        call(&abort),
      )
      .await?;

    assert_eq!(
      sys_catalog.get_raw(&auto, budget).await?,
      Some(5_i64.to_be_bytes().to_vec()),
      "SYS_AUTOID on the control-plane keyspace must be restored"
    );
    assert!(
      sys_catalog.get_raw(&auto_extra, budget).await?.is_none(),
      "auto-id rows written after the target TSO must be removed"
    );
    let mut txn = SqlTxn::begin(data.clone(), SqlTxnCfg::new()).await?;
    let restored = store
      .get(&mut txn, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("missing row")?;
    assert_eq!(restored[0].1, OwnedDatum::Text("alpha".into()));
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn r9k8a_flashback_restores_ssi_epochs_and_autoid_watermarks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    seed_node_lease(&backend(&cluster)?, 1).await?;
    let meta = table_meta(1, 41, 41_984);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let budget = TimeoutBudget::empty();
    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, budget).await?;

    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;
    let ssi_key = ssi_write_key(meta.phys_table_id, &store.row_key(&Handle::Int(1)));
    let raw_ssi_key = ssi_write_key(meta.phys_table_id, b"raw-epoch");
    let auto_a = autoid_key(1, DB_ID, AUTOID_KIND_COLUMN, meta.table_id.get(), 1);
    let auto_b = autoid_key(1, DB_ID, AUTOID_KIND_COLUMN, meta.table_id.get(), 2);
    let auto_c = autoid_key(1, DB_ID, AUTOID_KIND_COLUMN, meta.table_id.get(), 3);
    let auto_peer = autoid_key(1, DB_ID, AUTOID_KIND_COLUMN, meta.table_id.get() + 1, 1);
    catalog
      .put_raw_li(
        &[
          (ssi_key.clone(), 11_u64.to_be_bytes().to_vec()),
          (raw_ssi_key.clone(), 12_u64.to_be_bytes().to_vec()),
          (auto_a.clone(), 5_i64.to_be_bytes().to_vec()),
          (auto_b.clone(), 9_i64.to_be_bytes().to_vec()),
          (auto_peer.clone(), 77_i64.to_be_bytes().to_vec()),
        ],
        budget,
      )
      .await?;
    let target_ts = cluster.tso_one().await?;

    let extra_ssi_key = ssi_write_key(meta.phys_table_id, b"after-target");
    catalog
      .put_raw_li(
        &[
          (ssi_key.clone(), 21_u64.to_be_bytes().to_vec()),
          (extra_ssi_key.clone(), 22_u64.to_be_bytes().to_vec()),
          (auto_a.clone(), 15_i64.to_be_bytes().to_vec()),
          (auto_c.clone(), 30_i64.to_be_bytes().to_vec()),
          (auto_peer.clone(), 88_i64.to_be_bytes().to_vec()),
        ],
        budget,
      )
      .await?;
    catalog
      .delete_raw_li(&[raw_ssi_key.clone(), auto_b.clone()], budget)
      .await?;

    executor
      .flashback_shared(
        &cluster,
        &meta,
        target_ts,
        node_lock_owner(1)?,
        call(&abort),
      )
      .await?;

    assert_eq!(
      catalog.get_raw(&ssi_key, budget).await?,
      Some(11_u64.to_be_bytes().to_vec())
    );
    assert_eq!(
      catalog.get_raw(&raw_ssi_key, budget).await?,
      Some(12_u64.to_be_bytes().to_vec())
    );
    assert!(
      catalog.get_raw(&extra_ssi_key, budget).await?.is_none(),
      "an SSI epoch created after the target must be removed"
    );
    assert_eq!(
      catalog.get_raw(&auto_a, budget).await?,
      Some(5_i64.to_be_bytes().to_vec())
    );
    assert_eq!(
      catalog.get_raw(&auto_b, budget).await?,
      Some(9_i64.to_be_bytes().to_vec())
    );
    assert!(
      catalog.get_raw(&auto_c, budget).await?.is_none(),
      "an auto-increment watermark created after the target must be removed"
    );
    assert_eq!(
      catalog.get_raw(&auto_peer, budget).await?,
      Some(88_i64.to_be_bytes().to_vec()),
      "another table's auto-increment watermark must stay untouched"
    );
    Ok(())
  }))
}

#[test]
fn r10k18_dead_node_flashback_lock_is_reclaimed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 42, 43_008);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let abort = abort_token();
    let (entered_tx, entered_rx) = oneshot::channel::<()>();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let pausing = PausingScanStore {
      inner: backend(&cluster)?,
      table_prefix: row_prefix(meta.phys_table_id),
      entered: Rc::new(RefCell::new(Some(entered_tx))),
      release: Rc::new(RefCell::new(Some(release_rx))),
    };
    let executor = DdlExecutor::new(pausing, DEFAULT_DDL_SHARD_CNT, 1)?;
    let budget = TimeoutBudget::empty();
    executor.create_table(&meta, budget).await?;

    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;
    let target_ts = cluster.tso_one().await?;
    let mut txn = begin(&cluster).await?;
    store
      .update(&mut txn, &Handle::Int(1), &row_n(1, "beta"))
      .await?;
    txn.commit().await?;

    let node1 = NodeId::new(1).ok_or("invalid node id")?;
    let node2 = NodeId::new(2).ok_or("invalid node id")?;
    let owner1 = advisory_owner_raw(node1, 0);
    let owner2 = advisory_owner_raw(node2, 0);
    let catalog = Catalog::new(backend(&cluster)?)?;
    let lease_key = node_lease_key(node1.get());
    let live_lease = NodeLease {
      node_id: node1,
      owner_id: owner1,
      expire_ts_ms: u64::MAX,
      applied_control_ts: 0,
      oldest_active_start_ts: 0,
    };
    catalog
      .put_raw(&lease_key, &live_lease.encode(), budget)
      .await?;

    let flashback = executor.flashback_shared(&cluster, &meta, target_ts, owner1, call(&abort));
    let probe = async {
      let _ = entered_rx.await;
      let scope = TableLockScope {
        org_id: 1,
        db_id: DB_ID,
        table_id: 42,
      };
      let holder = TableLockHolderId {
        holder_id: 9,
        owner_id: owner2,
      };
      // While node 1's lease is alive, node 2 cannot take over the lock.
      assert_eq!(
        catalog
          .check_table_lock_conflict(scope, holder, 2, budget)
          .await?,
        TableLockAcquire::Conflict
      );
      assert_eq!(
        catalog.acquire_table_lock(scope, holder, 2, budget).await?,
        TableLockAcquire::Conflict
      );
      // Simulate node 1 crashing: its node lease expires while the lock stays.
      let dead_lease = NodeLease {
        expire_ts_ms: 0,
        ..live_lease
      };
      catalog
        .put_raw(&lease_key, &dead_lease.encode(), budget)
        .await?;
      assert_eq!(
        catalog
          .check_table_lock_conflict(scope, holder, 2, budget)
          .await?,
        TableLockAcquire::Acquired
      );
      assert_eq!(
        catalog.acquire_table_lock(scope, holder, 2, budget).await?,
        TableLockAcquire::Acquired,
        "node 2 must reclaim the orphaned flashback lock"
      );
      assert!(
        catalog.release_table_lock(scope, holder, 2, budget).await?,
        "node 2 must release the reclaimed lock"
      );
      let _ = release_tx.send(());
      Ok::<(), TestError>(())
    };
    let (outcome, probe_result) = join(flashback, probe).await;
    probe_result?;
    outcome?;

    // The table accepts normal reads and writes after reclamation.
    let mut txn = begin(&cluster).await?;
    store
      .update(&mut txn, &Handle::Int(1), &row_n(1, "gamma"))
      .await?;
    txn.commit().await?;
    let mut txn = begin(&cluster).await?;
    let latest = store
      .get(&mut txn, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("missing row")?;
    assert_eq!(latest[0].1, OwnedDatum::Text("gamma".into()));
    txn.rollback().await?;
    Ok(())
  }))
}
