//! Batched pessimistic reads: `batch_get_for_update` on the transaction and
//! the table store.
use core::slice::from_ref;
use std::{cell::Cell, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, LockStrength, LockWait, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId,
  TierPolicy, TimeoutKind,
};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg, TableStore, TxnStateTag};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Error>;

#[derive(Clone)]
struct CountingLockStore {
  inner: ScopedMemKvStore,
  lock_calls: Rc<Cell<usize>>,
}

struct CountingLockTxn {
  inner: ScopedMemKvTxn,
  lock_calls: Rc<Cell<usize>>,
}

impl KvTxn for CountingLockTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }
  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }
  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }
  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }
  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }
  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }
  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }
  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }
  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }
  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.lock_calls.set(self.lock_calls.get() + 1);
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }
  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }
  async fn commit(self, deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    self.inner.commit(deadline).await
  }
  async fn commit_fenced(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit_fenced(fence_li, deadline).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for CountingLockStore {
  type Txn = CountingLockTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }
  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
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
  ) -> KvResult<Option<VersionedVal>> {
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
    self.inner.scan(range, read_ts, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }
  async fn write_batch(
    &self,
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(item_li, deadline).await
  }
  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self
      .inner
      .write_batch_fenced(fence_li, item_li, deadline)
      .await
  }
  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }
  async fn delete_range_fenced(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range_fenced(fence_li, start, end, deadline)
      .await
  }
  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(CountingLockTxn {
      inner: self.inner.begin(deadline).await?,
      lock_calls: Rc::clone(&self.lock_calls),
    })
  }
}

async fn assert_key_locked(cluster: &MockKvCluster, key: &[u8], expected: bool) -> TestResult {
  let mut probe = begin(cluster, SqlTxnCfg::new().pessimistic()).await?;
  let res = probe
    .lock_key_li(&[key.to_vec()], LockStrength::Update, LockWait::NoWait)
    .await;
  let _ = probe.rollback().await;
  if expected {
    assert!(matches!(res, Err(Error::LockUnavailable(_))), "{res:?}");
  } else {
    assert!(res.is_ok(), "{res:?}");
  }
  Ok(())
}

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

async fn begin(cluster: &MockKvCluster, cfg: SqlTxnCfg) -> Result<SqlTxn<ScopedMemKvStore>, Error> {
  let store = cluster.scoped_by_name("anydb")?;
  let mut txn = SqlTxn::begin(store, cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

fn projection() -> Vec<ColId> {
  vec![ColId::new(1), ColId::new(2)]
}

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn err_of<T>(result: Result<T, Error>, what: &'static str) -> Result<Error, Error> {
  result.err().ok_or(Error::Unsupported(what))
}

async fn seed(cluster: &MockKvCluster, store: &TableStore) -> TestResult {
  let mut txn = begin(cluster, SqlTxnCfg::new()).await?;
  store.insert(&mut txn, &Handle::Int(1), &row(1, "alpha"))?;
  store.insert(&mut txn, &Handle::Int(2), &row(2, "beta"))?;
  txn.commit().await?;
  Ok(())
}

#[test]
fn batch_get_for_update_locks_and_returns_committed_rows() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let key_li = vec![
      store.row_key(&Handle::Int(1)),
      store.row_key(&Handle::Int(2)),
    ];
    let value_li = txn
      .batch_get_for_update(&key_li, LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(value_li.len(), 2);
    assert!(value_li.iter().all(Option::is_some));
    for key in &key_li {
      assert_key_locked(&cluster, key, true).await?;
      assert_eq!(txn.first_locked_depth(key), Some(0));
    }
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn batch_get_for_update_returns_missing_and_overlay_values() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    store.insert(&mut txn, &Handle::Int(1), &row(1, "alpha"))?;
    let key_li = vec![
      store.row_key(&Handle::Int(1)),
      store.row_key(&Handle::Int(9)),
    ];
    let value_li = txn
      .batch_get_for_update(&key_li, LockStrength::Update, LockWait::Block)
      .await?;
    let Some(raw) = value_li[0].as_deref() else {
      return Err(Error::Unsupported("the overlay row must be returned"));
    };
    let decoded = store.decode(
      raw,
      &projection(),
      anydb_tuple::RowKeyAad::new(txn.keyspace_id(), &key_li[0]),
    )?;
    assert_eq!(decoded[1].1, OwnedDatum::Text("alpha".into()));
    assert!(value_li[1].is_none());
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn batch_get_for_update_skips_a_locked_key() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let key_1 = store.row_key(&Handle::Int(1));
    let key_2 = store.row_key(&Handle::Int(2));
    owner
      .get_for_update(&key_1, LockStrength::Update, LockWait::Block)
      .await?;
    let mut reader = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let value_li = reader
      .batch_get_for_update(
        &[key_1.clone(), key_2.clone()],
        LockStrength::Update,
        LockWait::SkipLocked,
      )
      .await?;
    assert!(value_li[0].is_none(), "the owned key must be skipped");
    assert!(value_li[1].is_some(), "the free key must be locked");
    assert_eq!(reader.first_locked_depth(&key_2), Some(0));
    assert_eq!(reader.first_locked_depth(&key_1), None);
    reader.rollback().await?;
    owner.rollback().await?;
    Ok(())
  })
}

#[test]
fn batch_get_for_update_empty_input_respects_txn_state() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let mut active = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let empty = active
      .batch_get_for_update(&[], LockStrength::Update, LockWait::Block)
      .await?;
    assert!(empty.is_empty());

    let key = store.row_key(&Handle::Int(1));
    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    owner
      .get_for_update(&key, LockStrength::Update, LockWait::Block)
      .await?;
    active
      .get_for_update(&key, LockStrength::Update, LockWait::NoWait)
      .await
      .err()
      .ok_or(Error::Unsupported("expected lock conflict"))?;
    assert_eq!(active.state_tag(), TxnStateTag::Failed);
    let err = err_of(
      active
        .batch_get_for_update(&[], LockStrength::Update, LockWait::Block)
        .await,
      "a failed transaction must reject an empty batch",
    )?;
    assert_eq!(err.sqlstate(), "25P02");

    let mut idle = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    idle.rollback().await?;
    let err = err_of(
      idle
        .batch_get_for_update(&[], LockStrength::Update, LockWait::Block)
        .await,
      "an idle transaction must reject an empty batch",
    )?;
    assert_eq!(err.sqlstate(), "25001");

    active.rollback().await?;
    owner.rollback().await?;
    Ok(())
  })
}

#[test]
fn batch_get_for_update_deduplicates_repeated_keys() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key_1 = store.row_key(&Handle::Int(1));
    let key_2 = store.row_key(&Handle::Int(2));
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let value_li = txn
      .batch_get_for_update(
        &[key_1.clone(), key_1.clone(), key_2],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    assert_eq!(value_li.len(), 3);
    assert_eq!(value_li[0], value_li[1]);
    assert!(value_li[0].is_some() && value_li[2].is_some());
    // Two unique keys, so exactly two locks.
    assert_eq!(cluster.store().active_lock_cnt(), 2);
    txn.rollback().await?;

    // Overlay duplicates lock and return one value as well.
    let mut overlay_txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    overlay_txn.put(&key_1, b"pending")?;
    let value_li = overlay_txn
      .batch_get_for_update(
        &[key_1.clone(), key_1.clone(), key_1],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    assert_eq!(value_li, vec![Some(b"pending".to_vec()); 3]);
    assert_eq!(cluster.store().active_lock_cnt(), 1);
    overlay_txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn batch_get_for_update_deduplicates_skip_locked_keys() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key_1 = store.row_key(&Handle::Int(1));
    let key_2 = store.row_key(&Handle::Int(2));
    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    owner
      .get_for_update(&key_1, LockStrength::Update, LockWait::Block)
      .await?;
    let mut reader = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let value_li = reader
      .batch_get_for_update(
        &[key_1.clone(), key_1, key_2.clone(), key_2],
        LockStrength::Update,
        LockWait::SkipLocked,
      )
      .await?;
    assert_eq!(value_li.len(), 4);
    // A duplicate locked key never tears into `[None, Some(..)]`.
    assert!(value_li[0].is_none() && value_li[1].is_none());
    assert!(value_li[2].is_some() && value_li[3].is_some());
    assert_eq!(value_li[2], value_li[3]);
    // Only the unique free key is locked (plus owner's key_1 = 2).
    assert_eq!(cluster.store().active_lock_cnt(), 2);
    reader.rollback().await?;
    owner.rollback().await?;
    Ok(())
  })
}

#[test]
fn batch_get_for_update_overlay_delete_returns_none_and_locks() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key = store.row_key(&Handle::Int(1));
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    txn.delete(&key)?;
    let value_li = txn
      .batch_get_for_update(from_ref(&key), LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(value_li, vec![None]);
    assert_key_locked(&cluster, &key, true).await?;
    assert_eq!(txn.first_locked_depth(&key), Some(0));
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn batch_get_for_update_no_wait_conflict_leaves_no_partial_lock() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key_1 = store.row_key(&Handle::Int(1));
    let key_2 = store.row_key(&Handle::Int(2));
    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    owner
      .get_for_update(&key_1, LockStrength::Update, LockWait::Block)
      .await?;
    let mut reader = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let err = err_of(
      reader
        .batch_get_for_update(
          &[key_2.clone(), key_1.clone()],
          LockStrength::Update,
          LockWait::NoWait,
        )
        .await,
      "expected a no-wait conflict",
    )?;
    assert_eq!(err.sqlstate(), "55P03");
    assert_eq!(reader.state_tag(), TxnStateTag::Failed);
    // The free key must not stay locked by the failed batch.
    assert_key_locked(&cluster, &key_2, false).await?;
    assert_key_locked(&cluster, &key_1, true).await?;
    reader.rollback().await?;
    owner.rollback().await?;
    Ok(())
  })
}

#[test]
fn batch_get_for_update_block_times_out() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key = store.row_key(&Handle::Int(1));
    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    owner
      .get_for_update(&key, LockStrength::Update, LockWait::Block)
      .await?;
    let cfg = SqlTxnCfg::new().pessimistic().with_lock_wait_ms(20);
    let mut reader = begin(&cluster, cfg).await?;
    let err = err_of(
      reader
        .batch_get_for_update(from_ref(&key), LockStrength::Update, LockWait::Block)
        .await,
      "expected a lock wait timeout",
    )?;
    assert_eq!(err.sqlstate(), "55P03");
    assert_eq!(err.timeout_kind(), Some(TimeoutKind::Lock));
    assert_eq!(reader.state_tag(), TxnStateTag::Failed);
    reader.rollback().await?;
    owner.rollback().await?;
    Ok(())
  })
}

#[test]
fn batch_get_for_update_isolation_reveals_or_rejects_newer_commit() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let key = b"iso-key".to_vec();
    let mut seeder = begin(&cluster, SqlTxnCfg::new()).await?;
    seeder.put(&key, b"old")?;
    seeder.commit().await?;

    // Read committed returns the newer committed payload.
    let rc_cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::ReadCommitted);
    let mut rc = begin(&cluster, rc_cfg).await?;
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    writer.put(&key, b"new")?;
    writer.commit().await?;
    let value_li = rc
      .batch_get_for_update(from_ref(&key), LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(value_li, vec![Some(b"new".to_vec())]);
    rc.rollback().await?;

    for isolation in [IsolationLevel::RepeatableRead, IsolationLevel::Serializable] {
      let cfg = SqlTxnCfg::new().pessimistic().with_isolation(isolation);
      let mut reader = begin(&cluster, cfg).await?;
      let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
      let next_val = format!("newer-{isolation:?}");
      writer.put(&key, next_val.as_bytes())?;
      writer.commit().await?;
      let err = err_of(
        reader
          .batch_get_for_update(from_ref(&key), LockStrength::Update, LockWait::Block)
          .await,
        "repeatable read and serializable must reject a newer commit",
      )?;
      assert_eq!(err.sqlstate(), "40001");
      assert_eq!(reader.state_tag(), TxnStateTag::Failed);
      reader.rollback().await?;
    }
    Ok(())
  })
}

#[test]
fn serializable_skip_locked_commits_without_read_set_pollution() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key_1 = store.row_key(&Handle::Int(1));
    let key_2 = store.row_key(&Handle::Int(2));
    let cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::Serializable);
    let mut owner = begin(&cluster, cfg.clone()).await?;
    owner
      .get_for_update(&key_1, LockStrength::Update, LockWait::Block)
      .await?;
    owner.put(&key_1, b"updated")?;

    let mut reader = begin(&cluster, cfg).await?;
    let value_li = reader
      .batch_get_for_update(
        &[key_1.clone(), key_2],
        LockStrength::Update,
        LockWait::SkipLocked,
      )
      .await?;
    assert!(value_li[0].is_none(), "the owned key must be skipped");
    assert!(value_li[1].is_some(), "the free key must be locked");

    // The skipped key changed after the reader snapshot; committing must not
    // report a serialization failure for a key it never locked.
    owner.commit().await?;
    reader.commit().await?;
    Ok(())
  })
}

#[test]
fn batch_get_for_update_shared_strengths_coexist() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let key = b"share-key".to_vec();
    let mut first = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let mut second = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    first
      .batch_get_for_update(from_ref(&key), LockStrength::Share, LockWait::Block)
      .await?;
    second
      .batch_get_for_update(from_ref(&key), LockStrength::KeyShare, LockWait::Block)
      .await?;
    assert_eq!(cluster.store().active_lock_cnt(), 1);

    let mut writer = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let err = err_of(
      writer
        .batch_get_for_update(from_ref(&key), LockStrength::Update, LockWait::NoWait)
        .await,
      "an exclusive lock must conflict with shared holders",
    )?;
    assert_eq!(err.sqlstate(), "55P03");
    assert_eq!(writer.state_tag(), TxnStateTag::Failed);
    writer.rollback().await?;
    first.rollback().await?;
    second.rollback().await?;
    Ok(())
  })
}

#[test]
fn batch_get_for_update_savepoint_releases_inner_locks() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let outer = b"outer-batch".to_vec();
    let inner_1 = b"inner-batch-1".to_vec();
    let inner_2 = b"inner-batch-2".to_vec();
    txn
      .batch_get_for_update(from_ref(&outer), LockStrength::Update, LockWait::Block)
      .await?;
    txn.savepoint("s")?;
    txn
      .batch_get_for_update(
        &[inner_1.clone(), inner_2.clone()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    let report = txn.rollback_to_savepoint("s").await?;
    assert_eq!(report.released_lock_n, 2);
    assert_eq!(txn.first_locked_depth(&outer), Some(0));
    assert_eq!(txn.first_locked_depth(&inner_1), None);
    assert_eq!(txn.first_locked_depth(&inner_2), None);
    assert_key_locked(&cluster, &outer, true).await?;
    assert_key_locked(&cluster, &inner_1, false).await?;
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn failed_inner_batch_marks_the_outer_lock_lost() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let cfg = SqlTxnCfg::new().pessimistic();
    let key = b"share-outer".to_vec();
    let mut owner = begin(&cluster, cfg.clone()).await?;
    let mut other = begin(&cluster, cfg).await?;
    owner
      .batch_get_for_update(from_ref(&key), LockStrength::Share, LockWait::Block)
      .await?;
    other
      .batch_get_for_update(from_ref(&key), LockStrength::Share, LockWait::Block)
      .await?;
    owner.savepoint("inner")?;
    let err = err_of(
      owner
        .batch_get_for_update(from_ref(&key), LockStrength::Update, LockWait::NoWait)
        .await,
      "expected an upgrade conflict",
    )?;
    assert_eq!(err.sqlstate(), "55P03");
    assert_eq!(owner.state_tag(), TxnStateTag::Failed);
    let err = err_of(
      owner.rollback_to_savepoint("inner").await,
      "expected a lost outer lock",
    )?;
    assert_eq!(err.sqlstate(), "40001");
    owner.rollback().await?;
    other.rollback().await?;
    Ok(())
  })
}

#[test]
fn batch_get_for_update_skip_locked_bisects_a_wide_batch() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let key_li: Vec<Vec<u8>> = (0..6_u8)
      .map(|index| format!("bisect-{index}").into_bytes())
      .collect();
    let mut seeder = begin(&cluster, SqlTxnCfg::new()).await?;
    for (index, key) in key_li.iter().enumerate() {
      seeder.put(key, &[u8::try_from(index).unwrap_or(0)])?;
    }
    seeder.commit().await?;

    let mut owner = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    for key in [&key_li[1], &key_li[4]] {
      owner
        .get_for_update(key, LockStrength::Update, LockWait::Block)
        .await?;
    }
    let mut reader = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let value_li = reader
      .batch_get_for_update(&key_li, LockStrength::Update, LockWait::SkipLocked)
      .await?;
    assert_eq!(value_li.len(), key_li.len());
    assert!(value_li[1].is_none() && value_li[4].is_none());
    for index in [0, 2, 3, 5] {
      assert!(value_li[index].is_some(), "key {index} must be fetched");
    }
    // Bisection isolates the two held keys and locks the other four (plus owner's 2 = 6).
    assert_eq!(cluster.store().active_lock_cnt(), 6);
    reader.rollback().await?;
    owner.rollback().await?;
    Ok(())
  })
}

#[test]
fn batch_get_for_update_row_li_locks_rows_in_one_call() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let key_li = vec![
      store.row_key(&Handle::Int(1)),
      store.row_key(&Handle::Int(2)),
    ];
    let lock_calls = Rc::new(Cell::new(0));
    let counting = CountingLockStore {
      inner: cluster.scoped_by_name("anydb")?,
      lock_calls: Rc::clone(&lock_calls),
    };
    let mut txn = SqlTxn::begin(counting, SqlTxnCfg::new().pessimistic()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    let before = lock_calls.get();
    let value_li = txn
      .batch_get_for_update_row_li(&key_li, LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(lock_calls.get() - before, 1);
    assert_eq!(value_li.len(), 2);
    assert!(value_li.iter().all(Option::is_some));
    // Only the two row keys are locked (no separate `b'u'` owner keys).
    assert_eq!(cluster.store().active_lock_cnt(), 2);
    let raw = value_li[0]
      .as_deref()
      .ok_or(Error::Unsupported("missing row"))?;
    let before = lock_calls.get();
    let updated = store
      .update_with_old(&mut txn, &Handle::Int(1), &row(1, "changed"), Some(raw))
      .await?;
    assert!(updated);
    // In-memory byte delta accounting removes any further lock round trip.
    assert_eq!(lock_calls.get(), before);
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn table_store_batch_get_for_update_decodes_rows() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &store).await?;
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let row_li = store
      .batch_get_for_update(&mut txn, &[Handle::Int(2), Handle::Int(7)], &projection())
      .await?;
    assert_eq!(row_li.len(), 2);
    let Some(found) = row_li[0].as_ref() else {
      return Err(Error::Unsupported("the existing row must be returned"));
    };
    assert_eq!(found[1].1, OwnedDatum::Text("beta".into()));
    assert!(row_li[1].is_none());
    txn.rollback().await?;
    Ok(())
  })
}
