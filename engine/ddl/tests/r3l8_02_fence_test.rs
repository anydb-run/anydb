//! Regression tests for `R3L8_02`:
//! 1. `validate_ddl_write_fences` matches full `(org_id, db_id, schema_id, table_id)` quad
//!    so cross-org/db/schema tables sharing `table_id` neither falsely abort nor mask mismatches.
//! 2. `verify_committed_rows_unchanged` checks `abort` per page/scan and immediately releases
//!    the `table_ddl_fence_key` exclusive lock.

use std::{cell::Cell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget, TimeoutKind,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta, ReplicaIdentity,
  SchemaFence, TableMeta, db_key, obj_key, schema_key,
};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, Error as DdlError, TxnIndexReq, load_table,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore, row_prefix, ssi_table_range};
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn expected_ddl_fence_key(phys_table_id: i64) -> Vec<u8> {
  let (mut key, _) = ssi_table_range(phys_table_id).to_kv_bounds();
  if let Some(last) = key.last_mut() {
    *last = 0x01;
  }
  key
}

fn make_table_meta(
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
  phys_table_id: i64,
  table_version: u64,
) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(org_id),
    db_id: DatabaseId::new(db_id),
    schema_id: SchemaId::new(schema_id),
    table_id: TableId::new(table_id),
    name: format!("t_{org_id}_{db_id}_{schema_id}_{table_id}").into(),
    pg_oid: FIRST_USER_OID + phys_table_id as u32,
    phys_table_id,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "v", SqlType::Text),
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

async fn seed_parent(kv: &ScopedMemKvStore, org_id: u64, db_id: u64, schema_id: u64) -> TestResult {
  let catalog = Catalog::new(kv.clone())?;
  let budget = TimeoutBudget::empty();
  let database = DatabaseMeta {
    db_id: DatabaseId::new(db_id),
    name: format!("db_{org_id}_{db_id}").into(),
    ..DatabaseMeta::default()
  };
  catalog
    .put_raw(&db_key(org_id, db_id), &database.encode()?, budget)
    .await?;
  catalog
    .put_raw(&schema_key(org_id, db_id, schema_id), b"schema", budget)
    .await?;
  Ok(())
}

#[derive(Clone)]
struct VerifyAbortStore {
  inner: ScopedMemKvStore,
  row_prefix: Vec<u8>,
  fence_key: Vec<u8>,
  verify_scan_cnt: Rc<Cell<usize>>,
  abort_on_verify_scan: Rc<Cell<usize>>,
  abort_src: Rc<AbortSource>,
  exclusive_lock_cnt: Rc<Cell<usize>>,
  unlock_cnt: Rc<Cell<usize>>,
  lock_held: Rc<Cell<bool>>,
}

struct VerifyAbortTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  fence_key: Vec<u8>,
  exclusive_lock_cnt: Rc<Cell<usize>>,
  unlock_cnt: Rc<Cell<usize>>,
  lock_held: Rc<Cell<bool>>,
}

impl KvTxn for VerifyAbortTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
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

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await?;
    if matches!(mode, LockMode::Exclusive) && key_li.contains(&self.fence_key.as_slice()) {
      self
        .exclusive_lock_cnt
        .set(self.exclusive_lock_cnt.get().saturating_add(1));
      self.lock_held.set(true);
    }
    Ok(())
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await?;
    if key_li.contains(&self.fence_key.as_slice()) {
      self.unlock_cnt.set(self.unlock_cnt.get().saturating_add(1));
      self.lock_held.set(false);
    }
    Ok(())
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for VerifyAbortStore {
  type Txn = VerifyAbortTxn;

  fn epoch(&self) -> Epoch {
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
    if range.start.starts_with(&self.row_prefix) {
      let next = self.verify_scan_cnt.get().saturating_add(1);
      self.verify_scan_cnt.set(next);
      if next == self.abort_on_verify_scan.get() {
        self.abort_src.abort();
      }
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
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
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
    let inner = self.inner.begin(deadline).await?;
    Ok(VerifyAbortTxn {
      inner,
      fence_key: self.fence_key.clone(),
      exclusive_lock_cnt: Rc::clone(&self.exclusive_lock_cnt),
      unlock_cnt: Rc::clone(&self.unlock_cnt),
      lock_held: Rc::clone(&self.lock_held),
    })
  }
}

#[test]
fn r3l8_02_ddl_write_fence_matches_full_table_quad_without_false_abort_or_masked_mismatch()
-> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&kv, 1, 2, 3).await?;
    seed_parent(&kv, 2, 2, 3).await?;
    seed_parent(&kv, 1, 9, 3).await?;
    seed_parent(&kv, 1, 2, 8).await?;

    let meta_base = make_table_meta(1, 2, 3, 10, 10_001, 1);
    let meta_diff_org = make_table_meta(2, 2, 3, 10, 20_001, 2);
    let meta_diff_db = make_table_meta(1, 9, 3, 10, 30_001, 3);
    let meta_diff_schema = make_table_meta(1, 2, 8, 10, 40_001, 4);

    let executor = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    for meta in [&meta_base, &meta_diff_org, &meta_diff_db, &meta_diff_schema] {
      executor.create_table(meta, TimeoutBudget::empty()).await?;
    }

    // 1. Pinning same table_id across distinct org/db/schema with different versions
    //    must NOT falsely abort a write to `meta_base` (version 1).
    let store_base = TableStore::new(meta_base.clone(), ColId::new(1))?;
    let mut txn_ok = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn_ok.set_write_xid(FIRST_NORMAL_TXID)?;
    txn_ok.set_schema_fence(SchemaFence::from_meta(&meta_diff_org));
    txn_ok.set_schema_fence(SchemaFence::from_meta(&meta_diff_db));
    txn_ok.set_schema_fence(SchemaFence::from_meta(&meta_diff_schema));
    txn_ok.set_schema_fence(SchemaFence::from_meta(&meta_base));
    store_base.insert(
      &mut txn_ok,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text("ok".into())),
      ],
    )?;
    txn_ok.commit().await?;

    let mut reader = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let rows = store_base
      .scan_raw_dir(&mut reader, (None, None), 10, false)
      .await?;
    assert_eq!(rows.len(), 1);
    reader.rollback().await?;

    // 2. Pinning a foreign same-table_id fence (`meta_diff_org`, version 2) BEFORE `meta_base` (version 1)
    //    must NOT mask a real version mismatch on `meta_base` (`write` uses stale/bumped version 2).
    let mut stale_base = meta_base.clone();
    stale_base.table_version = 2;
    let stale_store = TableStore::new(stale_base, ColId::new(1))?;
    let mut txn_mismatch = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn_mismatch.set_write_xid(FIRST_NORMAL_TXID + 1)?;
    txn_mismatch.set_schema_fence(SchemaFence::from_meta(&meta_diff_org));
    txn_mismatch.set_schema_fence(SchemaFence::from_meta(&meta_base));
    stale_store.insert(
      &mut txn_mismatch,
      &Handle::Int(2),
      &[
        (ColId::new(1), OwnedDatum::Int8(2)),
        (ColId::new(2), OwnedDatum::Text("mismatch".into())),
      ],
    )?;
    let err = txn_mismatch
      .commit()
      .await
      .err()
      .ok_or("version mismatch on meta_base must not be masked by meta_diff_org")?;
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  })
}

#[test]
fn r3l8_02_verify_committed_rows_unchanged_aborts_early_and_releases_exclusive_fence_lock()
-> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let base_kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&base_kv, 1, 2, 3).await?;

    let meta = make_table_meta(1, 2, 3, 20, 50_001, 1);
    let setup_exec = DdlExecutor::new(base_kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    setup_exec
      .create_table(&meta, TimeoutBudget::empty())
      .await?;

    // Seed > 1,024 rows (`DDL_ROW_VERIFY_PAGE = 1_024`) so verification spans multiple pages.
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut seed = SqlTxn::begin(base_kv.clone(), SqlTxnCfg::new()).await?;
    seed.set_write_xid(FIRST_NORMAL_TXID)?;
    for id in 1..=1_030_i64 {
      store.insert(
        &mut seed,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text("row".into())),
        ],
      )?;
    }
    seed.commit().await?;

    // Case 1: Abort triggers on page 1's `at_scan` (`scan #1`) -> stops before `at_latest` and unlocks.
    let verify_scan_cnt = Rc::new(Cell::new(0));
    let abort_on_verify_scan = Rc::new(Cell::new(1));
    let abort_src_1 = Rc::new(AbortSource::new());
    let exclusive_lock_cnt = Rc::new(Cell::new(0));
    let unlock_cnt = Rc::new(Cell::new(0));
    let lock_held = Rc::new(Cell::new(false));
    let wrapped = VerifyAbortStore {
      inner: base_kv.clone(),
      row_prefix: row_prefix(meta.phys_table_id),
      fence_key: expected_ddl_fence_key(meta.phys_table_id),
      verify_scan_cnt: Rc::clone(&verify_scan_cnt),
      abort_on_verify_scan: Rc::clone(&abort_on_verify_scan),
      abort_src: Rc::clone(&abort_src_1),
      exclusive_lock_cnt: Rc::clone(&exclusive_lock_cnt),
      unlock_cnt: Rc::clone(&unlock_cnt),
      lock_held: Rc::clone(&lock_held),
    };
    let executor = DdlExecutor::new(wrapped.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;

    let mut txn1 = SqlTxn::begin(wrapped.clone(), SqlTxnCfg::new()).await?;
    let idx_id = IndexId::new(301);
    let tok1 = abort_src_1.token();
    let err1 = executor
      .create_index_in_txn(
        &mut txn1,
        TxnIndexReq {
          meta: &meta,
          index: IndexMeta::new(
            idx_id,
            "idx_abort_1",
            FIRST_USER_OID + 301,
            vec![ColId::new(2)],
          ),
          handle_col: ColId::new(1),
          batch: 64,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &tok1,
        },
      )
      .await
      .err()
      .ok_or("aborted verify_committed_rows_unchanged must fail")?;
    assert!(matches!(err1, DdlError::Timeout(TimeoutKind::Statement)));
    assert_eq!(verify_scan_cnt.get(), 1);
    assert_eq!(exclusive_lock_cnt.get(), 1);
    assert_eq!(unlock_cnt.get(), 1);
    assert!(
      !lock_held.get(),
      "exclusive table_ddl_fence_key lock must be released on abort"
    );

    // While `txn1` is still open, a concurrent writer can immediately acquire Shared fence & commit.
    let mut writer = SqlTxn::begin(base_kv.clone(), SqlTxnCfg::new()).await?;
    writer.set_write_xid(FIRST_NORMAL_TXID + 1)?;
    store.insert(
      &mut writer,
      &Handle::Int(2_000),
      &[
        (ColId::new(1), OwnedDatum::Int8(2_000)),
        (ColId::new(2), OwnedDatum::Text("concurrent".into())),
      ],
    )?;
    writer.commit().await?;
    txn1.rollback().await?;

    // Case 2: Abort triggers after page 1's `at_latest` (`scan #2`) -> stops before page 2 and unlocks.
    let abort_src_2 = Rc::new(AbortSource::new());
    let wrapped2 = VerifyAbortStore {
      inner: base_kv.clone(),
      row_prefix: row_prefix(meta.phys_table_id),
      fence_key: expected_ddl_fence_key(meta.phys_table_id),
      verify_scan_cnt: Rc::new(Cell::new(0)),
      abort_on_verify_scan: Rc::new(Cell::new(2)),
      abort_src: Rc::clone(&abort_src_2),
      exclusive_lock_cnt: Rc::new(Cell::new(0)),
      unlock_cnt: Rc::new(Cell::new(0)),
      lock_held: Rc::new(Cell::new(false)),
    };
    let executor2 = DdlExecutor::new(wrapped2.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    let mut txn2 = SqlTxn::begin(wrapped2.clone(), SqlTxnCfg::new()).await?;
    let tok2 = abort_src_2.token();
    let err2 = executor2
      .create_index_in_txn(
        &mut txn2,
        TxnIndexReq {
          meta: &meta,
          index: IndexMeta::new(
            idx_id,
            "idx_abort_2",
            FIRST_USER_OID + 302,
            vec![ColId::new(2)],
          ),
          handle_col: ColId::new(1),
          batch: 64,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &tok2,
        },
      )
      .await
      .err()
      .ok_or("page-2 boundary abort must fail")?;
    assert!(matches!(err2, DdlError::Timeout(TimeoutKind::Statement)));
    assert_eq!(wrapped2.verify_scan_cnt.get(), 2);
    assert_eq!(wrapped2.exclusive_lock_cnt.get(), 1);
    assert_eq!(wrapped2.unlock_cnt.get(), 1);
    assert!(!wrapped2.lock_held.get());
    txn2.rollback().await?;

    let committed = load_table(&base_kv, 1, 2, 3, 20, TimeoutBudget::empty())
      .await?
      .ok_or("table missing")?;
    assert!(committed.index(idx_id).is_none());
    Ok(())
  })
}

#[test]
fn r3l8_02_refresh_non_index_ddl_fence_commits_cleanly_and_blocks_concurrent_index_ddl()
-> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&kv, 1, 2, 3).await?;

    let meta_v1 = make_table_meta(1, 2, 3, 30, 60_001, 1);
    let executor = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor
      .create_table(&meta_v1, TimeoutBudget::empty())
      .await?;

    // 1. Same-transaction non-index DDL refresh (no `table_ddl_fence_key` advance)
    //    must upgrade `ddl_write_fence_li` from v1 to v2 and allow commit.
    let store_v1 = TableStore::new(meta_v1.clone(), ColId::new(1))?;
    let mut txn_ok = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn_ok.set_write_xid(FIRST_NORMAL_TXID)?;
    txn_ok.set_schema_fence(SchemaFence::from_meta(&meta_v1));
    store_v1.insert(
      &mut txn_ok,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text("ok".into())),
      ],
    )?;

    let mut meta_v2 = meta_v1.clone();
    meta_v2.table_version = 2;
    meta_v2
      .column_li
      .push(ColumnMeta::new(ColId::new(3), "extra", SqlType::Int8));
    Catalog::new(kv.clone())?
      .put_raw(
        &obj_key(1, 2, 3, 30),
        &meta_v2.encode(0)?,
        TimeoutBudget::empty(),
      )
      .await?;
    txn_ok
      .refresh_non_index_ddl_fence(1, SchemaFence::from_meta(&meta_v2))
      .await?;
    txn_ok.commit().await?;

    let mut reader = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let rows = store_v1
      .scan_raw_dir(&mut reader, (None, None), 10, false)
      .await?;
    assert_eq!(rows.len(), 1);
    reader.rollback().await?;

    // 2. If a concurrent `create_index_in_txn` advanced `table_ddl_fence_key`
    //    beyond `expected_old_ver`, `refresh_non_index_ddl_fence` must reject with 40001
    //    and leave `txn_conflict` unable to bypass commit-time serialization checks.
    let mut txn_conflict = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    txn_conflict.set_write_xid(FIRST_NORMAL_TXID + 1)?;
    txn_conflict.set_schema_fence(SchemaFence::from_meta(&meta_v2));
    TableStore::new(meta_v2.clone(), ColId::new(1))?.insert(
      &mut txn_conflict,
      &Handle::Int(2),
      &[
        (ColId::new(1), OwnedDatum::Int8(2)),
        (ColId::new(2), OwnedDatum::Text("conflict".into())),
      ],
    )?;

    let mut ddl_fence_meta = meta_v2.clone();
    ddl_fence_meta.table_version = 3;
    let mut idx_txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    idx_txn.set_write_xid(FIRST_NORMAL_TXID + 2)?;
    idx_txn.put_ddl_table_fence(
      ddl_fence_meta.phys_table_id,
      SchemaFence::from_meta(&ddl_fence_meta),
    )?;
    idx_txn.commit().await?;

    let mut meta_v4 = ddl_fence_meta;
    meta_v4.table_version = 4;
    let refresh_err = txn_conflict
      .refresh_non_index_ddl_fence(2, SchemaFence::from_meta(&meta_v4))
      .await
      .err()
      .ok_or("refresh must reject concurrent table_ddl_fence_key advance")?;
    assert_eq!(refresh_err.sqlstate(), "40001");
    let commit_err = txn_conflict
      .commit()
      .await
      .err()
      .ok_or("commit must still fail with 40001 after rejected fence refresh")?;
    assert_eq!(commit_err.sqlstate(), "40001");
    Ok(())
  })
}
