//! Commit-time descriptor fence shared with online DDL.

use std::{cell::Cell, error::Error as StdError, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, LeaseOwnerId, NodeId, OrgId, OwnedDatum, RoleId, SchemaId, TableId,
  TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, Error as CatalogError, FIRST_NORMAL_TXID, FIRST_USER_OID, NodeLease, ReplicaIdentity,
  SchemaFence, SchemaValidator, TableMeta, obj_key,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, KeyspaceCodec, SqlType};
use anydb_store::{Error, SqlTxn, SqlTxnCfg, TableStore, TxnDdlPolicy};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn StdError>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(2);
const SCHEMA_ID: SchemaId = SchemaId::new(3);
const TABLE_ID: TableId = TableId::new(4);
const SECOND_TABLE_ID: TableId = TableId::new(5);

fn table_meta(table_id: TableId, version: u64) -> TableMeta {
  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id,
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096 + table_id.get() as i64,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: version,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn fence(table_id: TableId, version: u64) -> SchemaFence {
  SchemaFence {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id,
    version,
  }
}

async fn begin(
  cluster: &MockKvCluster,
  codec: &KeyspaceCodec,
) -> Result<SqlTxn<ScopedMemKvStore>, Error> {
  SqlTxn::begin(
    cluster.scoped(codec.clone()),
    SqlTxnCfg::new()
      .with_keyspace_id(codec.id())
      .with_budget(TimeoutBudget::empty()),
  )
  .await
}

async fn seed_table(
  cluster: &MockKvCluster,
  codec: &KeyspaceCodec,
  table_id: TableId,
  version: u64,
) -> Result<(), Error> {
  let mut txn = begin(cluster, codec).await?;
  let key = obj_key(ORG_ID.get(), DB_ID.get(), SCHEMA_ID.get(), table_id.get());
  txn.put(&key, &table_meta(table_id, version).encode(0)?)?;
  txn.commit().await?;
  Ok(())
}

#[test]
fn matching_fence_commits_and_stale_fence_rejects() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    seed_table(&cluster, &codec, TABLE_ID, 2).await?;

    let mut current = begin(&cluster, &codec).await?;
    current.set_schema_fence(fence(TABLE_ID, 2));
    current.put(b"k-current", b"v")?;
    current.commit().await?;

    let mut stale = begin(&cluster, &codec).await?;
    stale.set_schema_fence(fence(TABLE_ID, 1));
    stale.put(b"k-stale", b"v")?;
    let err = stale.commit().await.expect_err("stale fence must fail");
    assert!(matches!(
      err,
      Error::Catalog(CatalogError::SchemaFence {
        expected: 1,
        actual: 2,
        ..
      })
    ));
    Ok(())
  }))
}

#[test]
fn every_table_fence_is_validated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    seed_table(&cluster, &codec, TABLE_ID, 2).await?;
    seed_table(&cluster, &codec, SECOND_TABLE_ID, 3).await?;

    let mut matching = begin(&cluster, &codec).await?;
    matching.set_schema_fence(fence(TABLE_ID, 2));
    matching.set_schema_fence(fence(SECOND_TABLE_ID, 3));
    matching.put(b"k-matching", b"v")?;
    matching.commit().await?;

    let mut mixed = begin(&cluster, &codec).await?;
    mixed.set_schema_fence(fence(TABLE_ID, 2));
    mixed.set_schema_fence(fence(SECOND_TABLE_ID, 2));
    mixed.put(b"k-mixed", b"v")?;
    let err = mixed
      .commit()
      .await
      .expect_err("second fence must be checked");
    assert!(matches!(
      err,
      Error::Catalog(CatalogError::SchemaFence {
        table_id,
        expected: 2,
        actual: 3,
      }) if table_id == SECOND_TABLE_ID
    ));
    Ok(())
  }))
}

#[test]
fn implicit_commit_ddl_restart_clears_pre_ddl_fences() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    seed_table(&cluster, &codec, TABLE_ID, 2).await?;

    let mut txn = begin(&cluster, &codec).await?;
    txn.put(b"k-before-ddl", b"v")?;
    let before = txn.commit().await?;

    // A fence left by the previous statement is stale once the implicit commit
    // starts a fresh transaction; it must not re-fence the post-DDL commit.
    txn.set_schema_fence(fence(TABLE_ID, 1));
    let pre = txn
      .ddl_pre_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
      .await?;
    assert_eq!(
      pre, None,
      "an idle transaction restarts without a committed outcome"
    );

    txn.put(b"k-ddl", b"v")?;
    let post = txn
      .ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
      .await?
      .ok_or("post-DDL write must commit")?;
    assert!(post.commit_ts > before.commit_ts);

    let mut reader = begin(&cluster, &codec).await?;
    assert_eq!(reader.get(b"k-before-ddl").await?, Some(b"v".to_vec()));
    assert_eq!(reader.get(b"k-ddl").await?, Some(b"v".to_vec()));
    Ok(())
  }))
}

#[test]
fn local_validator_skips_the_catalog_round_trip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    // No descriptor row exists: only the local lease proof can accept the
    // commit without a catalog read.
    let owner = LeaseOwnerId::new([7_u8; 16]);
    let node = NodeId::new(1).ok_or("node id must be non-zero")?;
    let validator = Rc::new(SchemaValidator::new(node, owner));
    validator.observe_lease(
      &NodeLease {
        node_id: node,
        owner_id: owner,
        expire_ts_ms: u64::MAX,
        applied_control_ts: 1,
        oldest_active_start_ts: 0,
      },
      1,
    );
    // The local shortcut proves one table descriptor version, not a node-wide
    // watermark, so the proof of this exact version must have been recorded.
    assert!(validator.record_table_verified(owner, &fence(TABLE_ID, 1), 1, u64::MAX));
    let mut txn = begin(&cluster, &codec).await?;
    txn.attach_schema_validator(validator);
    txn.set_schema_fence(fence(TABLE_ID, 1));
    txn.put(b"k-local", b"v")?;
    txn.commit().await?;
    Ok(())
  }))
}

#[test]
fn fence_rejects_a_missing_descriptor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut txn = begin(&cluster, &codec).await?;
    txn.set_schema_fence(fence(TABLE_ID, 1));
    txn.put(b"k", b"v")?;
    let err = txn.commit().await.expect_err("missing table must fail");
    assert!(matches!(
      err,
      Error::Catalog(CatalogError::FenceTableMissing(tid)) if tid == TABLE_ID
    ));
    Ok(())
  }))
}

#[derive(Clone)]
struct FenceCountStore {
  inner: ScopedMemKvStore,
  get_cnt: Rc<Cell<usize>>,
  last_get_key_li: Rc<Cell<usize>>,
  lock_cnt: Rc<Cell<usize>>,
}

struct FenceCountTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  get_cnt: Rc<Cell<usize>>,
  last_get_key_li: Rc<Cell<usize>>,
  lock_cnt: Rc<Cell<usize>>,
}

impl KvTxn for FenceCountTxn {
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
    self.get_cnt.set(self.get_cnt.get().saturating_add(1));
    self.last_get_key_li.set(key_li.len());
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
    self.lock_cnt.set(self.lock_cnt.get().saturating_add(1));
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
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

impl KvStore for FenceCountStore {
  type Txn = FenceCountTxn;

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
    self.get_cnt.set(self.get_cnt.get().saturating_add(1));
    self.last_get_key_li.set(key_li.len());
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
    Ok(FenceCountTxn {
      inner,
      get_cnt: Rc::clone(&self.get_cnt),
      last_get_key_li: Rc::clone(&self.last_get_key_li),
      lock_cnt: Rc::clone(&self.lock_cnt),
    })
  }
}

#[test]
fn multiple_uncached_fences_batch_into_one_tso_and_get() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let third_table = TableId::new(6);
    seed_table(&cluster, &codec, TABLE_ID, 2).await?;
    seed_table(&cluster, &codec, SECOND_TABLE_ID, 3).await?;
    seed_table(&cluster, &codec, third_table, 4).await?;

    let get_cnt = Rc::new(Cell::new(0));
    let last_get_key_li = Rc::new(Cell::new(0));
    let lock_cnt = Rc::new(Cell::new(0));
    let client = FenceCountStore {
      inner: cluster.scoped(codec.clone()),
      get_cnt: Rc::clone(&get_cnt),
      last_get_key_li: Rc::clone(&last_get_key_li),
      lock_cnt: Rc::clone(&lock_cnt),
    };
    let mut txn = SqlTxn::begin(
      client,
      SqlTxnCfg::new()
        .with_keyspace_id(codec.id())
        .with_budget(TimeoutBudget::empty()),
    )
    .await?;
    txn.set_schema_fence(fence(TABLE_ID, 2));
    txn.set_schema_fence(fence(SECOND_TABLE_ID, 3));
    txn.set_schema_fence(fence(third_table, 4));

    get_cnt.set(0);
    last_get_key_li.set(0);
    lock_cnt.set(0);
    txn.commit().await?;

    // One batched `batch_get` for all 3 fences, zero DDL fence locks.
    assert_eq!(get_cnt.get(), 1);
    assert_eq!(last_get_key_li.get(), 3);
    assert_eq!(lock_cnt.get(), 0);
    Ok(())
  }))
}

#[test]
fn dml_commit_with_validator_skips_ddl_fence_locks_and_reads() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let meta = table_meta(TABLE_ID, 2);
    let store = TableStore::new(meta, ColId::new(1))?;

    let owner = LeaseOwnerId::new([9_u8; 16]);
    let node = NodeId::new(1).ok_or("node id must be non-zero")?;
    let validator = Rc::new(SchemaValidator::new(node, owner));
    validator.observe_lease(
      &NodeLease {
        node_id: node,
        owner_id: owner,
        expire_ts_ms: u64::MAX,
        applied_control_ts: 1,
        oldest_active_start_ts: 0,
      },
      1,
    );
    assert!(validator.record_table_verified(owner, &fence(TABLE_ID, 2), 1, u64::MAX));

    let get_cnt = Rc::new(Cell::new(0));
    let last_get_key_li = Rc::new(Cell::new(0));
    let lock_cnt = Rc::new(Cell::new(0));
    let client = FenceCountStore {
      inner: cluster.scoped(codec.clone()),
      get_cnt: Rc::clone(&get_cnt),
      last_get_key_li: Rc::clone(&last_get_key_li),
      lock_cnt: Rc::clone(&lock_cnt),
    };

    let mut txn = SqlTxn::begin(
      client.clone(),
      SqlTxnCfg::new()
        .with_keyspace_id(codec.id())
        .with_budget(TimeoutBudget::empty()),
    )
    .await?;
    txn.attach_schema_validator(Rc::clone(&validator));
    txn.set_schema_fence(fence(TABLE_ID, 2));
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    store.insert(
      &mut txn,
      &Handle::Int(1),
      &[(ColId::new(1), OwnedDatum::Int8(1))],
    )?;

    get_cnt.set(0);
    lock_cnt.set(0);
    txn.commit().await?;
    assert_eq!(
      get_cnt.get(),
      0,
      "DML commit must perform zero batch_get RPCs"
    );
    assert_eq!(
      lock_cnt.get(),
      0,
      "DML commit must perform zero DDL fence lock_keys RPCs"
    );

    let mut txn2 = SqlTxn::begin(
      client,
      SqlTxnCfg::new()
        .with_keyspace_id(codec.id())
        .with_budget(TimeoutBudget::empty()),
    )
    .await?;
    txn2.attach_schema_validator(validator);
    txn2.set_schema_fence(fence(TABLE_ID, 2));
    txn2.set_write_xid(FIRST_NORMAL_TXID + 1)?;
    assert!(
      store
        .update(
          &mut txn2,
          &Handle::Int(1),
          &[(ColId::new(1), OwnedDatum::Int8(2))]
        )
        .await?
    );
    assert!(store.delete(&mut txn2, &Handle::Int(1)).await?);

    get_cnt.set(0);
    lock_cnt.set(0);
    txn2.commit().await?;
    assert_eq!(
      get_cnt.get(),
      0,
      "update/delete commit must perform zero batch_get RPCs"
    );
    assert_eq!(
      lock_cnt.get(),
      0,
      "update/delete commit must perform zero DDL fence lock_keys RPCs"
    );
    Ok(())
  }))
}

#[test]
fn same_table_id_across_org_db_schema_fences_do_not_collide() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let scopes = [
      (ORG_ID, DB_ID, SCHEMA_ID, 2_u64),
      (OrgId::new(11), DB_ID, SCHEMA_ID, 5_u64),
      (ORG_ID, DatabaseId::new(22), SCHEMA_ID, 7_u64),
      (ORG_ID, DB_ID, SchemaId::new(33), 9_u64),
    ];
    for (org_id, db_id, schema_id, version) in scopes {
      let mut meta = table_meta(TABLE_ID, version);
      meta.org_id = org_id;
      meta.db_id = db_id;
      meta.schema_id = schema_id;
      let mut seed = begin(&cluster, &codec).await?;
      let key = obj_key(org_id.get(), db_id.get(), schema_id.get(), TABLE_ID.get());
      seed.put(&key, &meta.encode(0)?)?;
      seed.commit().await?;
    }

    // All four descriptors share `TABLE_ID` under distinct `(org, db, schema)`
    // tuples and must validate without false mismatches or DDL locks.
    let mut matching = begin(&cluster, &codec).await?;
    for (org_id, db_id, schema_id, version) in scopes {
      matching.set_schema_fence(SchemaFence {
        org_id,
        db_id,
        schema_id,
        table_id: TABLE_ID,
        version,
      });
    }
    matching.put(b"k-multi-scope", b"v")?;
    matching.commit().await?;

    // A stale version on a sibling org sharing `TABLE_ID` must still fail
    // instead of passing against the primary org's version.
    let mut stale_sibling = begin(&cluster, &codec).await?;
    stale_sibling.set_schema_fence(SchemaFence {
      org_id: ORG_ID,
      db_id: DB_ID,
      schema_id: SCHEMA_ID,
      table_id: TABLE_ID,
      version: 2,
    });
    stale_sibling.set_schema_fence(SchemaFence {
      org_id: OrgId::new(11),
      db_id: DB_ID,
      schema_id: SCHEMA_ID,
      table_id: TABLE_ID,
      version: 2,
    });
    stale_sibling.put(b"k-multi-scope-stale", b"v")?;
    let Err(err) = stale_sibling.commit().await else {
      return Err("stale sibling org fence sharing table_id must fail".into());
    };
    assert!(matches!(
      err,
      Error::Catalog(CatalogError::SchemaFence {
        table_id,
        expected: 2,
        actual: 5,
      }) if table_id == TABLE_ID
    ));

    // Local `SchemaValidator` proofs must likewise isolate full 4-tuple identities.
    let owner = LeaseOwnerId::new([12_u8; 16]);
    let node = NodeId::new(1).ok_or("node id must be non-zero")?;
    let validator = Rc::new(SchemaValidator::new(node, owner));
    validator.observe_lease(
      &NodeLease {
        node_id: node,
        owner_id: owner,
        expire_ts_ms: u64::MAX,
        applied_control_ts: 1,
        oldest_active_start_ts: 0,
      },
      1,
    );
    for (org_id, db_id, schema_id, version) in scopes {
      let f = SchemaFence {
        org_id,
        db_id,
        schema_id,
        table_id: TABLE_ID,
        version,
      };
      assert!(validator.record_table_verified(owner, &f, 1, u64::MAX));
    }
    let mut local_txn = begin(&cluster, &codec).await?;
    local_txn.attach_schema_validator(validator);
    for (org_id, db_id, schema_id, version) in scopes {
      local_txn.set_schema_fence(SchemaFence {
        org_id,
        db_id,
        schema_id,
        table_id: TABLE_ID,
        version,
      });
    }
    local_txn.put(b"k-local-multi-scope", b"v")?;
    local_txn.commit().await?;
    Ok(())
  }))
}
