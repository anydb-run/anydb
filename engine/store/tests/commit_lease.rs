//! Commit-time schema lease validation and savepoint downgrade settlement.

use std::{cell::Cell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, LeaseOwnerId, LockStrength, LockWait, NodeId, OrgId, RoleId, SchemaId,
  SqlType, TableId, TierPolicy, Tso, tso_physical_ms,
};
use anydb_catalog::{
  ColumnMeta, Error as CatalogError, FIRST_USER_OID, NodeLease, ReplicaIdentity, SchemaFence,
  SchemaValidator, TableMeta, obj_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, KeyspaceCodec};
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg, TxnStateTag};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Clone)]
struct StaleDowngradeStore {
  inner: ScopedMemKvStore,
  override_once: Rc<Cell<bool>>,
}

impl KvStore for StaleDowngradeStore {
  type Txn = <ScopedMemKvStore as KvStore>::Txn;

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
    if read_ts.is_none() && self.override_once.replace(false) && key_li == [b"row".as_slice()] {
      return Ok(vec![Some(b"v1".to_vec())]);
    }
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
    self.inner.begin(deadline).await
  }
}

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(2);
const SCHEMA_ID: SchemaId = SchemaId::new(3);
const TABLE_ID: TableId = TableId::new(4);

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
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<ScopedMemKvStore>, Error> {
  SqlTxn::begin(
    cluster.scoped(codec.clone()),
    cfg.with_keyspace_id(codec.id()),
  )
  .await
}

async fn seed_table(
  cluster: &MockKvCluster,
  codec: &KeyspaceCodec,
  version: u64,
) -> Result<(), Error> {
  let mut txn = begin(cluster, codec, SqlTxnCfg::new()).await?;
  let key = obj_key(ORG_ID.get(), DB_ID.get(), SCHEMA_ID.get(), TABLE_ID.get());
  txn.put(&key, &table_meta(TABLE_ID, version).encode(0)?)?;
  txn.commit().await?;
  Ok(())
}

#[test]
fn expired_node_lease_falls_back_to_the_schema_fence() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    // The catalog already carries the descriptor version the online DDL
    // published after this node's lease expired.
    seed_table(&cluster, &codec, 3).await?;

    let owner = LeaseOwnerId::new([7_u8; 16]);
    let node = NodeId::new(1).ok_or("node id must be non-zero")?;
    let validator = Rc::new(SchemaValidator::new(node, owner));
    let mut txn = begin(&cluster, &codec, SqlTxnCfg::new()).await?;
    // The node once proved descriptor version 2 while its lease was live.
    // The proof is valid at the transaction start, but the lease expires before
    // this commit, so the commit-time clock must reject it.
    let lease_now = tso_physical_ms(txn.start_ts());
    let expire_ms = lease_now.saturating_add(1_000_000);
    assert!(validator.observe_lease(
      &NodeLease {
        node_id: node,
        owner_id: owner,
        expire_ts_ms: expire_ms,
        applied_control_ts: 1,
        oldest_active_start_ts: 0,
      },
      lease_now,
    ));
    assert!(validator.record_table_verified(owner, &fence(TABLE_ID, 2), lease_now, expire_ms,));
    txn.attach_schema_validator(validator);
    txn.set_schema_fence(fence(TABLE_ID, 2));
    // The lease was live when the proof was cached, but it expires while the
    // transaction runs. Advancing the TSO projection past the expiry models the
    // heartbeat this node missed, so commit must stop trusting the local proof
    // instead of judging liveness against the stale transaction start.
    txn.observe_clock_ts(
      Tso::compose(expire_ms.saturating_add(1), 0)
        .map_err(|err| format!("projection timestamp: {err}"))?
        .get(),
    );
    txn.put(b"k-stale-lease", b"v")?;
    let err = txn
      .commit()
      .await
      .err()
      .ok_or("an expired lease must not skip the schema fence")?;
    assert!(matches!(
      err,
      Error::Catalog(CatalogError::SchemaFence {
        expected: 2,
        actual: 3,
        ..
      })
    ));
    Ok(())
  })
}

#[test]
fn savepoint_downgrade_conflict_settles_local_state_and_can_retry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::Serializable);
    let mut seed = begin(&cluster, &codec, cfg.clone()).await?;
    seed.put(b"row", b"v0")?;
    seed.commit().await?;

    let override_once = Rc::new(Cell::new(false));
    let wrapped = StaleDowngradeStore {
      inner: cluster.scoped(codec.clone()),
      override_once: Rc::clone(&override_once),
    };
    let mut txn = SqlTxn::begin(wrapped, cfg.with_keyspace_id(codec.id())).await?;
    txn
      .lock_key_li(&[b"row".to_vec()], LockStrength::Share, LockWait::Block)
      .await?;
    assert_eq!(txn.held_lock_shared(b"row"), Some(true));
    // The savepoint snapshots the outer shared strength, so rolling back to it
    // must downgrade the inner exclusive upgrade instead of dropping it.
    txn.savepoint("sp")?;
    txn.savepoint("inner")?;
    txn
      .lock_key_li(&[b"row".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(txn.held_lock_shared(b"row"), Some(false));
    txn.put(b"inner-only", b"v")?;
    // The serializable bookkeeping of the inner depth must be trimmed together
    // with its overlay write.
    txn.note_table_write(4096, b"inner-only");
    assert_eq!(txn.base_assertion_depth(b"inner-only"), Some(2));
    assert_eq!(txn.epoch_write_key_li().count(), 1);
    // Simulate a newer committed version observed right as the shared lock is
    // re-acquired during the savepoint downgrade.
    override_once.set(true);
    let err = txn
      .rollback_to_savepoint("sp")
      .await
      .err()
      .ok_or("the downgrade must observe the newer commit")?;
    assert!(matches!(err, Error::Serialization(_)));
    assert_eq!(err.sqlstate(), "40001");
    // The shared strength was restored in TiKV, so only the local savepoint
    // state had to be settled: the inner depth, its buffered write, its
    // first-change assertion and its epoch bookkeeping are gone while the
    // savepoint itself still exists.
    assert_eq!(txn.depth(), 1);
    assert_eq!(txn.held_lock_shared(b"row"), Some(true));
    assert!(
      txn
        .overlay()
        .is_none_or(|overlay| !overlay.contains_key(b"inner-only".as_slice()))
    );
    assert_eq!(txn.base_assertion_depth(b"inner-only"), None);
    assert_eq!(txn.epoch_write_key_li().count(), 0);
    // The outer shared lock is intact, so retrying the same rollback reaches a
    // consistent state instead of reporting a lost lock.
    let report = txn.rollback_to_savepoint("sp").await?;
    assert_eq!(report.released_lock_n, 0);
    assert_eq!(txn.depth(), 1);
    assert_eq!(txn.held_lock_shared(b"row"), Some(true));
    assert_eq!(txn.state_tag(), TxnStateTag::Active);
    txn.rollback().await?;
    Ok(())
  })
}
