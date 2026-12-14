//! Commit-time schema lease validation and savepoint downgrade settlement.

use std::{error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, LeaseOwnerId, LockStrength, LockWait, NodeId, RoleId, SchemaId, SqlType,
  TableId, TenantId, TierPolicy, Tso, tso_physical_ms,
};
use anydb_catalog::{
  ColumnMeta, Error as CatalogError, FIRST_USER_OID, NodeLease, ReplicaIdentity, SchemaFence,
  SchemaValidator, TableMeta, obj_key,
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg, TxnStateTag};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const TENANT_ID: TenantId = TenantId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(2);
const SCHEMA_ID: SchemaId = SchemaId::new(3);
const TABLE_ID: TableId = TableId::new(4);

fn table_meta(table_id: TableId, version: u64) -> TableMeta {
  TableMeta {
    tenant_id: TENANT_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id,
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024 + table_id.get() as i64,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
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
    tenant_id: TENANT_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id,
    version,
  }
}

async fn begin(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<MockTiKvClient>, Error> {
  SqlTxn::begin(MockTiKvClient::new(cluster.clone(), codec.clone()), cfg).await
}

async fn seed_table(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  version: u64,
) -> Result<(), Error> {
  let mut txn = begin(cluster, codec, SqlTxnCfg::new()).await?;
  let key = obj_key(
    TENANT_ID.get(),
    DB_ID.get(),
    SCHEMA_ID.get(),
    TABLE_ID.get(),
  );
  txn.put(&key, &table_meta(TABLE_ID, version).encode(0)?)?;
  txn.commit().await?;
  Ok(())
}

#[test]
fn expired_node_lease_falls_back_to_the_schema_fence() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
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
        applied_schema_ver: 1,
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
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::Serializable);
    let mut seed = begin(&cluster, &codec, cfg.clone()).await?;
    seed.put(b"row", b"v0")?;
    seed.commit().await?;

    let mut txn = begin(&cluster, &codec, cfg).await?;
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
    txn.note_table_write(1024, None, b"inner-only");
    assert_eq!(txn.base_assertion_depth(b"inner-only"), Some(2));
    assert_eq!(txn.epoch_write_key_li().count(), 1);
    // A concurrent writer commits this row after the transaction started but
    // before the downgrade re-acquires the shared lock. The simulator inserts
    // the version directly because its lock table blocks a real writer while
    // the exclusive lock is held; this is exactly the race that makes the
    // re-acquired shared lock observe a newer commit.
    let start_ts = txn.start_ts();
    cluster.commit_write(
      vec![(codec.pack_key(b"row"), Some(b"v1".to_vec()))],
      start_ts,
      cluster.tso_one(),
      0,
    );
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
