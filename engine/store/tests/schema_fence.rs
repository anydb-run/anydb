//! Commit-time descriptor fence shared with online DDL.

use std::{error::Error as StdError, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, LeaseOwnerId, NodeId, RoleId, SchemaId, SqlType, TableId, TenantId,
  TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, Error as CatalogError, FIRST_USER_OID, NodeLease, ReplicaIdentity, SchemaFence,
  SchemaValidator, TableMeta, obj_key,
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{Error, SqlTxn, SqlTxnCfg, TxnDdlPolicy};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn StdError>>;

const TENANT_ID: TenantId = TenantId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(2);
const SCHEMA_ID: SchemaId = SchemaId::new(3);
const TABLE_ID: TableId = TableId::new(4);
const SECOND_TABLE_ID: TableId = TableId::new(5);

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
) -> Result<SqlTxn<MockTiKvClient>, Error> {
  SqlTxn::begin(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    SqlTxnCfg::new().with_budget(TimeoutBudget::empty()),
  )
  .await
}

async fn seed_table(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  table_id: TableId,
  version: u64,
) -> Result<(), Error> {
  let mut txn = begin(cluster, codec).await?;
  let key = obj_key(
    TENANT_ID.get(),
    DB_ID.get(),
    SCHEMA_ID.get(),
    table_id.get(),
  );
  txn.put(&key, &table_meta(table_id, version).encode(0)?)?;
  txn.commit().await?;
  Ok(())
}

#[test]
fn matching_fence_commits_and_stale_fence_rejects() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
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
  })
}

#[test]
fn every_table_fence_is_validated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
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
  })
}

#[test]
fn implicit_commit_ddl_restart_clears_pre_ddl_fences() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    seed_table(&cluster, &codec, TABLE_ID, 2).await?;

    let mut txn = begin(&cluster, &codec).await?;
    txn.put(b"k-before-ddl", b"v")?;
    txn.commit().await?;

    // A fence left by the previous statement is stale once the implicit commit
    // starts a fresh transaction; it must not re-fence the post-DDL commit.
    txn.set_schema_fence(fence(TABLE_ID, 1));
    assert!(
      txn
        .ddl_pre_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
        .await?
        .is_none(),
      "an idle transaction restarts without a committed outcome"
    );

    txn.put(b"k-ddl", b"v")?;
    txn
      .ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
      .await?;
    Ok(())
  })
}

#[test]
fn local_validator_skips_the_catalog_round_trip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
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
        applied_schema_ver: 1,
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
  })
}

#[test]
fn fence_rejects_a_missing_descriptor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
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
  })
}
