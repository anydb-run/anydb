//! Overlay prerequisite assertions across updates and pipelined flushes.

use std::error;

use anydb_base::{
  ColId, DatabaseId, LockStrength, LockWait, OrgId, OwnedDatum, RoleId, SchemaId, TableId,
  TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::KvErr;
use anydb_spi_type::SqlType;
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg, TableStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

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

/// One row with id `1` and name `alpha`.
fn row_a() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
  ]
}

async fn begin(cluster: &MockKvCluster, cfg: SqlTxnCfg) -> Result<SqlTxn<ScopedMemKvStore>, Error> {
  let store = cluster.scoped_by_name("anydb").map_err(Error::Kv)?;
  let mut txn = SqlTxn::begin(store, cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

#[test]
fn insert_then_update_keeps_the_not_exist_assertion() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    // Read committed keeps the force lock from aborting the statement, so only
    // the prewrite assertion can reject the duplicate row at commit.
    let cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::ReadCommitted);
    let mut first = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut first, &Handle::Int(1), &row_a())?;
    // The update rewrites the row without touching any indexed column, so it
    // must not weaken the `NotExist` assertion the insert recorded.
    store.update(&mut first, &Handle::Int(1), &row_a()).await?;

    let mut second = begin(&cluster, cfg).await?;
    store.insert(&mut second, &Handle::Int(1), &row_a())?;
    second.commit().await?;

    // The force lock moves the prewrite check past the row the second
    // transaction committed, so the row-level `NotExist` is the only guard
    // against silently overwriting it.
    let row_key = store.row_key(&Handle::Int(1));
    first
      .lock_key_li(&[row_key], LockStrength::Update, LockWait::Block)
      .await?;
    let err = first
      .commit()
      .await
      .err()
      .ok_or("the update must keep the insert assertion")?;
    // The preserved `NotExist` prewrite assertion is exactly what rejects the
    // duplicate; any other variant would mean the assertion was lost.
    assert!(
      matches!(err, Error::Kv(KvErr::AlreadyExists)),
      "unexpected failure: {err}"
    );
    Ok(())
  }))
}

#[test]
fn flushed_delete_then_insert_drops_the_stale_not_exist() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut seed, &Handle::Int(1), &row_a())?;
    seed.commit().await?;

    let mut txn = begin(&cluster, SqlTxnCfg::new().optimistic()).await?;
    assert!(store.delete(&mut txn, &Handle::Int(1)).await?);
    // The pipelined flush moves the delete into the KV store without committing it, so
    // the overlay no longer knows the key was deleted.
    txn.flush_chunk().await?;
    assert!(txn.is_flushed());
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn
      .commit()
      .await
      .map_err(|err| format!("delete, flush, insert must not assert NotExist: {err}"))?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let projection = [ColId::new(1), ColId::new(2)];
    let row = store
      .get(&mut reader, &Handle::Int(1), &projection)
      .await?
      .ok_or("the re-inserted row must survive the commit")?;
    assert_eq!(row[1].1, OwnedDatum::Text("alpha".into()));
    Ok(())
  }))
}
