//! Local index scan and `IndexLookUpExec` execution tests.

use core::num::NonZeroU32;
use std::error;

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_exec::{ExecContext, IndexLookUpExec, PhysExec, Result as ExecResult, ScanExec};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{
  IsolationLevel, SqlTxn, SqlTxnCfg, SqlTxnHandle, SqlTxnOwner, TableStore, ssi_range_bounds,
};
use anydb_tuple::{KeyDatum, encode_key};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_meta(pk_col_li: Vec<ColId>) -> TableMeta {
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
    constraint_li: vec![ConstraintMeta {
      name: "t_pkey".into(),
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: pk_col_li,
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: vec![IndexMeta::new(
      IndexId::new(1),
      "idx_name",
      FIRST_USER_OID + 2,
      vec![ColId::new(2)],
    )],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

async fn begin(cluster: &MockKvCluster) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

async fn begin_cfg(
  cluster: &MockKvCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

/// Table meta with one extra non-indexed column.
fn wide_table_meta(pk_col_li: Vec<ColId>) -> TableMeta {
  let mut meta = table_meta(pk_col_li);
  meta
    .column_li
    .push(ColumnMeta::new(ColId::new(3), "age", SqlType::Int8));
  meta
}

fn lookup_local(
  store: TableStore,
  txn: SqlTxnHandle<ScopedMemKvStore>,
) -> ExecResult<IndexLookUpExec<ScopedMemKvStore>> {
  IndexLookUpExec::from_index(
    store,
    txn,
    IndexMeta::new(
      IndexId::new(1),
      "idx_name",
      FIRST_USER_OID + 2,
      vec![ColId::new(2)],
    ),
    vec![ColId::new(2)],
    vec![SqlType::Text],
  )
}

#[test]
fn index_scan_feeds_the_handle_lookup_from_local_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster).await?;
    let store = TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?;
    for (id, name) in [(1_i64, "a"), (2, "b")] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    let txn = SqlTxnOwner::new(txn);
    let exec = lookup_local(store, txn.handle())?;
    let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut row_li = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      row_li.extend(chunk.row_iter());
    }
    assert_eq!(row_li.len(), 2);
    assert_eq!(row_li[0][0], OwnedDatum::Text("a".into()));
    assert_eq!(row_li[1][0], OwnedDatum::Text("b".into()));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn index_scan_serves_a_non_covering_projection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster).await?;
    let store = TableStore::new(wide_table_meta(vec![ColId::new(1)]), ColId::new(1))?;
    for (id, name, age) in [(1_i64, "a", 10_i64), (2, "b", 20)] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
          (ColId::new(3), OwnedDatum::Int8(age)),
        ],
      )?;
    }
    let table = wide_table_meta(vec![ColId::new(1)]);
    let index = table.index_li[0].clone();
    let txn = SqlTxnOwner::new(txn);
    let exec = IndexLookUpExec::from_index(
      TableStore::new(table, ColId::new(1))?,
      txn.handle(),
      index,
      vec![ColId::new(3)],
      vec![SqlType::Int8],
    )?;
    let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut row_li = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      row_li.extend(chunk.row_iter());
    }
    assert_eq!(row_li.len(), 2);
    assert_eq!(row_li[0][0], OwnedDatum::Int8(10));
    assert_eq!(row_li[1][0], OwnedDatum::Int8(20));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn empty_serializable_lookup_tracks_the_index_range_epoch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let serial = || {
      SqlTxnCfg::new()
        .optimistic()
        .with_isolation(IsolationLevel::Serializable)
    };
    let reader = begin_cfg(&cluster, serial()).await?;
    let store = TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?;
    let txn = SqlTxnOwner::new(reader);
    let exec = lookup_local(store, txn.handle())?;
    let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    assert!(exec.next_chunk(&mut ctx).await?.is_none());

    let mut writer = begin_cfg(&cluster, serial()).await?;
    TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?.insert(
      &mut writer,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text("x".into())),
      ],
    )?;
    writer.commit().await?;

    let err = txn
      .commit()
      .await
      .err()
      .ok_or("expected a predicate conflict")?;
    assert_eq!(err.sqlstate(), "40001");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn serializable_local_lookup_tracks_only_the_narrow_index_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let serial = || {
      SqlTxnCfg::new()
        .optimistic()
        .with_isolation(IsolationLevel::Serializable)
    };
    commit_snapshot(&cluster, &[(500, "m500"), (600, "n600")]).await?;
    let store = TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?;
    let index = store.meta().index_li[0].clone();
    let mut lo = store.index_range(&index)?.to_kv_bounds().0;
    encode_key(&KeyDatum::Bytea(b"m".as_slice().into()), &mut lo)?;
    let mut hi = store.index_range(&index)?.to_kv_bounds().0;
    encode_key(&KeyDatum::Bytea(b"n".as_slice().into()), &mut hi)?;

    let reader = begin_cfg(&cluster, serial()).await?;
    let txn = SqlTxnOwner::new(reader);
    let exec = lookup_local(store, txn.handle())?.with_range(lo.clone(), hi.clone());
    let got = run_names(exec).await?;
    assert_eq!(got, vec!["m500"]);
    assert_eq!(
      txn.lease()?.range_epoch_li(),
      &[ssi_range_bounds(4096, &lo, &hi)]
    );

    let mut writer = begin_cfg(&cluster, serial()).await?;
    let store = TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?;
    store.insert(
      &mut writer,
      &Handle::Int(999),
      &[
        (ColId::new(1), OwnedDatum::Int8(999)),
        (ColId::new(2), OwnedDatum::Text("z999".into())),
      ],
    )?;
    writer.commit().await?;
    txn.commit().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[path = "index_lookup_dag/snapshot.rs"]
mod snapshot;

use snapshot::{commit_snapshot, run_names};
