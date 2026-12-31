//! r4d2a: re-executable scans and outer joins that keep every batch.
//!
//! A correlated or `LATERAL` re-execution resets the streaming index lookup
//! per outer row, so the compiled index side must survive `reset`; a `LEFT
//! JOIN` batch whose keys are all `NULL` must still emit its NULL-extended
//! rows instead of dropping the batch.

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
use anydb_exec::{
  DataChunk, ExecContext, IndexLookUpExec, PhysExec, PkKeySource, PkLookupJoinCfg,
  PkLookupJoinExec, ScanExec, ValuesExec,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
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
    index_li: vec![name_index()],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn name_index() -> IndexMeta {
  IndexMeta::new(
    IndexId::new(1),
    "idx_name",
    FIRST_USER_OID + 1,
    vec![ColId::new(2)],
  )
}

async fn begin(cluster: &MockKvCluster) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

async fn collect(
  exec: &mut PhysExec<ScopedMemKvStore>,
) -> Result<Vec<DataChunk>, anydb_exec::Error> {
  let mut ctx = ctx();
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.push(chunk);
  }
  Ok(out)
}

fn row_cnt(chunk_li: &[DataChunk]) -> usize {
  chunk_li.iter().map(DataChunk::row_len).sum()
}

fn int_row_li(rows: Vec<Vec<OwnedDatum>>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(vec![SqlType::Int8], rows)))
}

/// Table meta with the primary key the PK lookup join requires.
fn pk_table_meta() -> TableMeta {
  let mut meta = table_meta();
  meta.constraint_li = vec![ConstraintMeta {
    pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
    name: "t_pkey".into(),
    kind: ConstraintKind::PrimaryKey,
    col_li: vec![ColId::new(1)],
    conenforced: true,
    conperiod: false,
    convalidated: true,
    expr_raw: None,
  }];
  meta
}

async fn seeded_lookup(
  cluster: &MockKvCluster,
) -> Result<IndexLookUpExec<ScopedMemKvStore>, Box<dyn error::Error>> {
  let index = name_index();
  let mut txn = begin(cluster).await?;
  let mut meta = table_meta();
  meta.index_li = vec![index.clone()];
  let store = TableStore::new(meta, ColId::new(1))?;
  for (id, name) in [(1_i64, "delta"), (2, "alpha"), (3, "charlie")] {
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
  Ok(
    IndexLookUpExec::from_index(
      store,
      txn.handle(),
      index,
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )?
    .with_batch_size(2)
    .with_index_page(1, 2),
  )
}

/// A `LATERAL` re-execution resets the index lookup per outer row; the
/// compiled index side must stream its range again instead of returning an
/// empty scan.
#[test]
fn index_lookup_streams_again_after_reset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
      seeded_lookup(&cluster).await?,
    )));
    let first = collect(&mut exec).await?;
    assert_eq!(row_cnt(&first), 3);
    exec.reset()?;
    let second = collect(&mut exec).await?;
    assert_eq!(row_cnt(&second), 3);
    Ok(())
  }))
}

/// A `LEFT JOIN` batch whose lookup keys are all `NULL` emits one
/// NULL-extended row per outer row.
#[test]
fn pk_lookup_left_join_keeps_all_null_batch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster).await?;
    let store = TableStore::new(pk_table_meta(), ColId::new(1))?;
    store.insert(
      &mut txn,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text("alice".into())),
      ],
    )?;
    txn.commit().await?;

    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    let outer = int_row_li(vec![vec![OwnedDatum::Null; 1]; 3]);
    let mut exec = PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
      outer,
      store,
      txn.handle(),
      PkLookupJoinCfg {
        projection: vec![ColId::new(1), ColId::new(2)],
        pk_source_li: vec![PkKeySource::OuterCol(0)],
        inner_scan_residual: None,
        inner_right_residual: None,
        join_residual: None,
        swap_output: false,
        left_join: true,
        inner_width: 2,
        out_ty: vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
      },
    )));
    let chunk_li = collect(&mut exec).await?;
    let rows: Vec<Vec<OwnedDatum>> = chunk_li.iter().flat_map(DataChunk::row_iter).collect();
    assert_eq!(rows.len(), 3);
    for row in rows {
      assert_eq!(row[0], OwnedDatum::Null);
      assert_eq!(row[1], OwnedDatum::Null);
      assert_eq!(row[2], OwnedDatum::Null);
    }
    Ok(())
  }))
}

/// `NULL` keys stay in a mixed batch while a valid key still looks up.
#[test]
fn pk_lookup_left_join_keeps_null_rows_in_mixed_batch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster).await?;
    let store = TableStore::new(pk_table_meta(), ColId::new(1))?;
    store.insert(
      &mut txn,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text("alice".into())),
      ],
    )?;
    txn.commit().await?;

    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    let outer = int_row_li(vec![vec![OwnedDatum::Null], vec![OwnedDatum::Int8(1)]]);
    let mut exec = PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
      outer,
      store,
      txn.handle(),
      PkLookupJoinCfg {
        projection: vec![ColId::new(1), ColId::new(2)],
        pk_source_li: vec![PkKeySource::OuterCol(0)],
        inner_scan_residual: None,
        inner_right_residual: None,
        join_residual: None,
        swap_output: false,
        left_join: true,
        inner_width: 2,
        out_ty: vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
      },
    )));
    let chunk_li = collect(&mut exec).await?;
    let rows: Vec<Vec<OwnedDatum>> = chunk_li.iter().flat_map(DataChunk::row_iter).collect();
    assert_eq!(rows.len(), 2);
    let matched = rows.iter().find(|row| !row[0].is_null()).expect("match");
    assert_eq!(matched[1], OwnedDatum::Int8(1));
    assert_eq!(matched[2], OwnedDatum::Text("alice".into()));
    let null_row = rows.iter().find(|row| row[0].is_null()).expect("null");
    assert_eq!(null_row[1], OwnedDatum::Null);
    assert_eq!(null_row[2], OwnedDatum::Null);
    Ok(())
  }))
}
