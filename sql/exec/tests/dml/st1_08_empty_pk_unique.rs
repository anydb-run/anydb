//! `ST1_08` regression coverage for empty-string primary keys in unique indexes.
//!
//! An empty text primary key encodes as a three-byte common handle; unique
//! index entries, conflict detection, updates and cluster reopen must keep that
//! short handle addressable.

use core::num::NonZeroU32;
use std::error;

use anydb_base::{
  ColId, DatabaseId, Datum, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  ConflictActionSpec, ConflictSpec, DataRow, ExecContext, IndexLookUpExec, InsertCfg, InsertExec,
  PhysExec, Result as ExecResult, ScalarExpr, ScanExec, UpdateCfg, UpdateExec, ValuesExec,
};
use anydb_index::{Handle, IndexSpec};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::KvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnHandle, SqlTxnOwner, TableStore};
use anydb_tuple::{BYTEA_TAG, CLUSTERED_VALUE_HEAD};
use hio::MockRuntime;

use crate::support::pull;

type TestResult = Result<(), Box<dyn error::Error>>;

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn row_projection() -> Vec<ColId> {
  vec![ColId::new(1), ColId::new(2), ColId::new(3)]
}

fn row_ty() -> Vec<SqlType> {
  vec![SqlType::Text, SqlType::Text, SqlType::Int8]
}

fn unique_code_index() -> IndexMeta {
  let mut index = IndexMeta::new(
    IndexId::new(1),
    "uq_code",
    FIRST_USER_OID + 2,
    vec![ColId::new(2)],
  );
  index.unique = true;
  index
}

/// Table with a text primary key and one unique text index.
fn text_pk_unique_meta() -> TableMeta {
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
      ColumnMeta::new(ColId::new(1), "id", SqlType::Text),
      ColumnMeta::new(ColId::new(2), "code", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "val", SqlType::Int8),
    ],
    constraint_li: vec![ConstraintMeta {
      name: "t_pkey".into(),
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test oid"),
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: vec![ColId::new(1)],
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: vec![unique_code_index()],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn exec_ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::new_in(TimeoutBudget::empty())
}

fn conflict_nothing() -> ConflictSpec {
  ConflictSpec {
    action: ConflictActionSpec::Nothing,
    using_filter: None,
    check: None,
    skip_unchanged_update: false,
    allow_repeat_update: false,
  }
}

async fn begin(cluster: &MockKvCluster) -> ExecResult<SqlTxn<ScopedMemKvStore>> {
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

async fn insert_row(
  meta: &TableMeta,
  txn: SqlTxnHandle<ScopedMemKvStore>,
  row: DataRow,
  conflict: Option<ConflictSpec>,
) -> ExecResult<()> {
  insert_row_with_probe(meta, txn, row, conflict, false).await
}

async fn insert_row_with_probe(
  meta: &TableMeta,
  txn: SqlTxnHandle<ScopedMemKvStore>,
  row: DataRow,
  conflict: Option<ConflictSpec>,
  force_probe: bool,
) -> ExecResult<()> {
  let input = Box::new(PhysExec::Values(ValuesExec::new(row_ty(), vec![row])));
  let cfg = InsertCfg {
    col_li: row_projection(),
    table_col_li: row_projection(),
    pk_col_li: vec![ColId::new(1)],
    where_pred: None,
    out_ty: Vec::new(),
  };
  let exec = InsertExec::new(
    TableStore::new(meta.clone(), ColId::new(1))?,
    txn.clone(),
    input,
    cfg,
  )?;
  let exec = match conflict {
    Some(spec) => exec.with_conflict(spec),
    None => exec,
  }
  .with_force_probe(force_probe);
  let mut exec = PhysExec::Insert(Box::new(exec));
  let mut ctx = exec_ctx();
  while pull(&mut exec, &mut ctx).await?.is_some() {}
  Ok(())
}

async fn update_row(
  meta: &TableMeta,
  txn: SqlTxnHandle<ScopedMemKvStore>,
  old_row: DataRow,
  set_li: Vec<(usize, ScalarExpr)>,
) -> ExecResult<()> {
  let input = Box::new(PhysExec::Values(ValuesExec::new(row_ty(), vec![old_row])));
  let cfg = UpdateCfg {
    projection: row_projection(),
    pk_col_li: vec![ColId::new(1)],
    where_pred: None,
    out_ty: Vec::new(),
  };
  let mut exec = PhysExec::Update(Box::new(
    UpdateExec::new(
      TableStore::new(meta.clone(), ColId::new(1))?,
      txn.clone(),
      input,
      cfg,
    )?
    .with_assignment_li(set_li),
  ));
  let mut ctx = exec_ctx();
  while pull(&mut exec, &mut ctx).await?.is_some() {}
  Ok(())
}

async fn lookup_by_code(
  meta: &TableMeta,
  txn: SqlTxnHandle<ScopedMemKvStore>,
  code: &str,
) -> ExecResult<Vec<DataRow>> {
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let index = meta.index_li[0].clone();
  let spec = IndexSpec::from_meta(meta.org_id, meta.phys_table_id, &index, None, None)?
    .with_handle_kind(store.handle_layout().handle_kind());
  let Some((start, stop)) = spec
    .equality_range(&[Datum::Text(code)])?
    .and_then(|range| range.try_to_kv_bounds())
  else {
    return Ok(Vec::new());
  };
  let exec = IndexLookUpExec::from_index(store, txn, index, row_projection(), row_ty())?
    .with_range(start, stop);
  let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
  let mut ctx = exec_ctx();
  let mut out = Vec::new();
  while let Some(chunk) = pull(&mut exec, &mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn st1_08_insert_empty_pk_unique_conflict_and_reopen() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = text_pk_unique_meta();

    // Round one inserts an ordinary text primary key and its unique entry.
    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    insert_row(
      &meta,
      txn.handle(),
      vec![text("a"), text("k1"), int(10)],
      None,
    )
    .await?;
    txn.commit().await?;
    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    let rows = lookup_by_code(&meta, txn.handle(), "k1").await?;
    assert_eq!(rows, vec![vec![text("a"), text("k1"), int(10)]]);
    drop(txn);

    // Round two keeps the same table and unique index definition and inserts
    // the empty-string primary key.
    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    insert_row(
      &meta,
      txn.handle(),
      vec![text(""), text("k2"), int(20)],
      None,
    )
    .await?;
    txn.commit().await?;

    let kv = cluster.scoped_by_name("anydb")?;
    let spec = IndexSpec::from_meta(
      meta.org_id,
      meta.phys_table_id,
      &meta.index_li[0],
      None,
      None,
    )?;
    let prefix = spec
      .equality_prefix(&[Datum::Text("k2")])?
      .ok_or("missing equality prefix")?;
    let value = kv
      .get(&prefix, None, None)
      .await?
      .ok_or("missing unique index entry")?;
    assert_eq!(value.len(), 9);
    assert_eq!(
      value.get(..CLUSTERED_VALUE_HEAD.len()),
      Some(CLUSTERED_VALUE_HEAD.as_slice())
    );
    assert_eq!(value, [0_u8, 125, 1, 127, 0, 3, BYTEA_TAG, 0x00, 0x00]);

    // The unique code rejects a second row even though the stored handle is
    // only three bytes long. Forcing the remote probe surfaces the committed
    // duplicate from the statement itself.
    let rejected = SqlTxnOwner::new(begin(&cluster).await?);
    let err = insert_row_with_probe(
      &meta,
      rejected.handle(),
      vec![text("b"), text("k2"), int(30)],
      None,
      true,
    )
    .await
    .expect_err("duplicate unique code must be rejected");
    assert_eq!(err.sqlstate(), "23505");
    rejected.rollback().await?;

    let absorbed = SqlTxnOwner::new(begin(&cluster).await?);
    insert_row(
      &meta,
      absorbed.handle(),
      vec![text("b"), text("k2"), int(30)],
      Some(conflict_nothing()),
    )
    .await?;
    absorbed.commit().await?;

    // Reopen the same physical store twice and verify both rows survive.
    let store_handle = cluster.store();
    drop(kv);
    drop(cluster);
    for _ in 0..2 {
      let reopened = MockKvCluster::with_store(store_handle.clone());
      let txn = SqlTxnOwner::new(begin(&reopened).await?);
      let k1 = lookup_by_code(&meta, txn.handle(), "k1").await?;
      assert_eq!(k1, vec![vec![text("a"), text("k1"), int(10)]]);
      let k2 = lookup_by_code(&meta, txn.handle(), "k2").await?;
      assert_eq!(k2, vec![vec![text(""), text("k2"), int(20)]]);
      drop(txn);

      let store = TableStore::new(meta.clone(), ColId::new(1))?;
      let txn = SqlTxnOwner::new(begin(&reopened).await?);
      let mut guard = txn.lease()?;
      let row = store
        .get(
          &mut *guard,
          &Handle::Common(vec![BYTEA_TAG, 0x00, 0x00]),
          &row_projection(),
        )
        .await?
        .ok_or("empty primary key row must survive reopen")?;
      drop(guard);
      assert_eq!(
        row,
        vec![
          (ColId::new(1), text("")),
          (ColId::new(2), text("k2")),
          (ColId::new(3), int(20)),
        ]
      );
      drop(txn);
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn st1_08_update_empty_pk_preserves_unique_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = text_pk_unique_meta();
    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    insert_row(
      &meta,
      txn.handle(),
      vec![text(""), text("k1"), int(10)],
      None,
    )
    .await?;
    insert_row(
      &meta,
      txn.handle(),
      vec![text("a"), text("k2"), int(20)],
      None,
    )
    .await?;
    txn.commit().await?;

    // Updating the empty primary key while keeping its unique code must skip
    // the self-conflict.
    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    update_row(
      &meta,
      txn.handle(),
      vec![text(""), text("k1"), int(10)],
      vec![(2, ScalarExpr::Const(int(99)))],
    )
    .await?;
    txn.commit().await?;

    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let empty_handle = Handle::Common(vec![BYTEA_TAG, 0x00, 0x00]);
    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    let mut guard = txn.lease()?;
    let row = store
      .get(&mut *guard, &empty_handle, &row_projection())
      .await?
      .ok_or("updated empty primary key row missing")?;
    drop(guard);
    assert_eq!(
      row,
      vec![
        (ColId::new(1), text("")),
        (ColId::new(2), text("k1")),
        (ColId::new(3), int(99)),
      ]
    );
    drop(txn);

    // Moving the empty primary key onto another row's unique code must fail.
    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    let err = update_row(
      &meta,
      txn.handle(),
      vec![text(""), text("k1"), int(99)],
      vec![(1, ScalarExpr::Const(text("k2")))],
    )
    .await
    .expect_err("unique code conflict must be rejected");
    assert_eq!(err.sqlstate(), "23505");
    txn.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
