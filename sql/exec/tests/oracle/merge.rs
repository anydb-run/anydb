//! Oracle `MERGE ... UPDATE SET ... DELETE WHERE ...` semantics.
//!
//! The delete predicate runs against the updated target row under three-valued
//! logic: `TRUE` removes the row, while `FALSE` and `NULL` keep the update.
use std::{error, rc::Rc};

use anydb_base::{ColId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget};
use anydb_catalog::{
  ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta, TxIdAllocator,
};
use anydb_exec::{
  DataRow, ExecContext, MergeActionSpec, MergeCfg, MergeExec, MergeWhen, PhysExec, Predicate,
  ReturningSpec, ScalarExpr, ValuesExec,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{OFFLINE_DB_ID, OFFLINE_ORG_ID, SystemColumn};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, OracleDialect};
use anydb_sql_ir::MergeMatch;
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::MockRuntime;
use hipstr::LocalHipStr;

use crate::support::pull;

type TestResult = Result<(), Box<dyn error::Error>>;

const SCHEMA_ID: SchemaId = SchemaId::new(2);

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OFFLINE_ORG_ID,
    db_id: OFFLINE_DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TableId::new(19),
    name: LocalHipStr::from(String::from("M")),
    pg_oid: FIRST_USER_OID + 19,
    phys_table_id: 4_096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "ID", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "NAME", SqlType::Text),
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

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(LocalHipStr::from(String::from(value)))
}

async fn begin(cluster: &MockKvCluster) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

fn when_li(delete_where: Predicate) -> Vec<MergeWhen> {
  vec![MergeWhen {
    matched: MergeMatch::Matched,
    condition: None,
    using_filter: None,
    check: None,
    // The updated `NAME` is the source column appended after the two target
    // columns.
    delete_where: Some(delete_where),
    action: MergeActionSpec::Update {
      set_li: vec![(1, ScalarExpr::Col(3))],
    },
  }]
}

/// Runs one matched merge that sets `NAME` to `"z"` and then applies
/// `delete_where` to the updated row.
async fn run_merge(delete_where: Predicate) -> Result<Option<DataRow>, Box<dyn error::Error>> {
  let cluster = MockKvCluster::new();
  let mut txn = begin(&cluster).await?;
  let store = TableStore::new(table_meta(), ColId::new(1))?;
  store.insert(
    &mut txn,
    &Handle::Int(1),
    &[(ColId::new(1), int(1)), (ColId::new(2), text("a"))],
  )?;
  let txn = SqlTxnOwner::new(txn);
  let target = Box::new(PhysExec::Values(ValuesExec::new(
    vec![SqlType::Int8, SqlType::Text],
    vec![vec![int(1), text("a")]],
  )));
  let source = Box::new(PhysExec::Values(ValuesExec::new(
    vec![SqlType::Int8, SqlType::Text],
    vec![vec![int(1), text("z")]],
  )));
  let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2));
  let exec = MergeExec::new(
    store,
    txn.handle(),
    target,
    source,
    on,
    MergeCfg {
      target_projection: vec![ColId::new(1), ColId::new(2)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: Vec::new(),
    },
  )
  .with_when_li(when_li(delete_where));
  let mut exec = PhysExec::Merge(Box::new(exec));
  let mut ctx =
    ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let _ = pull(&mut exec, &mut ctx).await?;
  let read_store = TableStore::new(table_meta(), ColId::new(1))?;
  let mut txn = txn.lease()?;
  let row = read_store
    .get(&mut txn, &Handle::Int(1), &[ColId::new(1), ColId::new(2)])
    .await?;
  Ok(row.map(|value_li| value_li.into_iter().map(|(_, value)| value).collect()))
}

#[test]
fn a_true_post_update_predicate_deletes_the_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // A predicate matching only the pre-update value (`"a"`) must evaluate
    // false against `"z"` and preserve the updated row.
    let pre_update_pred = Predicate::Eq(ScalarExpr::Col(1), ScalarExpr::Const(text("a")));
    let kept = run_merge(pre_update_pred)
      .await?
      .expect("post-update predicate must not match the old value");
    assert_eq!(kept, vec![int(1), text("z")]);

    let pred = Predicate::Eq(ScalarExpr::Col(1), ScalarExpr::Const(text("z")));
    let row = run_merge(pred).await?;
    assert_eq!(row, None, "TRUE must delete the updated row");
    Ok(())
  }))
}

#[test]
fn a_false_post_update_predicate_keeps_the_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let pred = Predicate::Eq(ScalarExpr::Col(1), ScalarExpr::Const(text("keep")));
    let row = run_merge(pred).await?.expect("updated row survives");
    assert_eq!(row, vec![int(1), text("z")]);
    Ok(())
  }))
}

#[test]
fn a_null_post_update_predicate_keeps_the_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let pred = Predicate::Eq(ScalarExpr::Col(1), ScalarExpr::Const(OwnedDatum::Null));
    let row = run_merge(pred).await?.expect("updated row survives");
    assert_eq!(row, vec![int(1), text("z")]);
    Ok(())
  }))
}

#[test]
fn delete_where_returning_preserves_old_xmin_and_nulls_new_side() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut seed_txn = begin(&cluster).await?;
    let alloc = Rc::new(TxIdAllocator::new(
      cluster.scoped_by_name("anydb")?,
      OFFLINE_ORG_ID.get(),
      OFFLINE_DB_ID.get(),
    ));
    seed_txn.set_write_xid(alloc.alloc().await?)?;
    let create_xid = seed_txn.write_xid()?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    store.insert(
      &mut seed_txn,
      &Handle::Int(1),
      &[(ColId::new(1), int(1)), (ColId::new(2), text("a"))],
    )?;
    seed_txn.commit().await?;

    let mut merge_txn = begin(&cluster).await?;
    merge_txn.set_write_xid(alloc.alloc().await?)?;
    let merge_xid = merge_txn.write_xid()?;
    assert_ne!(create_xid, merge_xid);
    let txn = SqlTxnOwner::new(merge_txn);
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("z")]],
    )));
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2));
    let delete_where = Predicate::Eq(ScalarExpr::Col(1), ScalarExpr::Const(text("z")));
    // Bare RETURNING reads old side: user(0,1), old sys(xmin=2, xmax=3).
    let bare = MergeExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn.handle(),
      target,
      source,
      on.clone(),
      MergeCfg {
        target_projection: vec![ColId::new(1), ColId::new(2)],
        pk_col_li: vec![ColId::new(1)],
        where_pred: None,
        out_ty: vec![SqlType::Uint4, SqlType::Uint4],
      },
    )
    .with_when_li(when_li(delete_where.clone()))
    .with_returning(ReturningSpec {
      item_li: vec![ScalarExpr::Col(2), ScalarExpr::Col(3)],
      old_new: false,
      returning_into_li: Vec::new(),
      sys_col_li: vec![SystemColumn::Xmin, SystemColumn::Xmax],
    });
    let mut exec = PhysExec::Merge(Box::new(bare));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut bare_row_li = Vec::new();
    while let Some(chunk) = pull(&mut exec, &mut ctx).await? {
      bare_row_li.extend(chunk.row_iter());
    }
    assert_eq!(
      bare_row_li,
      vec![vec![
        OwnedDatum::Uint4(create_xid as u32),
        OwnedDatum::Uint4(merge_xid as u32),
      ]]
    );

    // Fresh txn for OLD/NEW RETURNING:
    // old user(0,1), old sys(2,3), new user(4,5), new sys(6,7).
    let mut old_new_txn = begin(&cluster).await?;
    old_new_txn.set_write_xid(alloc.alloc().await?)?;
    let on_xid = old_new_txn.write_xid()?;
    assert_ne!(create_xid, on_xid);
    let txn2 = SqlTxnOwner::new(old_new_txn);
    let old_new = MergeExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn2.handle(),
      Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8, SqlType::Text],
        vec![vec![int(1), text("a")]],
      ))),
      Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8, SqlType::Text],
        vec![vec![int(1), text("z")]],
      ))),
      on,
      MergeCfg {
        target_projection: vec![ColId::new(1), ColId::new(2)],
        pk_col_li: vec![ColId::new(1)],
        where_pred: None,
        out_ty: vec![
          SqlType::Uint4,
          SqlType::Uint4,
          SqlType::Uint4,
          SqlType::Uint4,
        ],
      },
    )
    .with_when_li(when_li(delete_where))
    .with_returning(ReturningSpec {
      item_li: vec![
        ScalarExpr::Col(2),
        ScalarExpr::Col(3),
        ScalarExpr::Col(6),
        ScalarExpr::Col(7),
      ],
      old_new: true,
      returning_into_li: Vec::new(),
      sys_col_li: vec![SystemColumn::Xmin, SystemColumn::Xmax],
    });
    let mut exec2 = PhysExec::Merge(Box::new(old_new));
    let mut ctx2 =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut on_row_li = Vec::new();
    while let Some(chunk) = pull(&mut exec2, &mut ctx2).await? {
      on_row_li.extend(chunk.row_iter());
    }
    assert_eq!(
      on_row_li,
      vec![vec![
        OwnedDatum::Uint4(create_xid as u32),
        OwnedDatum::Uint4(on_xid as u32),
        OwnedDatum::Null,
        OwnedDatum::Null,
      ]]
    );
    Ok(())
  }))
}
