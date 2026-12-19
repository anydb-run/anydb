//! Oracle `MERGE ... UPDATE SET ... DELETE WHERE ...` semantics.
//!
//! The delete predicate runs against the updated target row under three-valued
//! logic: `TRUE` removes the row, while `FALSE` and `NULL` keep the update.
use std::{error, rc::Rc};

use anydb_base::{
  ColId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  DataRow, ExecContext, MergeActionSpec, MergeCfg, MergeExec, MergeWhen, PhysExec, Predicate,
  ScalarExpr, ValuesExec,
};
use anydb_index::Handle;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_plan::{OFFLINE_DB_ID, OFFLINE_ORG_ID};
use anydb_sql_dialect::{NoSysView, OracleDialect};
use anydb_sql_ir::MergeMatch;
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{MockRuntime, sync::Mutex};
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
    phys_table_id: 1_043,
    scope_id: Some(ScopeId::new(7)),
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

async fn begin(cluster: &MockCluster) -> Result<SqlTxn<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  SqlTxn::begin(
    MockTiKvClient::new(cluster.clone(), codec),
    SqlTxnCfg::new(),
  )
  .await
  .map_err(Into::into)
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
  let cluster = MockCluster::new();
  let mut txn = begin(&cluster).await?;
  let store = TableStore::new(table_meta(), ColId::new(1))?;
  store.insert(
    &mut txn,
    &Handle::Int(1),
    &[(ColId::new(1), int(1)), (ColId::new(2), text("a"))],
  )?;
  let txn = Rc::new(Mutex::new(txn));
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
    Rc::clone(&txn),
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
    ExecContext::<OracleDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
  let _ = pull(&mut exec, &mut ctx).await?;
  let read_store = TableStore::new(table_meta(), ColId::new(1))?;
  let mut txn = txn.lock().await;
  let row = read_store
    .get(&mut txn, &Handle::Int(1), &[ColId::new(1), ColId::new(2)])
    .await?;
  Ok(row.map(|value_li| value_li.into_iter().map(|(_, value)| value).collect()))
}

#[test]
fn a_true_post_update_predicate_deletes_the_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let pred = Predicate::Eq(ScalarExpr::Col(1), ScalarExpr::Const(text("z")));
    let row = run_merge(pred).await?;
    assert!(row.is_none(), "TRUE must delete the updated row");
    Ok(())
  })
}

#[test]
fn a_false_post_update_predicate_keeps_the_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let pred = Predicate::Eq(ScalarExpr::Col(1), ScalarExpr::Const(text("keep")));
    let row = run_merge(pred).await?.expect("updated row survives");
    assert_eq!(row, vec![int(1), text("z")]);
    Ok(())
  })
}

#[test]
fn a_null_post_update_predicate_keeps_the_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let pred = Predicate::Eq(ScalarExpr::Col(1), ScalarExpr::Const(OwnedDatum::Null));
    let row = run_merge(pred).await?.expect("updated row survives");
    assert_eq!(row, vec![int(1), text("z")]);
    Ok(())
  })
}
