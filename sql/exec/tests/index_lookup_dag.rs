//! Pushed `IndexScan` plan of the streaming index side.

use std::{error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, IndexId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta,
};
use anydb_exec::{ExecContext, IndexLookUpExec, NoSysViewProvider, PhysExec, Result as ExecResult};
use anydb_kv::{CoprClient, CoprRow, CoprValue, ExecNode, KvBackend, MockCluster, MockTiKvClient};
use anydb_sql_dialect::PgDialect;
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{MockRuntime, sync::Mutex};

type TestResult = Result<(), Box<dyn error::Error>>;
type CoprResult = Result<Rc<CoprClient<KvBackend>>, Box<dyn error::Error>>;

fn table_meta(pk_col_li: Vec<ColId>, scope_id: Option<anydb_base::ScopeId>) -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ],
    constraint_li: vec![ConstraintMeta {
      name: "t_pkey".into(),
      pg_oid: FIRST_USER_OID + 1,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      col_li: pk_col_li,
      expr_raw: None,
    }],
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

async fn begin(cluster: &MockCluster) -> Result<SqlTxn, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(SqlTxn::begin_mock(cluster.clone(), codec, SqlTxnCfg::new()).await?)
}

fn copr(cluster: &MockCluster) -> CoprResult {
  let codec = cluster.codec("anydb")?;
  let client = MockTiKvClient::new(cluster.clone(), codec);
  Ok(Rc::new(CoprClient::new(KvBackend::Mock(client))))
}

fn lookup(
  store: TableStore,
  txn: Rc<Mutex<SqlTxn>>,
  cluster: &MockCluster,
) -> ExecResult<IndexLookUpExec> {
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
  .map(|exec| exec.with_copr(copr(cluster).expect("mock coprocessor client")))
}

#[test]
fn integer_primary_key_requests_the_synthetic_handle_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster).await?));
    let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
    let mut exec = lookup(store, txn, &cluster)?;
    let plan = exec.dag_plan()?.ok_or("missing DAG plan")?;
    let ExecNode::IndexScan {
      table_id,
      index_id,
      column_li,
      primary_col_id_li,
      ..
    } = &plan.root
    else {
      return Err("expected an index scan".into());
    };
    assert_eq!(*table_id, 1024);
    assert_eq!(*index_id, 1);
    assert_eq!(column_li.len(), 2);
    assert_eq!(column_li[0].column_id, 2);
    assert!(!column_li[0].pk_handle);
    assert_eq!(column_li[1].column_id, -1);
    assert!(column_li[1].pk_handle);
    assert!(primary_col_id_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn text_primary_key_requests_every_handle_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster).await?));
    let store = TableStore::new(table_meta(vec![ColId::new(2)], None), ColId::new(2))?;
    let mut exec = lookup(store, txn, &cluster)?;
    let plan = exec.dag_plan()?.ok_or("missing DAG plan")?;
    let ExecNode::IndexScan {
      column_li,
      primary_col_id_li,
      ..
    } = &plan.root
    else {
      return Err("expected an index scan".into());
    };
    assert_eq!(column_li.len(), 2);
    assert!(!column_li[0].pk_handle);
    assert!(column_li[1].pk_handle);
    assert_eq!(primary_col_id_li, &vec![2]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn scoped_tables_keep_the_local_index_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster).await?));
    let store = TableStore::new(
      table_meta(vec![ColId::new(1)], Some(anydb_base::ScopeId(7))),
      ColId::new(1),
    )?;
    let mut exec = lookup(store, txn, &cluster)?;
    assert!(exec.dag_plan()?.is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn local_index_scan_has_no_dag_plan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster).await?));
    let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
    let mut exec = IndexLookUpExec::from_index(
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
    )?;
    assert!(exec.dag_plan()?.is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pushed_index_scan_feeds_the_handle_lookup() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster).await?;
    let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
    for (id, name) in [(1_i64, "a"), (2, "b")] {
      store.insert(
        &mut txn,
        &anydb_index::Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    // The pushed `IndexScan` emits `(index key, handle)` rows; the mock serves
    // exactly the seeded payload, so the handle column feeds the second stage.
    // The seeded handle is the logical index key, which the mock also uses to
    // clip regions against the requested index range.
    let table = table_meta(vec![ColId::new(1)], None);
    let index = table.index_li[0].clone();
    let spec = anydb_index::IndexSpec::from_meta(
      table.tenant_id,
      table.phys_table_id,
      table.scope_id,
      &index,
      None,
      None,
    )?;
    let mut row_li = Vec::new();
    for (id, name) in [(1_i64, "a"), (2, "b")] {
      let index_row = anydb_index::Row::new()
        .with_field(ColId::new(1), OwnedDatum::Int8(id))
        .with_field(ColId::new(2), OwnedDatum::Text(name.into()));
      let entry = spec
        .entry(&index_row, &anydb_index::Handle::Int(id))?
        .ok_or("missing index entry")?;
      row_li.push(CoprRow::new(
        entry.key,
        vec![CoprValue::Text(name.into()), CoprValue::Int(id)],
      ));
    }
    cluster.seed_table(1024, row_li);
    let txn = Rc::new(Mutex::new(txn));
    let exec = lookup(store, txn, &cluster)?;
    let mut exec = PhysExec::Scan(Box::new(anydb_exec::ScanExec::IndexLookUp(exec)));
    let mut ctx = ExecContext::<PgDialect, NoSysViewProvider>::new(TimeoutBudget::empty());
    let mut row_li = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      row_li.extend(chunk.into_row_li());
    }
    assert_eq!(row_li.len(), 2);
    assert_eq!(row_li[0][0], OwnedDatum::Text("a".into()));
    assert_eq!(row_li[1][0], OwnedDatum::Text("b".into()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
