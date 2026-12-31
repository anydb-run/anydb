//! Local scan runtime statistics tests.

use core::num::NonZeroU32;
use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity,
  TableMeta,
};
use anydb_exec::{
  DataRow, ExecContext, PhysExec, PointGetExec, Predicate, ScanExec, ScanStat, TableScanExec,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_meta() -> TableMeta {
  let mut meta = TableMeta {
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
  };
  meta.constraint_li.push(ConstraintMeta {
    name: "t_pkey".into(),
    pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![ColId::new(1)],
    expr_raw: None,
  });
  meta
}

#[test]
fn exec_context_records_scan_runtime_stats_for_table_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let mut txn = SqlTxn::begin(kv, SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    store.insert(
      &mut txn,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text("a".into())),
      ],
    )?;
    store.insert(
      &mut txn,
      &Handle::Int(2),
      &[
        (ColId::new(1), OwnedDatum::Int8(2)),
        (ColId::new(2), OwnedDatum::Text("b".into())),
      ],
    )?;
    let txn = SqlTxnOwner::new(txn);
    let scan = TableScanExec::new(
      store,
      txn.handle(),
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_residual(Predicate::Eq(
      anydb_exec::ScalarExpr::Col(0),
      anydb_exec::ScalarExpr::Const(OwnedDatum::Int8(2)),
    ));
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(scan)));
    let stat = Rc::new(RefCell::new(ScanStat::default()));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_scan_stat(Rc::clone(&stat));
    let mut rows: Vec<DataRow> = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      rows.extend(chunk.row_iter());
    }
    assert_eq!(
      rows,
      vec![vec![OwnedDatum::Int8(2), OwnedDatum::Text("b".into())]]
    );
    assert!(stat.borrow().request_cnt >= 1);

    let point_store = TableStore::new(table_meta(), ColId::new(1))?;
    let point = PointGetExec::new(
      point_store,
      txn.handle(),
      vec![Handle::Int(1)],
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    );
    let mut point_exec = PhysExec::Scan(Box::new(ScanExec::Point(point)));
    let point_stat = Rc::new(RefCell::new(ScanStat::default()));
    let mut point_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_scan_stat(Rc::clone(&point_stat));
    let mut point_rows: Vec<DataRow> = Vec::new();
    while let Some(chunk) = point_exec.next_chunk(&mut point_ctx).await? {
      point_rows.extend(chunk.row_iter());
    }
    assert_eq!(
      point_rows,
      vec![vec![OwnedDatum::Int8(1), OwnedDatum::Text("a".into())]]
    );
    assert_eq!(point_stat.borrow().request_cnt, 1);

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
