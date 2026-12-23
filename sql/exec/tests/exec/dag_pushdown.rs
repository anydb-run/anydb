//! `PushdownSplitter` lowering and local scan execution parity tests.

use core::num::NonZeroU32;
use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity,
  TableMeta,
};
use anydb_exec::{
  DataRow, ExecContext, LeafBuilder, PhysExec, PointGetExec, Predicate, ScanExec, TableScanExec,
};
use anydb_expr::{BinaryOp, ColumnHint, ExprId, ExprNode};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{
  ExprTy, PlanId, PlanIr, PlanNode, PlanRef, ScanNode,
  opt::{PushdownSplitter, ScanPushdown, ScanRuntimeStat, SplitterCtx},
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::MockRuntime;
use hio_sync::Mutex;

type TestResult = Result<(), Box<dyn error::Error>>;

struct NoLeaf;

impl LeafBuilder<ScopedMemKvStore> for NoLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    _id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    Ok(None)
  }
}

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

fn scan_filter_limit_plan() -> PlanIr {
  let scan = ScanNode {
    table_id: TableId::new(4),
    schema_sig: 0,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  };
  let mut plan = PlanIr::new();
  let scan_id = plan.node_li.len() as u32;
  plan.node_li.push(PlanNode::Scan(Box::new(scan)));
  plan.col_ref_li = vec![ColId::new(1), ColId::new(2)];
  plan.expr_node_li = vec![
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(0),
      right: ExprId(3),
    },
    ExprNode::Int8(1),
    ExprNode::Int8(10),
  ];
  plan.expr_ty_li = vec![
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
    ExprTy {
      sql_type: SqlType::Text,
      nullable: true,
    },
    ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    },
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  ];
  let filter_id = plan.node_li.len() as u32;
  plan.node_li.push(PlanNode::Filter {
    input: PlanId(scan_id),
    pred: ExprId(2),
  });
  let limit_id = plan.node_li.len() as u32;
  plan.node_li.push(PlanNode::Limit {
    input: PlanId(filter_id),
    limit: Some(ExprId(4)),
    offset: None,
    ties: None,
  });
  plan.root = PlanId(limit_id);
  plan
}

#[test]
fn splitter_pushes_scan_selection_and_limit() -> TestResult {
  let plan = scan_filter_limit_plan();
  let ctx = SplitterCtx {
    col_hint_li: vec![
      ColumnHint::new(SqlType::Int8),
      ColumnHint::new(SqlType::Text),
    ],
    ..SplitterCtx::default()
  };
  let split = PushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root)?;
  assert!(
    split
      .exec_li
      .iter()
      .any(|op| matches!(op, ScanPushdown::TableScan { .. }))
  );
  assert!(
    split
      .exec_li
      .iter()
      .any(|op| matches!(op, ScanPushdown::Selection { pred_li } if pred_li == &[ExprId(2)]))
  );
  assert!(
    split
      .exec_li
      .iter()
      .any(|op| matches!(op, ScanPushdown::Limit { limit: 10, .. }))
  );
  Ok(())
}

#[test]
fn exec_context_records_scan_runtime_stats_for_table_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
    let txn = Rc::new(Mutex::new(txn));
    let scan = TableScanExec::new(
      store,
      Rc::clone(&txn),
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_residual(Predicate::Eq(
      anydb_exec::ScalarExpr::Col(0),
      anydb_exec::ScalarExpr::Const(OwnedDatum::Int8(2)),
    ));
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(scan)));
    let stat = Rc::new(RefCell::new(ScanRuntimeStat::default()));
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
      txn,
      vec![Handle::Int(1)],
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    );
    let mut point_exec = PhysExec::Scan(Box::new(ScanExec::Point(point)));
    let point_stat = Rc::new(RefCell::new(ScanRuntimeStat::default()));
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

    let _no_leaf = NoLeaf;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[path = "dag_pushdown/layout.rs"]
mod layout;
