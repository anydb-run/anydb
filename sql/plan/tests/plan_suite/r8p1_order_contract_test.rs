//! Physical order contracts must bind to one access path and handle tie-break.

use core::num::NonZeroU32;

use anydb_base::{ColId, DatabaseId, OrgId, SchemaId, ScopeId, SqlType, TableId};
use anydb_catalog::{ConstraintKind, ConstraintMeta, FIRST_USER_OID};
use anydb_expr::{BinaryOp, ExprNode, FuncId, RoutineId};
use anydb_plan::{
  Error, ExprTy, IndexScanNode, PlanIr, PlanNode, ScanNode, SortKey,
  ir::{ScanOrder, ScanOrderKey},
  opt::order::{elide_redundant_sort, index_order_li, input_sorted, table_order_li},
};
use anydb_sql_ir::{NullOrder, SortDir};

use crate::support::{SharedTableSpec, index, shared_table};

fn keyed_table() -> anydb_plan::TableSnapshot {
  let mut snap = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(10),
    name: "physical_order",
    scope_id: ScopeId::new(1),
    phys_table_id: 1035,
    col_li: &[("id", SqlType::Int8), ("k", SqlType::Int8)],
  });
  snap.meta.constraint_li = vec![ConstraintMeta {
    pg_oid: NonZeroU32::new(FIRST_USER_OID).expect("non-zero oid"),
    name: "physical_order_pkey".into(),
    kind: ConstraintKind::PrimaryKey,
    col_li: vec![ColId::new(1)],
    conenforced: true,
    conperiod: false,
    convalidated: true,
    expr_raw: None,
  }];
  snap.meta.index_li = vec![index(202, vec![ColId::new(2)])];
  snap
}

#[test]
fn r8p1_table_order_excludes_secondary_indexes() -> Result<(), Error> {
  let table = keyed_table();
  let orders = table_order_li(&table.meta);
  assert_eq!(orders.len(), 2);
  assert!(
    orders
      .iter()
      .all(|order| order.key_li.len() == 1 && order.key_li[0].col_id == ColId::new(1)),
    "table scan advertised a secondary index order: {orders:?}"
  );

  let index = &table.meta.index_li[0];
  let index_orders = index_order_li(&table.meta, index);
  assert_eq!(index_orders.len(), 2);
  let key_li: Vec<ColId> = index_orders[0]
    .key_li
    .iter()
    .map(|key| key.col_id)
    .collect();
  assert_eq!(key_li, vec![ColId::new(2), ColId::new(1)]);
  assert!(
    index_orders[1]
      .key_li
      .iter()
      .all(|key| key.dir == SortDir::Desc)
  );
  Ok(())
}

fn plan_with_leaf(table: &anydb_plan::TableSnapshot, index_scan: bool) -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  plan.col_ref_li = vec![ColId::new(1), ColId::new(2)];
  let scan_id = if index_scan {
    plan.push_node(PlanNode::IndexScan(Box::new(IndexScanNode {
      table_id: table.meta.table_id,
      index_id: table.meta.index_li[0].index_id,
      schema_sig: 1,
      scope_id: table.meta.scope_id,
      col_li: 0..2,
      key_slot: Some(1),
      sys_col_li: Vec::new(),
      index_only: false,
      filter: None,
      tier_policy: table.meta.tier_policy,
      order_li: index_order_li(&table.meta, &table.meta.index_li[0]),
    })))?
  } else {
    plan.push_node(PlanNode::Scan(Box::new(ScanNode {
      table_id: table.meta.table_id,
      schema_sig: 1,
      scope_id: table.meta.scope_id,
      col_li: 0..2,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: table.meta.tier_policy,
      order_li: table_order_li(&table.meta),
    })))?
  };
  let k = plan.push_expr(
    ExprNode::Column(1),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: true,
    },
  )?;
  let id = plan.push_expr(
    ExprNode::Column(0),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  let start = plan.mark_sort_key();
  plan.push_sort_key(SortKey {
    expr: k,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  })?;
  plan.push_sort_key(SortKey {
    expr: id,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  })?;
  let key_li = plan.sort_range_tail(start)?;
  plan.root = plan.push_node(PlanNode::Sort {
    input: scan_id,
    key_li,
  })?;
  Ok(plan)
}

#[test]
fn r8p1_secondary_index_order_matches_handle_tie_break() -> Result<(), Error> {
  let table = keyed_table();
  let plan = plan_with_leaf(&table, false)?;
  let scan_id = plan
    .node_li
    .iter()
    .position(|node| matches!(node, PlanNode::Scan(_)))
    .map(|idx| anydb_plan::PlanId(u32::try_from(idx).expect("plan id")))
    .expect("scan leaf");
  let keys = plan
    .sort_key_li
    .get(plan.sort_key_li.len() - 2..plan.sort_key_li.len())
    .expect("sort keys")
    .to_vec();
  let view = plan.as_ref();
  assert!(
    !input_sorted(&view, scan_id, &keys, &|_| NullOrder::Last),
    "table scan must not claim the k index order"
  );

  let indexed_plan = plan_with_leaf(&table, true)?;
  let index_id = indexed_plan
    .node_li
    .iter()
    .position(|node| matches!(node, PlanNode::IndexScan(_)))
    .map(|idx| anydb_plan::PlanId(u32::try_from(idx).expect("plan id")))
    .expect("index leaf");
  let keys = indexed_plan
    .sort_key_li
    .get(indexed_plan.sort_key_li.len() - 2..indexed_plan.sort_key_li.len())
    .expect("sort keys")
    .to_vec();
  let view = indexed_plan.as_ref();
  assert!(
    input_sorted(&view, index_id, &keys, &|_| NullOrder::Last),
    "index scan order must include the primary-key tie-break"
  );
  Ok(())
}

fn attach_scan(
  plan: &mut PlanIr,
  filter: Option<anydb_expr::ExprId>,
) -> Result<anydb_plan::PlanId, Error> {
  plan.col_ref_li = vec![ColId::new(1), ColId::new(2)];
  plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(10),
    schema_sig: 1,
    scope_id: Some(ScopeId::new(1)),
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter,
    tier_policy: Default::default(),
    order_li: Vec::new(),
  })))
}

fn int8_expr(plan: &mut PlanIr, slot: u32) -> Result<anydb_expr::ExprId, Error> {
  plan.push_expr(
    ExprNode::Column(slot),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )
}

fn push_single_sort(
  plan: &mut PlanIr,
  input: anydb_plan::PlanId,
  expr: anydb_expr::ExprId,
  dir: SortDir,
  null_order: NullOrder,
) -> Result<anydb_plan::PlanId, Error> {
  let start = plan.mark_sort_key();
  plan.push_sort_key(SortKey {
    expr,
    dir,
    null_order,
  })?;
  let key_li = plan.sort_range_tail(start)?;
  plan.push_node(PlanNode::Sort {
    input,
    key_li,
  })
}

#[test]
fn r10p3_sort_elision_rejects_typemod_volatile_and_udf_fixed_columns() -> Result<(), Error> {
  // ORDER BY k::varchar(2), id over an order that matches raw k must not elide.
  let mut plan = PlanIr::new();
  let scan = attach_scan(&mut plan, None)?;
  let k = plan.push_expr(
    ExprNode::Column(1),
    ExprTy {
      sql_type: SqlType::Text,
      nullable: false,
    },
  )?;
  let cast = plan.push_expr(
    ExprNode::Cast {
      arg: k,
      to: SqlType::Varchar,
      type_mod: 2,
    },
    ExprTy {
      sql_type: SqlType::Varchar,
      nullable: false,
    },
  )?;
  let id = int8_expr(&mut plan, 0)?;
  let start = plan.mark_sort_key();
  plan.push_sort_key(SortKey {
    expr: cast,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  })?;
  plan.push_sort_key(SortKey {
    expr: id,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  })?;
  let key_li = plan.sort_range_tail(start)?;
  plan.root = plan.push_node(PlanNode::Sort {
    input: scan,
    key_li,
  })?;
  if let Some(PlanNode::Scan(scan_node)) = plan.node_mut(scan) {
    scan_node.order_li = vec![ScanOrder {
      key_li: vec![
        ScanOrderKey {
          col_id: ColId::new(2),
          dir: SortDir::Asc,
          null_order: NullOrder::First,
          nullable: false,
        },
        ScanOrderKey {
          col_id: ColId::new(1),
          dir: SortDir::Asc,
          null_order: NullOrder::First,
          nullable: false,
        },
      ],
    }];
  }
  elide_redundant_sort(&mut plan, |_| NullOrder::Last);
  assert!(
    matches!(plan.node(plan.root), Some(PlanNode::Sort { .. })),
    "type-mod cast sort key must keep SortedExec"
  );

  // WHERE k::varchar(2) = 'ab' ORDER BY k DESC must not fix k.
  let mut plan = PlanIr::new();
  let k = plan.push_expr(
    ExprNode::Column(1),
    ExprTy {
      sql_type: SqlType::Text,
      nullable: false,
    },
  )?;
  let cast = plan.push_expr(
    ExprNode::Cast {
      arg: k,
      to: SqlType::Varchar,
      type_mod: 2,
    },
    ExprTy {
      sql_type: SqlType::Varchar,
      nullable: false,
    },
  )?;
  let ab = plan.push_expr(
    ExprNode::Text("ab"),
    ExprTy {
      sql_type: SqlType::Text,
      nullable: false,
    },
  )?;
  let pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: cast,
      right: ab,
    },
    ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    },
  )?;
  let scan = attach_scan(&mut plan, Some(pred))?;
  let k = int8_expr(&mut plan, 1)?;
  plan.root = push_single_sort(&mut plan, scan, k, SortDir::Desc, NullOrder::Last)?;
  elide_redundant_sort(&mut plan, |_| NullOrder::Last);
  assert!(
    matches!(plan.node(plan.root), Some(PlanNode::Sort { .. })),
    "cast predicate must not fix k for ORDER BY k DESC"
  );

  // WHERE id = volatile function must not fix id.
  let mut plan = PlanIr::new();
  let id = int8_expr(&mut plan, 0)?;
  let start = plan.mark_expr_arg();
  let arg_li = plan.expr_arg_range_tail(start)?;
  let rhs = plan.push_expr(
    ExprNode::FuncCall {
      id: FuncId::Random,
      arg_li,
    },
    ExprTy {
      sql_type: SqlType::Float8,
      nullable: false,
    },
  )?;
  let pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: id,
      right: rhs,
    },
    ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    },
  )?;
  let scan = attach_scan(&mut plan, Some(pred))?;
  let id = int8_expr(&mut plan, 0)?;
  plan.root = push_single_sort(&mut plan, scan, id, SortDir::Desc, NullOrder::Last)?;
  elide_redundant_sort(&mut plan, |_| NullOrder::Last);
  assert!(
    matches!(plan.node(plan.root), Some(PlanNode::Sort { .. })),
    "volatile equality must not fix id"
  );

  // WHERE id = udf(...) must not fix id.
  let mut plan = PlanIr::new();
  let id = int8_expr(&mut plan, 0)?;
  let routine = RoutineId::new(1).ok_or(Error::InvalidPlan("routine id"))?;
  let rhs = plan.push_expr(
    ExprNode::SqlUdf(routine),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  let pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: id,
      right: rhs,
    },
    ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    },
  )?;
  let scan = attach_scan(&mut plan, Some(pred))?;
  let id = int8_expr(&mut plan, 0)?;
  plan.root = push_single_sort(&mut plan, scan, id, SortDir::Desc, NullOrder::Last)?;
  elide_redundant_sort(&mut plan, |_| NullOrder::Last);
  assert!(
    matches!(plan.node(plan.root), Some(PlanNode::Sort { .. })),
    "UDF equality must not fix id"
  );
  Ok(())
}
