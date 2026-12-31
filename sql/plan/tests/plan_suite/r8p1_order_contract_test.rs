//! Physical order contracts must bind to one access path and handle tie-break.

use core::num::NonZeroU32;

use anydb_base::{ColId, DatabaseId, OrgId, SchemaId, TableId};
use anydb_catalog::{ConstraintKind, ConstraintMeta, FIRST_USER_OID};
use anydb_expr::ExprNode;
use anydb_plan::{
  Error, ExprTy, IndexScanNode, PlanIr, PlanNode, ScanNode, SortKey,
  opt::order::{index_order_li, resolve_sort, table_order_li},
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::{NullOrder, SortDir};

use crate::support::{SharedTableSpec, index, shared_table};

fn keyed_table() -> anydb_plan::TableSnapshot {
  let mut snap = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(10),
    name: "physical_order",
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
  let contract = resolve_sort(&view, scan_id, &keys, &|_| NullOrder::Last)
    .ok_or(Error::InvalidPlan("missing table scan sort contract"))?;
  assert!(
    !contract.accepts_any(&table_order_li(&table.meta)),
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
  let contract = resolve_sort(&view, index_id, &keys, &|_| NullOrder::Last)
    .ok_or(Error::InvalidPlan("missing index scan sort contract"))?;
  assert!(
    contract.accepts_any(&index_order_li(&table.meta, &table.meta.index_li[0])),
    "index scan order must include the primary-key tie-break"
  );
  Ok(())
}
