//! Tests for `r20p4`: descending `TableScan` pushdown split, mixed-direction
//! `StreamAgg` execution (`O(1)` memory), and redundant outer `Sort` elimination.

#![recursion_limit = "256"]

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{ColId, OwnedDatum, SqlType, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{ExecContext, ExecutorMeta, LeafBuilder, PhysExec, compile};
use anydb_expr::ExprNode;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, OutputCol, PlanId, PlanIr, PlanNode, PlanRef, ScanNode,
  ir::SortKey,
  opt::{PushdownSplitter, ScanPushdown, SplitterCtx},
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

struct NoDefaultLeaf;

impl LeafBuilder<ScopedMemKvStore> for NoDefaultLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    _id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    Ok(None)
  }
}

#[test]
fn splitter_propagates_descending_table_scan_order() -> TestResult {
  let mut plan = PlanIr::new();
  let i8_ty = ExprTy {
    sql_type: SqlType::Int8,
    nullable: false,
  };
  plan.col_ref_li = vec![ColId::new(1), ColId::new(2)];
  let c0 = plan.push_expr(ExprNode::Column(0), i8_ty)?;
  let s = plan.mark_sort_key();
  plan.push_sort_key(SortKey {
    expr: c0,
    dir: SortDir::Desc,
    null_order: NullOrder::First,
  })?;
  let order_li = plan.sort_range_tail(s)?;
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(4),
    schema_sig: 0,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let sort = plan.push_node(PlanNode::Sort {
    input: scan,
    key_li: order_li,
  })?;
  let plan = plan.with_root(sort);
  let split =
    PushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default()).split(plan.root)?;
  assert!(
    split
      .exec_li
      .iter()
      .any(|op| matches!(op, ScanPushdown::TableScan { .. }))
  );
  Ok(())
}

#[test]
fn compile_uses_stream_agg_over_mixed_dir_sort_and_elides_outer_sort() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut plan = PlanIr::new();
    let i8_ty = ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    };
    let rows = [(1i64, 10i64), (1, 20), (1, 10), (2, 5), (2, 5)];
    let r_start = u32::try_from(plan.expr_ref_li.len())?;
    for &(a, b) in &rows {
      let ea = plan.push_expr(ExprNode::Int8(a), i8_ty)?;
      let eb = plan.push_expr(ExprNode::Int8(b), i8_ty)?;
      plan.push_expr_ref(ea)?;
      plan.push_expr_ref(eb)?;
    }
    let r_end = u32::try_from(plan.expr_ref_li.len())?;
    let values = plan.push_node(PlanNode::Values(anydb_plan::ValuesNode {
      item_li: r_start..r_end,
      col_len: 2,
    }))?;
    let c0 = plan.push_expr(ExprNode::Column(0), i8_ty)?;
    let c1 = plan.push_expr(ExprNode::Column(1), i8_ty)?;
    let s_in = plan.mark_sort_key();
    plan.push_sort_key(SortKey {
      expr: c0,
      dir: SortDir::Asc,
      null_order: NullOrder::First,
    })?;
    plan.push_sort_key(SortKey {
      expr: c1,
      dir: SortDir::Desc,
      null_order: NullOrder::Last,
    })?;
    let inner_keys = plan.sort_range_tail(s_in)?;
    let inner_sort = plan.push_node(PlanNode::Sort {
      input: values,
      key_li: inner_keys,
    })?;

    // Outer redundant Sort(c0 ASC) above Sort(c0 ASC, c1 DESC) is eliminated at compile time.
    let s_out = plan.mark_sort_key();
    plan.push_sort_key(SortKey {
      expr: c0,
      dir: SortDir::Asc,
      null_order: NullOrder::First,
    })?;
    let outer_keys = plan.sort_range_tail(s_out)?;
    let outer_sort = plan.push_node(PlanNode::Sort {
      input: inner_sort,
      key_li: outer_keys,
    })?;
    let mut sort_plan = plan.clone();
    sort_plan.root = outer_sort;
    sort_plan.output_li = vec![
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Int8,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: false,
        hidden: false,
      },
      OutputCol {
        name_id: 1,
        sql_type: SqlType::Int8,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: false,
        hidden: false,
      },
    ];
    let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(
      &sort_plan,
      Rc::new(RefCell::new(NoDefaultLeaf)),
    )?;
    assert!(matches!(exec, PhysExec::Sort(_)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut sorted_got = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      sorted_got.extend(chunk.row_iter());
    }
    assert_eq!(
      sorted_got,
      vec![
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(20)],
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
        vec![OwnedDatum::Int8(2), OwnedDatum::Int8(5)],
        vec![OwnedDatum::Int8(2), OwnedDatum::Int8(5)],
      ]
    );
    // Aggregate(GROUP BY c0, c1, COUNT(*)) above Sort(c0 ASC, c1 DESC) uses streaming O(1) mode.
    let g_start = u32::try_from(plan.expr_ref_li.len())?;
    plan.push_expr_ref(c0)?;
    plan.push_expr_ref(c1)?;
    let g_end = u32::try_from(plan.expr_ref_li.len())?;
    let item_idx = u32::try_from(plan.agg_item_li.len())?;
    plan.agg_item_li.push(AggItem {
      func: AggFunc::Count,
      arg: None,
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    });
    let a_start = u32::try_from(plan.agg_ref_li.len())?;
    plan.agg_ref_li.push(item_idx);
    let a_end = u32::try_from(plan.agg_ref_li.len())?;
    let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: inner_sort,
      group_li: g_start..g_end,
      agg_li: a_start..a_end,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    plan.root = agg;
    let mut agg_exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(
      &plan,
      Rc::new(RefCell::new(NoDefaultLeaf)),
    )?;
    assert!(matches!(agg_exec, PhysExec::Aggregate(_)));
    assert_eq!(agg_exec.name(), "StreamAgg");
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut got = Vec::new();
    while let Some(chunk) = agg_exec.next_chunk(&mut ctx).await? {
      got.extend(chunk.row_iter());
    }
    assert_eq!(
      got,
      vec![
        vec![
          OwnedDatum::Int8(1),
          OwnedDatum::Int8(20),
          OwnedDatum::Int8(1)
        ],
        vec![
          OwnedDatum::Int8(1),
          OwnedDatum::Int8(10),
          OwnedDatum::Int8(2)
        ],
        vec![
          OwnedDatum::Int8(2),
          OwnedDatum::Int8(5),
          OwnedDatum::Int8(2)
        ],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
