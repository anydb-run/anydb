use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  ExecContext, LeafBuilder, PartialAggLayout, PartialStateCol, PhysExec, ValuesExec, compile_rc,
};
use anydb_expr::{ExprId, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, PlanId, PlanIr, PlanNode, PlanRef, ScanNode,
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

struct PartialLeaf {
  scan_id: PlanId,
  layout: PartialAggLayout,
  rows: Vec<Vec<OwnedDatum>>,
}

impl LeafBuilder<ScopedMemKvStore> for PartialLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    if id != self.scan_id {
      return Ok(None);
    }
    Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
      self.layout.out_ty.clone(),
      self.rows.clone(),
    )))))
  }

  fn partial_agg_layout(&self, scan_id: PlanId) -> Option<PartialAggLayout> {
    (scan_id == self.scan_id).then(|| self.layout.clone())
  }
}

#[test]
fn partial_aggregate_layout_merges_count_sum_avg_min_max() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut plan = PlanIr::new();
    let i8_ty = ExprTy {
      sql_type: SqlType::Int8,
      nullable: true,
    };
    let txt_ty = ExprTy {
      sql_type: SqlType::Text,
      nullable: true,
    };
    let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
      table_id: anydb_base::TableId::new(1),
      schema_sig: 0,
      col_li: 0..2,
      key_slot: None,
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: anydb_base::TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    })))?;
    let _c0 = plan.push_expr(ExprNode::Column(0), i8_ty)?;
    let c1 = plan.push_expr(ExprNode::Column(1), txt_ty)?;
    let g0 = plan.push_expr_ref(c1)?;
    let a0 = plan.push_agg_item(AggItem {
      func: AggFunc::Count,
      arg: None,
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    })?;
    plan.push_agg_ref(a0)?;
    for (func, arg) in [
      (AggFunc::Sum, Some(ExprId(0))),
      (AggFunc::Avg, Some(ExprId(0))),
      (AggFunc::Min, Some(ExprId(1))),
      (AggFunc::Max, Some(ExprId(0))),
    ] {
      let item = plan.push_agg_item(AggItem {
        func,
        arg,
        delim: None,
        distinct: false,
        filter: None,
        order_li: 0..0,
        within_group_dir: None,
      })?;
      plan.push_agg_ref(item)?;
    }
    let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: scan,
      group_li: g0..g0 + 1,
      agg_li: 0..5,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    let plan = plan.with_root(agg);
    let layout = PartialAggLayout {
      out_ty: vec![
        SqlType::Uint8,
        SqlType::Numeric,
        SqlType::Uint8,
        SqlType::Numeric,
        SqlType::Text,
        SqlType::Int8,
        SqlType::Text,
      ],
      agg_state_li: vec![
        PartialStateCol {
          count: 0,
          sum: 0,
          variance: None,
        },
        PartialStateCol {
          count: 0,
          sum: 1,
          variance: None,
        },
        PartialStateCol {
          count: 2,
          sum: 3,
          variance: None,
        },
        PartialStateCol {
          count: 0,
          sum: 4,
          variance: None,
        },
        PartialStateCol {
          count: 0,
          sum: 5,
          variance: None,
        },
      ],
      group_col_li: vec![6],
      group_expr_li: Vec::new(),
      streamed: false,
    };
    let rows = vec![vec![
      OwnedDatum::Uint8(2),
      OwnedDatum::Numeric(30_i128.into()),
      OwnedDatum::Uint8(2),
      OwnedDatum::Numeric(30_i128.into()),
      OwnedDatum::Text("g".into()),
      OwnedDatum::Int8(20),
      OwnedDatum::Text("g".into()),
    ]];
    let leaf = Rc::new(RefCell::new(PartialLeaf {
      scan_id: scan,
      layout,
      rows,
    }));
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      out.extend(chunk.row_iter());
    }
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], OwnedDatum::Text("g".into()));
    assert_eq!(out[0][1], OwnedDatum::Int8(2));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
