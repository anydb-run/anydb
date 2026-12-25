use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{OwnedDatum, SqlDecimal, SqlType, TimeoutBudget};
use anydb_exec::{DataRow, Error as ExecError, ExecContext, compile_rc};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, OuterRef, OutputCol, PlanIr, PlanNode, ProjectItem, Slot,
  SubqueryKind, SubqueryRef,
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

use super::{
  INNER_TABLE_ID, OUTER_TABLE_ID, QuantifiedPlanSpec, TableSpec, TestLeaf, TestResult,
  compile_quantified_plan, drain_exec, int, push_scan, ty,
};

#[test]
fn correlated_scalar_agg_handles_count_sum_having_group_by_and_outer_proj() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let outer_rows = vec![
      vec![int(1), int(10), int(100)], // k=10: 2 inner rows (y=5, 15)
      vec![int(2), int(20), int(200)], // k=20: 1 inner row (y=NULL)
      vec![int(3), int(30), int(300)], // k=30: 0 inner rows
      vec![int(4), OwnedDatum::Null, int(400)], // k=NULL: 0 matching rows
    ];
    let inner_rows = vec![
      vec![int(10), int(5)],
      vec![int(10), int(15)],
      vec![int(20), OwnedDatum::Null],
    ];

    // 1. `SELECT o.id, (SELECT COUNT(*) ...), (SELECT SUM(y) ...) FROM outer o`
    //    Empty group: COUNT(*)=0, SUM(y)=NULL.
    let mut plan = PlanIr::default();
    let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 3)?;

    let make_agg_sub = |plan: &mut PlanIr,
                        func: AggFunc,
                        arg_col: Option<u32>,
                        having_ne_two: bool,
                        group_by_k: bool,
                        add_outer_bias: bool|
     -> Result<anydb_expr::ExprId, Box<dyn error::Error>> {
      let i_scan = push_scan(plan, INNER_TABLE_ID, 2)?;
      let ik = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
      let o_slot = plan.push_slot(Slot::OuterRef(OuterRef {
        depth: 1,
        col_slot: 1,
      }))?;
      let ok = plan.push_expr(ExprNode::Param(o_slot), ty(SqlType::Int8))?;
      let eq = plan.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: ik,
          right: ok,
        },
        ty(SqlType::Bool),
      )?;
      let flt = plan.push_node(PlanNode::Filter {
        input: i_scan,
        pred: eq,
      })?;
      let arg = match arg_col {
        Some(col) => Some(plan.push_expr(ExprNode::Column(col), ty(SqlType::Int8))?),
        None => None,
      };
      let agg_idx = plan.push_agg_item(AggItem {
        func,
        arg,
        delim: None,
        order_li: 0..0,
        distinct: false,
        filter: None,
        within_group_dir: None,
      })?;
      let ref_start = u32::try_from(plan.agg_ref_li.len())?;
      plan.agg_ref_li.push(agg_idx);
      let ref_end = u32::try_from(plan.agg_ref_li.len())?;

      let g_start = u32::try_from(plan.expr_ref_li.len())?;
      if group_by_k {
        let g_expr = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
        plan.expr_ref_li.push(g_expr);
      }
      let g_end = u32::try_from(plan.expr_ref_li.len())?;

      let having = if having_ne_two {
        let agg_expr = plan.push_slot(Slot::Aggregate(agg_idx))?;
        let agg_ref = plan.push_expr(ExprNode::Param(agg_expr), ty(SqlType::Int8))?;
        let two = plan.push_expr(ExprNode::Int8(2), ty(SqlType::Int8))?;
        Some(plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Ne,
            left: agg_ref,
            right: two,
          },
          ty(SqlType::Bool),
        )?)
      } else {
        None
      };

      let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
        input: flt,
        group_li: g_start..g_end,
        agg_li: ref_start..ref_end,
        having,
        grouping_set_li: Vec::new(),
      })))?;

      let sub_root = if add_outer_bias {
        let agg_slot = plan.push_slot(Slot::Aggregate(agg_idx))?;
        let agg_expr = plan.push_expr(ExprNode::Param(agg_slot), ty(SqlType::Int8))?;
        let bias_slot = plan.push_slot(Slot::OuterRef(OuterRef {
          depth: 1,
          col_slot: 2,
        }))?;
        let bias_expr = plan.push_expr(ExprNode::Param(bias_slot), ty(SqlType::Int8))?;
        let sum_expr = plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Add,
            left: agg_expr,
            right: bias_expr,
          },
          ty(SqlType::Int8),
        )?;
        let p_start = u32::try_from(plan.project_item_li.len())?;
        plan.project_item_li.push(ProjectItem {
          expr: sum_expr,
          name_id: 0,
        });
        let p_end = u32::try_from(plan.project_item_li.len())?;
        plan.push_node(PlanNode::Project {
          input: agg_node,
          item_li: p_start..p_end,
        })?
      } else if group_by_k {
        let agg_slot = plan.push_slot(Slot::Aggregate(agg_idx))?;
        let agg_expr = plan.push_expr(ExprNode::Param(agg_slot), ty(SqlType::Int8))?;
        let p_start = u32::try_from(plan.project_item_li.len())?;
        plan.project_item_li.push(ProjectItem {
          expr: agg_expr,
          name_id: 0,
        });
        let p_end = u32::try_from(plan.project_item_li.len())?;
        plan.push_node(PlanNode::Project {
          input: agg_node,
          item_li: p_start..p_end,
        })?
      } else {
        agg_node
      };

      let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
        plan: sub_root,
        kind: SubqueryKind::Scalar,
        left_li: 0..0,
        elem_ty: SqlType::Unknown,
      }))?;
      Ok(plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Int8))?)
    };

    let c_sub = make_agg_sub(&mut plan, AggFunc::Count, None, false, false, false)?;
    let s_sub = make_agg_sub(&mut plan, AggFunc::Sum, Some(1), false, false, false)?;
    let h_sub = make_agg_sub(&mut plan, AggFunc::Count, None, true, false, false)?;
    let g_sub = make_agg_sub(&mut plan, AggFunc::Count, None, false, true, false)?;
    let b_sub = make_agg_sub(&mut plan, AggFunc::Max, Some(1), false, false, true)?;

    let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for expr in [id_col, c_sub, s_sub, h_sub, g_sub, b_sub] {
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.root = plan.push_node(PlanNode::Project {
      input: o_scan,
      item_li: p_start..p_end,
    })?;
    plan.output_li = vec![
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Int8,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      };
      6
    ];

    let outer_scan_cnt = Rc::new(Cell::new(0));
    let inner_scan_cnt = Rc::new(Cell::new(0));
    let leaf = Rc::new(RefCell::new(TestLeaf {
      outer: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
        rows: outer_rows,
        batch_size: 2,
        scan_cnt: outer_scan_cnt,
      },
      inner: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8],
        rows: inner_rows,
        batch_size: 2,
        scan_cnt: Rc::clone(&inner_scan_cnt),
      },
    }));
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let rows = drain_exec(&mut exec).await?;
    assert_eq!(
      inner_scan_cnt.get(),
      5,
      "each of the 5 correlated scalar aggregate subqueries must scan inner once across all 4 outer rows (never 4x)"
    );
    assert_eq!(
      rows,
      vec![
        // id=1 (k=10, bias=100): COUNT=2, SUM=20, HAVING!=2=>NULL, GROUP BY COUNT=2, MAX+bias=115
        vec![
          int(1),
          int(2),
          OwnedDatum::Numeric(SqlDecimal::from(20_i64)),
          OwnedDatum::Null,
          int(2),
          int(115),
        ],
        // id=2 (k=20, bias=200): COUNT=1, SUM=NULL, HAVING!=2=>1, GROUP BY COUNT=1, MAX+bias=NULL
        vec![
          int(2),
          int(1),
          OwnedDatum::Null,
          int(1),
          int(1),
          OwnedDatum::Null,
        ],
        // id=3 (k=30, bias=300): empty -> COUNT=0, SUM=NULL, HAVING!=2=>0, GROUP BY COUNT=NULL, MAX+bias=NULL
        vec![
          int(3),
          int(0),
          OwnedDatum::Null,
          int(0),
          OwnedDatum::Null,
          OwnedDatum::Null,
        ],
        // id=4 (k=NULL, bias=400): empty -> COUNT=0, SUM=NULL, HAVING!=2=>0, GROUP BY COUNT=NULL, MAX+bias=NULL
        vec![
          int(4),
          int(0),
          OwnedDatum::Null,
          int(0),
          OwnedDatum::Null,
          OwnedDatum::Null,
        ],
      ]
    );
    Ok(())
  })
}

#[test]
fn correlated_scalar_agg_q17_q20_key_shapes_scan_inner_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Outer columns: `(id, partkey, suppkey)`.
    let outer_rows = vec![
      vec![int(1), int(10), int(1)],
      vec![int(2), int(10), int(2)],
      vec![int(3), int(20), int(1)],
      vec![int(4), OwnedDatum::Null, int(1)],
      vec![int(5), int(30), OwnedDatum::Null],
    ];
    // Inner columns: `(partkey, suppkey, quantity)`.
    let inner_rows = vec![
      vec![int(10), int(1), int(2)],
      vec![int(10), int(1), int(3)],
      vec![int(10), int(1), OwnedDatum::Null],
      vec![int(10), int(2), int(5)],
      vec![int(20), OwnedDatum::Null, int(4)],
      vec![int(30), int(7), int(7)],
      vec![OwnedDatum::Null, int(1), int(9)],
    ];

    let mut plan = PlanIr::default();
    let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 3)?;

    let make_sub =
      |plan: &mut PlanIr, two_keys: bool| -> Result<anydb_expr::ExprId, Box<dyn error::Error>> {
        let i_scan = push_scan(plan, INNER_TABLE_ID, 3)?;
        let ik1 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
        let ok1_slot = plan.push_slot(Slot::OuterRef(OuterRef {
          depth: 1,
          col_slot: 1,
        }))?;
        let ok1 = plan.push_expr(ExprNode::Param(ok1_slot), ty(SqlType::Int8))?;
        let eq1 = plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Eq,
            left: ik1,
            right: ok1,
          },
          ty(SqlType::Bool),
        )?;
        let pred = if two_keys {
          let ik2 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
          let ok2_slot = plan.push_slot(Slot::OuterRef(OuterRef {
            depth: 1,
            col_slot: 2,
          }))?;
          let ok2 = plan.push_expr(ExprNode::Param(ok2_slot), ty(SqlType::Int8))?;
          let eq2 = plan.push_expr(
            ExprNode::Binary {
              op: BinaryOp::Eq,
              left: ik2,
              right: ok2,
            },
            ty(SqlType::Bool),
          )?;
          plan.push_expr(ExprNode::And(eq1, eq2), ty(SqlType::Bool))?
        } else {
          eq1
        };
        let flt = plan.push_node(PlanNode::Filter {
          input: i_scan,
          pred,
        })?;
        let arg = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int8))?;
        let agg_idx = plan.push_agg_item(AggItem {
          func: AggFunc::Sum,
          arg: Some(arg),
          delim: None,
          order_li: 0..0,
          distinct: false,
          filter: None,
          within_group_dir: None,
        })?;
        let ref_start = u32::try_from(plan.agg_ref_li.len())?;
        plan.agg_ref_li.push(agg_idx);
        let ref_end = u32::try_from(plan.agg_ref_li.len())?;
        let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
          input: flt,
          group_li: 0..0,
          agg_li: ref_start..ref_end,
          having: None,
          grouping_set_li: Vec::new(),
        })))?;
        let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
          plan: agg_node,
          kind: SubqueryKind::Scalar,
          left_li: 0..0,
          elem_ty: SqlType::Unknown,
        }))?;
        Ok(plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Int8))?)
      };

    let by_part = make_sub(&mut plan, false)?;
    let by_part_supp = make_sub(&mut plan, true)?;
    let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for expr in [id_col, by_part, by_part_supp] {
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.root = plan.push_node(PlanNode::Project {
      input: o_scan,
      item_li: p_start..p_end,
    })?;
    plan.output_li = vec![
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Int8,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      },
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Numeric,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      },
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Numeric,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      },
    ];

    let outer_scan_cnt = Rc::new(Cell::new(0));
    let inner_scan_cnt = Rc::new(Cell::new(0));
    let leaf = Rc::new(RefCell::new(TestLeaf {
      outer: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
        rows: outer_rows,
        batch_size: 2,
        scan_cnt: outer_scan_cnt,
      },
      inner: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
        rows: inner_rows,
        batch_size: 3,
        scan_cnt: Rc::clone(&inner_scan_cnt),
      },
    }));
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let rows = drain_exec(&mut exec).await?;
    let sum = |value: i64| OwnedDatum::Numeric(SqlDecimal::from(value));
    assert_eq!(
      inner_scan_cnt.get(),
      2,
      "Q17-style and Q20-style scalar aggregates must each scan inner once across all outer rows"
    );
    assert_eq!(
      rows,
      vec![
        // (id, SUM by partkey, SUM by (partkey, suppkey))
        vec![int(1), sum(10), sum(5)],
        vec![int(2), sum(10), sum(5)],
        // (20, NULL) contributes to the part-key group; the pair-key group skips it.
        vec![int(3), sum(4), OwnedDatum::Null],
        // NULL outer key never probes a group.
        vec![int(4), OwnedDatum::Null, OwnedDatum::Null],
        // NULL suppkey matches no pair; the single-key group still sums (30, *, 7).
        vec![int(5), sum(7), OwnedDatum::Null],
      ]
    );
    Ok(())
  })
}

#[test]
fn quantified_ne_all_direct_subquery_kind_preserves_3vl_and_single_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Correlated `x <> ALL (SELECT y FROM inner WHERE inner.k = outer.k)`:
    // op_code = 1 (<>), all = true (ALL).
    let outer_rows = vec![
      vec![int(1), int(1), int(15)],           // S={10, 20} -> TRUE
      vec![int(2), int(1), int(10)],           // S={10, 20} -> FALSE
      vec![int(3), int(1), OwnedDatum::Null],  // S={10, 20}, x=NULL -> NULL
      vec![int(4), int(2), int(15)],           // S={10, NULL} -> NULL
      vec![int(5), int(2), int(10)],           // S={10, NULL} -> FALSE
      vec![int(6), int(3), int(15)],           // S={NULL} -> NULL
      vec![int(7), int(4), int(15)],           // S=empty -> TRUE
      vec![int(8), int(4), OwnedDatum::Null],  // S=empty, x=NULL -> TRUE
      vec![int(9), OwnedDatum::Null, int(15)], // k=NULL -> S=empty -> TRUE
    ];
    let inner_rows = vec![
      vec![int(1), int(10)],
      vec![int(1), int(20)],
      vec![int(2), int(10)],
      vec![int(2), OwnedDatum::Null],
      vec![int(3), OwnedDatum::Null],
    ];

    let (mut exec, inner_cnt) = compile_quantified_plan(QuantifiedPlanSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: outer_rows.clone(),
      inner_schema: vec![SqlType::Int8, SqlType::Int8],
      inner_rows,
      op_code: 1,
      all: true,
      correlated: true,
      project_verdict: true,
    })?;
    let rows = drain_exec(&mut exec).await?;
    assert_eq!(inner_cnt.get(), 1, "correlated <> ALL must scan inner once");
    assert_eq!(
      rows,
      vec![
        vec![int(1), OwnedDatum::Bool(true)],
        vec![int(2), OwnedDatum::Bool(false)],
        vec![int(3), OwnedDatum::Null],
        vec![int(4), OwnedDatum::Null],
        vec![int(5), OwnedDatum::Bool(false)],
        vec![int(6), OwnedDatum::Null],
        vec![int(7), OwnedDatum::Bool(true)],
        vec![int(8), OwnedDatum::Bool(true)],
        vec![int(9), OwnedDatum::Bool(true)],
      ]
    );

    // Uncorrelated `x <> ALL (SELECT y FROM inner)` with {10, 20, NULL} and empty S.
    let (mut u_exec, u_cnt) = compile_quantified_plan(QuantifiedPlanSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: vec![
        vec![int(1), int(1), int(10)],
        vec![int(2), int(1), int(99)],
        vec![int(3), int(1), OwnedDatum::Null],
      ],
      inner_schema: vec![SqlType::Int8],
      inner_rows: vec![vec![int(10)], vec![int(20)], vec![OwnedDatum::Null]],
      op_code: 1,
      all: true,
      correlated: false,
      project_verdict: true,
    })?;
    let u_rows = drain_exec(&mut u_exec).await?;
    assert_eq!(u_cnt.get(), 1);
    assert_eq!(
      u_rows,
      vec![
        vec![int(1), OwnedDatum::Bool(false)],
        vec![int(2), OwnedDatum::Null],
        vec![int(3), OwnedDatum::Null],
      ]
    );

    // Uncorrelated `<> ALL` over an empty set returns TRUE even when left is NULL.
    let (mut empty_exec, empty_cnt) = compile_quantified_plan(QuantifiedPlanSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: vec![
        vec![int(1), int(1), int(10)],
        vec![int(2), int(1), OwnedDatum::Null],
      ],
      inner_schema: vec![SqlType::Int8],
      inner_rows: Vec::new(),
      op_code: 1,
      all: true,
      correlated: false,
      project_verdict: true,
    })?;
    let empty_rows = drain_exec(&mut empty_exec).await?;
    assert_eq!(empty_cnt.get(), 1);
    assert_eq!(
      empty_rows,
      vec![
        vec![int(1), OwnedDatum::Bool(true)],
        vec![int(2), OwnedDatum::Bool(true)],
      ]
    );
    Ok(())
  })
}

#[test]
fn correlated_scalar_agg_enforces_work_mem_for_group_state() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let outer_rows = vec![vec![int(1), int(1)]];
    let inner_rows: Vec<DataRow> = (1..=80_i64).map(|key| vec![int(key), int(key)]).collect();
    let mut plan = PlanIr::default();
    let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 2)?;
    let i_scan = push_scan(&mut plan, INNER_TABLE_ID, 2)?;
    let ik = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let o_slot = plan.push_slot(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 1,
    }))?;
    let ok = plan.push_expr(ExprNode::Param(o_slot), ty(SqlType::Int8))?;
    let eq = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: ik,
        right: ok,
      },
      ty(SqlType::Bool),
    )?;
    let flt = plan.push_node(PlanNode::Filter {
      input: i_scan,
      pred: eq,
    })?;
    let agg_idx = plan.push_agg_item(AggItem {
      func: AggFunc::Count,
      arg: None,
      delim: None,
      order_li: 0..0,
      distinct: false,
      filter: None,
      within_group_dir: None,
    })?;
    let ref_start = u32::try_from(plan.agg_ref_li.len())?;
    plan.agg_ref_li.push(agg_idx);
    let ref_end = u32::try_from(plan.agg_ref_li.len())?;
    let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: flt,
      group_li: 0..0,
      agg_li: ref_start..ref_end,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: agg_node,
      kind: SubqueryKind::Scalar,
      left_li: 0..0,
      elem_ty: SqlType::Unknown,
    }))?;
    let s_sub = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Int8))?;
    let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for expr in [id_col, s_sub] {
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.root = plan.push_node(PlanNode::Project {
      input: o_scan,
      item_li: p_start..p_end,
    })?;
    plan.output_li = vec![
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Int8,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      };
      2
    ];
    let outer_cnt = Rc::new(Cell::new(0));
    let inner_cnt = Rc::new(Cell::new(0));
    let leaf = Rc::new(RefCell::new(TestLeaf {
      outer: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8],
        rows: outer_rows,
        batch_size: 2,
        scan_cnt: outer_cnt,
      },
      inner: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8],
        rows: inner_rows,
        batch_size: 4,
        scan_cnt: inner_cnt,
      },
    }));
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_work_mem(64);
    let err = loop {
      match exec.next_chunk(&mut ctx).await {
        Ok(Some(_)) => continue,
        Ok(None) => panic!("scalar aggregate state must honor work_mem"),
        Err(err) => break err,
      }
    };
    assert!(
      matches!(err, ExecError::WorkMemExceeded),
      "unexpected error: {err:?}"
    );
    Ok(())
  })
}

#[test]
fn rl8_02_scalar_agg_unmatched_group_overflow_does_not_throw() -> TestResult {
  use anydb_expr::{EvalPolicy, UnaryOp};
  use anydb_plan::opt::OptimizerPipeline;

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // 1. `SELECT t.k, (SELECT SUM(s.a + s.b) FROM s WHERE s.k = t.k) FROM t`
    // 2. `SELECT t.k, (SELECT SUM(s.a) FROM s WHERE s.k = t.k AND (s.a + s.b) > 0) FROM t`
    // 3. `SELECT t.k, (SELECT SUM(-s.a) FROM s WHERE s.k = t.k) FROM t`
    for case in 0..3_u8 {
      let mut plan = PlanIr::default();
      let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 1)?;
      let i_scan = push_scan(&mut plan, INNER_TABLE_ID, 3)?;
      let ik = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
      let ia = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
      let ib = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int8))?;
      let o_slot = plan.push_slot(Slot::OuterRef(OuterRef {
        depth: 1,
        col_slot: 0,
      }))?;
      let ok = plan.push_expr(ExprNode::Param(o_slot), ty(SqlType::Int8))?;
      let corr_eq = plan.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: ik,
          right: ok,
        },
        ty(SqlType::Bool),
      )?;
      let pred = if case == 1 {
        let sum_ab = plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Add,
            left: ia,
            right: ib,
          },
          ty(SqlType::Int8),
        )?;
        let zero = plan.push_expr(ExprNode::Int8(0), ty(SqlType::Int8))?;
        let gt_zero = plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Gt,
            left: sum_ab,
            right: zero,
          },
          ty(SqlType::Bool),
        )?;
        plan.push_expr(ExprNode::And(corr_eq, gt_zero), ty(SqlType::Bool))?
      } else {
        corr_eq
      };
      let flt = plan.push_node(PlanNode::Filter {
        input: i_scan,
        pred,
      })?;
      let agg_arg = match case {
        0 => plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Add,
            left: ia,
            right: ib,
          },
          ty(SqlType::Int8),
        )?,
        1 => ia,
        _ => plan.push_expr(
          ExprNode::Unary {
            op: UnaryOp::Neg,
            arg: ia,
          },
          ty(SqlType::Int8),
        )?,
      };
      let agg_idx = plan.push_agg_item(AggItem {
        func: AggFunc::Sum,
        arg: Some(agg_arg),
        delim: None,
        order_li: 0..0,
        distinct: false,
        filter: None,
        within_group_dir: None,
      })?;
      let ref_start = u32::try_from(plan.agg_ref_li.len())?;
      plan.agg_ref_li.push(agg_idx);
      let ref_end = u32::try_from(plan.agg_ref_li.len())?;
      let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
        input: flt,
        group_li: 0..0,
        agg_li: ref_start..ref_end,
        having: None,
        grouping_set_li: Vec::new(),
      })))?;
      let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
        plan: agg_node,
        kind: SubqueryKind::Scalar,
        left_li: 0..0,
        elem_ty: SqlType::Unknown,
      }))?;
      let s_sub = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Numeric))?;
      let t_k = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
      let p_start = u32::try_from(plan.project_item_li.len())?;
      for expr in [t_k, s_sub] {
        plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
      }
      let p_end = u32::try_from(plan.project_item_li.len())?;
      plan.root = plan.push_node(PlanNode::Project {
        input: o_scan,
        item_li: p_start..p_end,
      })?;
      plan.output_li = vec![
        OutputCol {
          name_id: 0,
          sql_type: SqlType::Int8,
          type_mod: -1,
          elem_type: None,
          enum_type_oid: None,
          nullable: true,
          hidden: false,
        },
        OutputCol {
          name_id: 0,
          sql_type: SqlType::Numeric,
          type_mod: -1,
          elem_type: None,
          enum_type_oid: None,
          nullable: true,
          hidden: false,
        },
      ];

      let _ = OptimizerPipeline::optimize_logical(&mut plan, EvalPolicy::PG);
      assert!(
        plan
          .slot_li
          .iter()
          .any(|slot| matches!(slot, Slot::Subquery(_))),
        "case {case}: overflow-prone inner scalar agg must not eagerly decorrelate"
      );

      let inner_rows = if case == 2 {
        vec![
          vec![int(1), int(10), int(0)],
          vec![int(999), int(i64::MIN), int(0)],
        ]
      } else {
        vec![
          vec![int(1), int(10), int(20)],
          vec![int(999), int(i64::MAX), int(1)],
        ]
      };
      let leaf = Rc::new(RefCell::new(TestLeaf {
        outer: TableSpec {
          schema: vec![SqlType::Int8],
          rows: vec![vec![int(1)]],
          batch_size: 2,
          scan_cnt: Rc::new(Cell::new(0)),
        },
        inner: TableSpec {
          schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
          rows: inner_rows,
          batch_size: 2,
          scan_cnt: Rc::new(Cell::new(0)),
        },
      }));
      let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
      let rows = drain_exec(&mut exec).await?;
      let expected_sum = match case {
        0 => 30_i64,
        1 => 10_i64,
        _ => -10_i64,
      };
      assert_eq!(
        rows,
        vec![vec![
          int(1),
          OwnedDatum::Numeric(SqlDecimal::from(expected_sum))
        ]],
        "case {case}: unmatched overflowing group must not trigger overflow"
      );
    }
    Ok(())
  })
}
