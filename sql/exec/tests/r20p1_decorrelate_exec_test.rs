#![recursion_limit = "256"]

//! r20p1: end-to-end execution regressions for logical subquery decorrelation
//! (`SemiJoin`, `AntiSemiJoin`, nested depth >= 2, multi-table outer joins,
//! NULL three-valued logic, and empty-group `COUNT(*) -> COALESCE(cnt, 0)`).

use core::error::Error;
use std::{cell::RefCell, rc::Rc};

use anydb_base::{ColId, OwnedDatum, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  DataRow, ExecContext, LeafBuilder, PhysExec, Result as ExecResult, compile_rc_as,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, OuterRef, PlanId, PlanIr, PlanNode, PlanRef,
  ProjectItem, ScanNode, Slot, SubqueryKind, SubqueryRef, opt::OptimizerPipeline,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::JoinKind;
use hio::MockRuntime;
use ihash::{HashMap, HashMapExt};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type TableData = (Vec<SqlType>, Vec<DataRow>);

struct MemLeaf {
  tables: HashMap<PlanId, TableData>,
}

impl LeafBuilder<ScopedMemKvStore> for MemLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    let Some((schema, rows)) = self.tables.get(&id).cloned() else {
      return Ok(None);
    };
    Ok(Some(Box::new(PhysExec::Values(
      anydb_exec::ValuesExec::new(schema, rows),
    ))))
  }
}

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn push_scan(
  plan: &mut PlanIr,
  table_id: u64,
  cols: u32,
  filter: Option<ExprId>,
) -> TestResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for c in 1..=cols {
    plan.col_ref_li.push(ColId::new(c));
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn push_outer(
  plan: &mut PlanIr,
  depth: u16,
  col_slot: u32,
  sql_type: SqlType,
) -> TestResult<ExprId> {
  let s = u32::try_from(plan.slot_li.len())?;
  plan
    .slot_li
    .push(Slot::OuterRef(OuterRef { depth, col_slot }));
  Ok(plan.push_expr(ExprNode::Param(s), ty(sql_type))?)
}

fn push_exists(plan: &mut PlanIr, sub: PlanId) -> TestResult<ExprId> {
  let s = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: sub,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }));
  Ok(plan.push_expr(ExprNode::Param(s), ty(SqlType::Bool))?)
}

fn push_scalar(plan: &mut PlanIr, sub: PlanId, sql_type: SqlType) -> TestResult<ExprId> {
  let s = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: sub,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }));
  Ok(plan.push_expr(ExprNode::Param(s), ty(sql_type))?)
}

async fn drain(exec: &mut PhysExec<ScopedMemKvStore>) -> ExecResult<Vec<DataRow>> {
  let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
    .with_work_mem(8 * 1024 * 1024);
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    for r in 0..chunk.row_len() {
      let mut row = DataRow::new();
      chunk.fill_row(r, &mut row);
      out.push(row);
    }
  }
  Ok(out)
}

#[test]
fn semi_and_anti_semi_respect_null_three_valued_logic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    for negated in [false, true] {
      let mut plan = PlanIr::new();
      let scan_a = push_scan(&mut plan, 1, 1, None)?;
      let b0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
      let a_ref = push_outer(&mut plan, 1, 0, SqlType::Int8)?;
      let eq = plan.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: b0,
          right: a_ref,
        },
        ty(SqlType::Bool),
      )?;
      let scan_b = push_scan(&mut plan, 2, 1, Some(eq))?;
      let exists = push_exists(&mut plan, scan_b)?;
      let pred = if negated {
        plan.push_expr(ExprNode::Not(exists), ty(SqlType::Bool))?
      } else {
        exists
      };
      let root = plan.push_node(PlanNode::Filter {
        input: scan_a,
        pred,
      })?;
      let mut plan = plan.with_root(root);

      assert!(OptimizerPipeline::decorrelate(&mut plan));
      let expected_kind = if negated {
        JoinKind::AntiSemi
      } else {
        JoinKind::Semi
      };
      assert!(matches!(plan.node(plan.root()), Some(PlanNode::Join(j)) if j.kind == expected_kind));

      let mut tables = HashMap::new();
      tables.insert(
        scan_a,
        (
          vec![SqlType::Int8],
          vec![
            vec![OwnedDatum::Int8(1)],
            vec![OwnedDatum::Int8(2)],
            vec![OwnedDatum::Null],
          ],
        ),
      );
      tables.insert(
        scan_b,
        (
          vec![SqlType::Int8],
          vec![vec![OwnedDatum::Int8(1)], vec![OwnedDatum::Null]],
        ),
      );
      let leaf = Rc::new(RefCell::new(MemLeaf { tables }));
      let mut exec = compile_rc_as::<PgDialect, NoSysView, _, _>(Rc::new(plan), leaf)?;
      let mut rows = drain(&mut exec).await?;
      rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
      if negated {
        assert_eq!(
          rows,
          vec![vec![OwnedDatum::Int8(2)], vec![OwnedDatum::Null]]
        );
      } else {
        assert_eq!(rows, vec![vec![OwnedDatum::Int8(1)]]);
      }
    }
    Ok(())
  }))
}

#[test]
fn nested_depth_two_and_empty_group_count_execute_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Nested EXISTS depth 2: a WHERE EXISTS (b WHERE b.a=a.id AND EXISTS (c WHERE c.b=b.id AND c.v <> b.v))
    let mut plan = PlanIr::new();
    let scan_a = push_scan(&mut plan, 1, 1, None)?;
    let c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let c1 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
    let b_id_ref = push_outer(&mut plan, 1, 0, SqlType::Int8)?;
    let b_val_ref = push_outer(&mut plan, 1, 1, SqlType::Int8)?;
    let c_eq = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: c0,
        right: b_id_ref,
      },
      ty(SqlType::Bool),
    )?;
    let c_ne = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Ne,
        left: c1,
        right: b_val_ref,
      },
      ty(SqlType::Bool),
    )?;
    let c_pred = plan.push_expr(ExprNode::And(c_eq, c_ne), ty(SqlType::Bool))?;
    let scan_c = push_scan(&mut plan, 3, 2, Some(c_pred))?;
    let ex_c = push_exists(&mut plan, scan_c)?;

    let scan_b = push_scan(&mut plan, 2, 3, None)?;
    let b_a = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int8))?;
    let a_ref = push_outer(&mut plan, 1, 0, SqlType::Int8)?;
    let b_eq = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: b_a,
        right: a_ref,
      },
      ty(SqlType::Bool),
    )?;
    let b_pred = plan.push_expr(ExprNode::And(b_eq, ex_c), ty(SqlType::Bool))?;
    let f_b = plan.push_node(PlanNode::Filter {
      input: scan_b,
      pred: b_pred,
    })?;
    let ex_b = push_exists(&mut plan, f_b)?;
    let root = plan.push_node(PlanNode::Filter {
      input: scan_a,
      pred: ex_b,
    })?;
    let mut plan = plan.with_root(root);

    assert!(OptimizerPipeline::decorrelate(&mut plan));
    let mut tables = HashMap::new();
    tables.insert(
      scan_a,
      (
        vec![SqlType::Int8],
        vec![
          vec![OwnedDatum::Int8(1)],
          vec![OwnedDatum::Int8(2)],
          vec![OwnedDatum::Int8(3)],
        ],
      ),
    );
    tables.insert(
      scan_b,
      (
        vec![SqlType::Int8; 3],
        vec![
          vec![
            OwnedDatum::Int8(10),
            OwnedDatum::Int8(100),
            OwnedDatum::Int8(1),
          ],
          vec![
            OwnedDatum::Int8(20),
            OwnedDatum::Int8(200),
            OwnedDatum::Int8(2),
          ],
        ],
      ),
    );
    tables.insert(
      scan_c,
      (
        vec![SqlType::Int8; 2],
        vec![
          vec![OwnedDatum::Int8(10), OwnedDatum::Int8(101)], // <> 100 -> matches a=1
          vec![OwnedDatum::Int8(20), OwnedDatum::Int8(200)], // == 200 -> no match
          vec![OwnedDatum::Int8(20), OwnedDatum::Null],      // NULL -> UNKNOWN
        ],
      ),
    );
    let leaf = Rc::new(RefCell::new(MemLeaf { tables }));
    let mut exec = compile_rc_as::<PgDialect, NoSysView, _, _>(Rc::new(plan), leaf)?;
    let rows = drain(&mut exec).await?;
    assert_eq!(rows, vec![vec![OwnedDatum::Int8(1)]]);

    // Scalar COUNT(*) -> LeftOuterJoin + COALESCE(cnt, 0)
    let mut cplan = PlanIr::new();
    let sa = push_scan(&mut cplan, 1, 1, None)?;
    let bk = cplan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let ar = push_outer(&mut cplan, 1, 0, SqlType::Int8)?;
    let ceq = cplan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: bk,
        right: ar,
      },
      ty(SqlType::Bool),
    )?;
    let sb = push_scan(&mut cplan, 2, 1, Some(ceq))?;
    let aidx = cplan.push_agg_item(AggItem {
      func: AggFunc::Count,
      arg: None,
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    })?;
    let aref = cplan.push_agg_ref(aidx)?;
    let agg = cplan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: sb,
      group_li: 0..0,
      agg_li: aref..aref + 1,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    let aslot = u32::try_from(cplan.slot_li.len())?;
    cplan.slot_li.push(Slot::Aggregate(aidx));
    let aexpr = cplan.push_expr(ExprNode::Param(aslot), ty(SqlType::Int8))?;
    let pi = cplan.push_project_item(ProjectItem {
      expr: aexpr,
      name_id: 0,
    })?;
    let sproj = cplan.push_node(PlanNode::Project {
      input: agg,
      item_li: pi..pi + 1,
    })?;
    let sc = push_scalar(&mut cplan, sproj, SqlType::Int8)?;
    let col0 = cplan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let p0 = cplan.push_project_item(ProjectItem {
      expr: col0,
      name_id: 0,
    })?;
    let p1 = cplan.push_project_item(ProjectItem {
      expr: sc,
      name_id: 0,
    })?;
    let croot = cplan.push_node(PlanNode::Project {
      input: sa,
      item_li: p0..p1 + 1,
    })?;
    let mut cplan = cplan.with_root(croot);
    assert!(OptimizerPipeline::decorrelate(&mut cplan));

    let mut ctables = HashMap::new();
    ctables.insert(
      sa,
      (
        vec![SqlType::Int8],
        vec![
          vec![OwnedDatum::Int8(1)],
          vec![OwnedDatum::Int8(2)],
          vec![OwnedDatum::Null],
        ],
      ),
    );
    ctables.insert(
      sb,
      (
        vec![SqlType::Int8],
        vec![
          vec![OwnedDatum::Int8(1)],
          vec![OwnedDatum::Int8(1)],
          vec![OwnedDatum::Null],
        ],
      ),
    );
    let cleaf = Rc::new(RefCell::new(MemLeaf { tables: ctables }));
    let mut cexec = compile_rc_as::<PgDialect, NoSysView, _, _>(Rc::new(cplan), cleaf)?;
    let mut crows = drain(&mut cexec).await?;
    crows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(
      crows,
      vec![
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(2)],
        vec![OwnedDatum::Int8(2), OwnedDatum::Int8(0)],
        vec![OwnedDatum::Null, OwnedDatum::Int8(0)],
      ]
    );
    Ok(())
  }))
}

#[test]
fn multi_table_outer_join_exists_executes_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut plan = PlanIr::new();
    let sa = push_scan(&mut plan, 1, 1, None)?;
    let sb = push_scan(&mut plan, 2, 1, None)?;
    let jl = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let jr = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
    let jon = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: jl,
        right: jr,
      },
      ty(SqlType::Bool),
    )?;
    let jab = plan.push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Left,
      left: sa,
      right: sb,
      on: Some(jon),
    }))?;
    let c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let b_ref = push_outer(&mut plan, 1, 1, SqlType::Int8)?;
    let ceq = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: c0,
        right: b_ref,
      },
      ty(SqlType::Bool),
    )?;
    let sc = push_scan(&mut plan, 3, 1, Some(ceq))?;
    let ex = push_exists(&mut plan, sc)?;
    let root = plan.push_node(PlanNode::Filter {
      input: jab,
      pred: ex,
    })?;
    let mut plan = plan.with_root(root);

    assert!(OptimizerPipeline::decorrelate(&mut plan));
    let mut tables = HashMap::new();
    tables.insert(
      sa,
      (
        vec![SqlType::Int8],
        vec![vec![OwnedDatum::Int8(1)], vec![OwnedDatum::Int8(2)]],
      ),
    );
    tables.insert(sb, (vec![SqlType::Int8], vec![vec![OwnedDatum::Int8(1)]]));
    tables.insert(
      sc,
      (
        vec![SqlType::Int8],
        vec![vec![OwnedDatum::Int8(1)], vec![OwnedDatum::Null]],
      ),
    );
    let leaf = Rc::new(RefCell::new(MemLeaf { tables }));
    let mut exec = compile_rc_as::<PgDialect, NoSysView, _, _>(Rc::new(plan), leaf)?;
    let rows = drain(&mut exec).await?;
    assert_eq!(rows, vec![vec![OwnedDatum::Int8(1), OwnedDatum::Int8(1)]]);
    Ok(())
  }))
}
