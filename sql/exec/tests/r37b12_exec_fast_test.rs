#![recursion_limit = "256"]

//! End-to-end executor tests for `r37b12`:
//! - `ProjectExec` general columnar expression tree (dense + sparse + mixed fallback)
//! - `FilterExec` mixed-scale decimal (`q17`), `Date`, and `Text` filters + sparse fallback
//! - `AggregateExec` single-integer/date hash aggregate fast path (`q18`-style)

use std::{cell::RefCell, env, error, fs, path::PathBuf, process, rc::Rc};

use anydb_base::{OwnedDatum, SqlDecimal, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, BoundScalar, DataRow, EvalScratch, ExecContext, FilterExec, HashJoinExec,
  HioSpillDevice, JoinKind, PhysExec, Predicate, ProjectExec, ScalarExpr, SlotValue, SpillManager,
  ValuesExec,
};
use anydb_expr::{BinaryOp, ExprNode, FuncId};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{AggFunc, ExprTy, PlanIr, Slot};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::Runtime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn dec(coef: i128, scale: i16) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::small(coef, scale))
}

fn values(ty_li: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty_li, row_li)))
}

async fn collect_rows(
  exec: &mut PhysExec<ScopedMemKvStore>,
) -> Result<Vec<DataRow>, anydb_exec::Error> {
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

fn make_bound(
  plan: &Rc<PlanIr>,
  expr: anydb_expr::ExprId,
  param_li: Vec<OwnedDatum>,
) -> ScalarExpr {
  let plan_ref = PlanIr::as_ref(plan);
  let scratch = Rc::new(RefCell::new(EvalScratch::new(&plan_ref)));
  ScalarExpr::Bound(Box::new(BoundScalar {
    plan: Rc::clone(plan),
    expr,
    slot: Rc::new(SlotValue {
      param_li,
      scratch: Some(scratch),
      ..SlotValue::default()
    }),
  }))
}

struct TempSpillDir(PathBuf);

impl TempSpillDir {
  fn new(label: &str) -> Self {
    let dir = env::temp_dir().join(format!("anydb-r37b12-{label}-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).ok();
    Self(dir)
  }
}

impl Drop for TempSpillDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn project_q9_nested_decimal_and_extract_year_dense_and_sparse() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut plan = PlanIr::default();
    let price = plan.push_expr(ExprNode::Column(0), ty(SqlType::Numeric))?;
    let discount = plan.push_expr(ExprNode::Column(1), ty(SqlType::Numeric))?;
    let cost = plan.push_expr(ExprNode::Column(2), ty(SqlType::Numeric))?;
    let qty = plan.push_expr(ExprNode::Column(3), ty(SqlType::Numeric))?;
    let o_date = plan.push_expr(ExprNode::Column(4), ty(SqlType::Date))?;
    let one = plan.push_expr(ExprNode::Int4(1), ty(SqlType::Int4))?;
    let one_minus_d = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Sub,
        left: one,
        right: discount,
      },
      ty(SqlType::Numeric),
    )?;
    let gross = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Mul,
        left: price,
        right: one_minus_d,
      },
      ty(SqlType::Numeric),
    )?;
    let base_cost = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Mul,
        left: cost,
        right: qty,
      },
      ty(SqlType::Numeric),
    )?;
    let amount = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Sub,
        left: gross,
        right: base_cost,
      },
      ty(SqlType::Numeric),
    )?;
    let year_lit = plan.push_expr(ExprNode::Text("year"), ty(SqlType::Text))?;
    let a0 = plan.push_expr_arg(year_lit)?;
    let a1 = plan.push_expr_arg(o_date)?;
    let arg_range = a0..(a1 + 1);
    let o_year = plan.push_expr(
      ExprNode::FuncCall {
        id: FuncId::Extract,
        arg_li: arg_range,
      },
      ty(SqlType::Numeric),
    )?;
    let slot0 = plan.push_slot(Slot::Param(0))?;
    let p_date = plan.push_expr(ExprNode::Param(slot0), ty(SqlType::Date))?;
    let keep_pred = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Ge,
        left: o_date,
        right: p_date,
      },
      ty(SqlType::Bool),
    )?;
    let plan = Rc::new(plan);

    let in_ty = vec![
      SqlType::Numeric,
      SqlType::Numeric,
      SqlType::Numeric,
      SqlType::Numeric,
      SqlType::Date,
      SqlType::Text,
    ];
    let rows = vec![
      vec![
        dec(10000, 2),          // 100.00
        dec(5, 2),              // 0.05
        dec(2000, 2),           // 20.00
        dec(200, 2),            // 2.00
        OwnedDatum::Date(9131), // 1995-01-01
        OwnedDatum::Text("keep-old".into()),
      ],
      vec![
        dec(50000, 2),           // 500.00
        dec(10, 2),              // 0.10
        dec(1000, 2),            // 10.00
        dec(300, 2),             // 3.00
        OwnedDatum::Date(10227), // 1998-01-01
        OwnedDatum::Text("keep-new".into()),
      ],
      vec![
        OwnedDatum::Null,
        dec(5, 2),
        dec(100, 2),
        dec(100, 2),
        OwnedDatum::Date(10957), // 2000-01-01
        OwnedDatum::Text("null-amt".into()),
      ],
    ];

    // Sparse pipeline: FilterExec (Date >= 1998-01-01) -> ProjectExec (amount, o_year, col5)
    let filter = Box::new(PhysExec::Filter(FilterExec::new(
      values(in_ty.clone(), rows.clone()),
      Predicate::Bound(make_bound(&plan, keep_pred, vec![OwnedDatum::Date(10227)])),
      in_ty,
    )));
    let mut proj = PhysExec::Project(ProjectExec::new(
      filter,
      vec![
        make_bound(&plan, amount, Vec::new()),
        make_bound(&plan, o_year, Vec::new()),
        ScalarExpr::Col(5),
      ],
      vec![SqlType::Numeric, SqlType::Numeric, SqlType::Text],
    ));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let chunk = proj.next_chunk(&mut ctx).await?.ok_or("missing chunk")?;
    assert!(
      chunk.decimal128_lane(0).is_some(),
      "q9 amount must stay in native Decimal128 lane"
    );
    assert!(
      chunk.decimal64_lane(1).is_some(),
      "EXTRACT(YEAR) must stay in native Decimal64 lane"
    );
    let out: Vec<DataRow> = chunk.row_iter().collect();
    assert_eq!(out.len(), 2);
    // 500.00 * 0.90 - 10.00 * 3.00 = 450.00 - 30.00 = 420.0000
    assert_eq!(out[0][0], dec(4200000, 4));
    assert_eq!(out[0][1], dec(1998, 0));
    assert_eq!(out[0][2], OwnedDatum::Text("keep-new".into()));
    assert_eq!(out[1][0], OwnedDatum::Null);
    assert_eq!(out[1][1], dec(2000, 0));
    assert_eq!(out[1][2], OwnedDatum::Text("null-amt".into()));
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn filter_q17_mixed_scale_decimal_and_text_date() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut plan = PlanIr::default();
    let l_qty = plan.push_expr(ExprNode::Column(0), ty(SqlType::Numeric))?;
    let avg_qty = plan.push_expr(ExprNode::Column(1), ty(SqlType::Numeric))?;
    let slot0 = plan.push_slot(Slot::Param(0))?;
    let factor = plan.push_expr(ExprNode::Param(slot0), ty(SqlType::Numeric))?;
    let rhs = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Mul,
        left: factor,
        right: avg_qty,
      },
      ty(SqlType::Numeric),
    )?;
    let cmp_qty = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Lt,
        left: l_qty,
        right: rhs,
      },
      ty(SqlType::Bool),
    )?;
    let mode_col = plan.push_expr(ExprNode::Column(2), ty(SqlType::Text))?;
    let mail = plan.push_expr(ExprNode::Text("MAIL"), ty(SqlType::Text))?;
    let eq_mode = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: mode_col,
        right: mail,
      },
      ty(SqlType::Bool),
    )?;
    let pred_id = plan.push_expr(ExprNode::And(cmp_qty, eq_mode), ty(SqlType::Bool))?;
    let plan = Rc::new(plan);

    let in_ty = vec![SqlType::Numeric, SqlType::Numeric, SqlType::Text];
    let rows = vec![
      vec![
        dec(100, 2),
        dec(100_000_000_000_000_000, 16), // 10.0 * 10^16 -> 1.0e17 = 10.0 (scale 16)
        OwnedDatum::Text("MAIL".into()),
      ],
      vec![
        dec(200, 2),
        dec(100_000_000_000_000_000, 16), // equal -> false
        OwnedDatum::Text("MAIL".into()),
      ],
      vec![
        dec(100, 2),
        dec(100_000_000_000_000_000, 16), // wrong mode
        OwnedDatum::Text("SHIP".into()),
      ],
      vec![
        dec(900, 2),
        dec(500_000_000_000_000_000, 16), // 9 < 10 -> true
        OwnedDatum::Text("MAIL".into()),
      ],
      vec![
        OwnedDatum::Null,
        dec(500_000_000_000_000_000, 16),
        OwnedDatum::Text("MAIL".into()),
      ],
    ];

    let mut filter = PhysExec::Filter(FilterExec::new(
      values(in_ty.clone(), rows),
      Predicate::Bound(make_bound(&plan, pred_id, vec![dec(2, 1)])),
      in_ty,
    ));
    let out = collect_rows(&mut filter).await?;
    assert_eq!(out.len(), 2);
    assert_eq!(out[0][0], dec(100, 2));
    assert_eq!(out[1][0], dec(900, 2));
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn int_fast_agg_i64_i32_date_nulls_sparse_and_spill() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let in_ty = vec![SqlType::Int8, SqlType::Numeric, SqlType::Int4];
    let rows = vec![
      vec![OwnedDatum::Int8(10), dec(150, 2), OwnedDatum::Int4(1)],
      vec![OwnedDatum::Int8(10), dec(250, 2), OwnedDatum::Null],
      vec![OwnedDatum::Int8(20), dec(500, 2), OwnedDatum::Int4(4)],
      vec![OwnedDatum::Null, dec(100, 2), OwnedDatum::Int4(7)],
      vec![OwnedDatum::Null, OwnedDatum::Null, OwnedDatum::Int4(3)],
      vec![OwnedDatum::Int8(5), dec(999, 2), OwnedDatum::Int4(2)],
    ];
    let out_ty = vec![
      SqlType::Int8,
      SqlType::Numeric,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Numeric,
    ];
    let agg_li = vec![
      AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
      AggSpec::count_star(),
      AggSpec::new(AggFunc::Count, Some(ScalarExpr::Col(2))),
      AggSpec::new(AggFunc::Avg, Some(ScalarExpr::Col(1))),
    ];

    // Sparse input via FilterExec (key != 5) into AggregateExec
    let filter = Box::new(PhysExec::Filter(FilterExec::new(
      values(in_ty.clone(), rows.clone()),
      Predicate::Or(vec![
        Predicate::IsNull(ScalarExpr::Col(0)),
        Predicate::Ne(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int8(5))),
      ]),
      in_ty.clone(),
    )));
    let mut agg = PhysExec::Aggregate(Box::new(AggregateExec::new(
      filter,
      vec![0],
      Vec::new(),
      agg_li.clone(),
      out_ty.clone(),
    )));
    let mut out = collect_rows(&mut agg).await?;
    out.sort_by_key(|r| match r[0] {
      OwnedDatum::Int8(v) => Some(v),
      _ => None,
    });
    assert_eq!(out.len(), 3);
    // NULL group
    assert_eq!(out[0][0], OwnedDatum::Null);
    assert_eq!(out[0][1], dec(100, 2));
    assert_eq!(out[0][2], OwnedDatum::Int8(2));
    assert_eq!(out[0][3], OwnedDatum::Int8(2));
    // key 10
    assert_eq!(out[1][0], OwnedDatum::Int8(10));
    assert_eq!(out[1][1], dec(400, 2));
    assert_eq!(out[1][2], OwnedDatum::Int8(2));
    assert_eq!(out[1][3], OwnedDatum::Int8(1));
    assert_eq!(out[1][4], dec(20_000_000_000_000_000, 16));
    // key 20
    assert_eq!(out[2][0], OwnedDatum::Int8(20));
    assert_eq!(out[2][1], dec(500, 2));
    assert_eq!(out[2][2], OwnedDatum::Int8(1));
    assert_eq!(out[2][3], OwnedDatum::Int8(1));

    // Tight work_mem forces IntFoldOutcome::SpillFrom -> Grace spill handoff
    let dir = TempSpillDir::new("agg-spill");
    let mut spilled_rows = Vec::new();
    for i in 0..64_i64 {
      spilled_rows.push(vec![
        OwnedDatum::Int8(i % 16),
        dec(100, 2),
        OwnedDatum::Int4(1),
      ]);
    }
    let mut spilled = PhysExec::Aggregate(Box::new(
      AggregateExec::new(
        values(in_ty, spilled_rows),
        vec![0],
        Vec::new(),
        agg_li,
        out_ty,
      )
      .with_work_mem(1)
      .with_spill(SpillManager::new(HioSpillDevice::new(dir.0.clone()), 1)),
    ));
    let spilled_out = collect_rows(&mut spilled).await?;
    assert_eq!(spilled_out.len(), 16);
    for r in spilled_out {
      assert_eq!(r[1], dec(400, 2));
      assert_eq!(r[2], OwnedDatum::Int8(4));
      assert_eq!(r[3], OwnedDatum::Int8(4));
    }

    // Date key + Int4 sum
    let dt_ty = vec![SqlType::Date, SqlType::Int4];
    let dt_rows = vec![
      vec![OwnedDatum::Date(10000), OwnedDatum::Int4(3)],
      vec![OwnedDatum::Date(10000), OwnedDatum::Int4(7)],
      vec![OwnedDatum::Date(10001), OwnedDatum::Int4(5)],
    ];
    let mut dt_agg = PhysExec::Aggregate(Box::new(AggregateExec::new(
      values(dt_ty, dt_rows),
      vec![0],
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1)))],
      vec![SqlType::Date, SqlType::Int8],
    )));
    let mut dt_out = collect_rows(&mut dt_agg).await?;
    dt_out.sort_by_key(|r| match r[0] {
      OwnedDatum::Date(d) => d,
      _ => i32::MIN,
    });
    assert_eq!(dt_out.len(), 2);
    assert_eq!(
      dt_out[0],
      vec![OwnedDatum::Date(10000), OwnedDatum::Int8(10)]
    );
    assert_eq!(
      dt_out[1],
      vec![OwnedDatum::Date(10001), OwnedDatum::Int8(5)]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn gv6_99_residual_mapped_view_hash_join_over_decimal_date_text_and_bool() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // Probe: [join_k, dec, date, text, flag]; Build: [join_k, dec, date, flag].
    // Combined join columns:
    //   0: probe.k, 1: probe.dec, 2: probe.date, 3: probe.text, 4: probe.flag,
    //   5: build.k, 6: build.dec, 7: build.date, 8: build.flag
    // Combined non-contiguous residual columns trigger `ResidualMappedView` and
    // require forwarding `physical_row`, `decimal64_lane`, `date_lane`, `text_lane`, `bool_at`.
    let probe_ty = vec![
      SqlType::Int4,
      SqlType::Numeric,
      SqlType::Date,
      SqlType::Text,
      SqlType::Bool,
    ];
    let build_ty = vec![
      SqlType::Int4,
      SqlType::Numeric,
      SqlType::Date,
      SqlType::Bool,
    ];
    let out_ty = vec![
      SqlType::Int4,
      SqlType::Numeric,
      SqlType::Date,
      SqlType::Text,
      SqlType::Bool,
      SqlType::Int4,
      SqlType::Numeric,
      SqlType::Date,
      SqlType::Bool,
    ];
    let probe_rows = vec![
      vec![
        OwnedDatum::Int4(1),
        dec(150, 2),
        OwnedDatum::Date(20_000),
        OwnedDatum::Text("ok".into()),
        OwnedDatum::Bool(true),
      ],
      vec![
        OwnedDatum::Int4(1),
        dec(50, 2),
        OwnedDatum::Date(20_000),
        OwnedDatum::Text("ok".into()),
        OwnedDatum::Bool(true),
      ],
      vec![
        OwnedDatum::Int4(1),
        dec(200, 2),
        OwnedDatum::Date(19_999),
        OwnedDatum::Text("ok".into()),
        OwnedDatum::Bool(true),
      ],
      vec![
        OwnedDatum::Int4(1),
        dec(200, 2),
        OwnedDatum::Date(20_005),
        OwnedDatum::Text("ok".into()),
        OwnedDatum::Bool(false),
      ],
      vec![
        OwnedDatum::Int4(1),
        dec(200, 2),
        OwnedDatum::Date(20_005),
        OwnedDatum::Text("no".into()),
        OwnedDatum::Bool(true),
      ],
    ];
    let build_rows = vec![vec![
      OwnedDatum::Int4(1),
      dec(100, 2),
      OwnedDatum::Date(20_000),
      OwnedDatum::Bool(true),
    ]];

    let residual = Predicate::And(vec![
      Predicate::Gt(ScalarExpr::Col(1), ScalarExpr::Col(6)),
      Predicate::Ge(ScalarExpr::Col(2), ScalarExpr::Col(7)),
      Predicate::Eq(
        ScalarExpr::Col(3),
        ScalarExpr::Const(OwnedDatum::Text("ok".into())),
      ),
      Predicate::Eq(ScalarExpr::Col(4), ScalarExpr::Col(8)),
    ]);

    let mut join = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        values(build_ty, build_rows),
        values(probe_ty, probe_rows),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Inner,
        out_ty,
      )
      .with_residual(residual),
    ));

    let out = collect_rows(&mut join).await?;
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], dec(150, 2));
    assert_eq!(out[0][2], OwnedDatum::Date(20_000));
    assert_eq!(out[0][3], OwnedDatum::Text("ok".into()));
    assert_eq!(out[0][4], OwnedDatum::Bool(true));
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
