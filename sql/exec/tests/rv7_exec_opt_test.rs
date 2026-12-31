#![recursion_limit = "256"]

//! RV7_01..07 ground-truth regression tests for SQL executor optimizations.

use core::error::Error;
use std::{
  cell::RefCell,
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{ColId, OwnedDatum, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, DistinctExec, ExecContext, HioSpillDevice, LeafBuilder,
  PhysExec, Result as ExecResult, ScalarExpr, SortKeySpec, SortedExec, SpillManager, ValuesExec,
  WindowExec, WindowFuncSpec, WindowSpec, cmp_datum, compile_rc_as, datum_text,
  parallel::{PARALLEL_QUEUE_CAP, ParallelEndpoint, spawn_worker},
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  AggFunc, ExprTy, OuterRef, PlanId, PlanIr, PlanNode, PlanRef, ScanNode, Slot, SubqueryKind,
  SubqueryRef,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use hio::{MockRuntime, Runtime};
use ihash::{HashMap, HashMapExt};

type TestResult = Result<(), Box<dyn Error>>;
type TestCtx = ExecContext<PgDialect, NoSysView, ScopedMemKvStore>;

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Result<Self, Box<dyn Error>> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!("anydb-rv7-{tag}-{}-{nanos}", process::id()));
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }

  fn spill(&self, work_mem: usize) -> SpillManager<HioSpillDevice> {
    SpillManager::new(HioSpillDevice::new(&self.0), work_mem)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn value_exec(schema: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(schema, row_li)))
}

async fn collect_rows(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut TestCtx,
) -> ExecResult<Vec<DataRow>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    for r in 0..chunk.row_len() {
      if let Some(row) = chunk.row(r) {
        out.push(row);
      }
    }
  }
  Ok(out)
}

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
    Ok(Some(value_exec(schema, rows)))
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
) -> Result<PlanId, Box<dyn Error>> {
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

#[test]
fn rv7_01_correlated_exists_generic_10k_distinct_and_duplicate_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Inner schema: (k: Int8, p1: Int8, p2: Int8).
    // Outer schema: (k: Int8, target: Int8).
    // Residual: inner.p1 <> outer.target AND inner.p2 > 0 (forces ExistsGeneric).
    let mut plan = PlanIr::new();
    let scan_outer = push_scan(&mut plan, 1, 2, None)?;
    let b_k = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let b_p1 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
    let b_p2 = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int8))?;

    let s_k = u32::try_from(plan.slot_li.len())?;
    plan.slot_li.push(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 0,
    }));
    let outer_k = plan.push_expr(ExprNode::Param(s_k), ty(SqlType::Int8))?;

    let s_t = u32::try_from(plan.slot_li.len())?;
    plan.slot_li.push(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 1,
    }));
    let outer_t = plan.push_expr(ExprNode::Param(s_t), ty(SqlType::Int8))?;

    let eq_k = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: b_k,
        right: outer_k,
      },
      ty(SqlType::Bool),
    )?;
    // Composite expression `(p1 + p2) <> outer_t` forces `ExistsGeneric` fallback.
    let sum_p = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Add,
        left: b_p1,
        right: b_p2,
      },
      ty(SqlType::Int8),
    )?;
    let ne_sum = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Ne,
        left: sum_p,
        right: outer_t,
      },
      ty(SqlType::Bool),
    )?;
    let full_pred = plan.push_expr(ExprNode::And(eq_k, ne_sum), ty(SqlType::Bool))?;
    let scan_inner = push_scan(&mut plan, 2, 3, None)?;
    let filter_inner = plan.push_node(PlanNode::Filter {
      input: scan_inner,
      pred: full_pred,
    })?;

    let s_sub = u32::try_from(plan.slot_li.len())?;
    plan.slot_li.push(Slot::Subquery(SubqueryRef {
      plan: filter_inner,
      kind: SubqueryKind::Exists,
      left_li: 0..0,
      elem_ty: SqlType::Unknown,
    }));
    let exists_expr = plan.push_expr(ExprNode::Param(s_sub), ty(SqlType::Bool))?;
    let root = plan.push_node(PlanNode::Filter {
      input: scan_outer,
      pred: exists_expr,
    })?;
    let plan = plan.with_root(root);

    // Build 10,000 distinct payload rows on correlation key 1, plus 10,000
    // all-duplicate payload rows on correlation key 2 (`p1 + p2 == 47`).
    let mut inner_rows = Vec::with_capacity(20_005);
    for i in 0..10_000_i64 {
      inner_rows.push(vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(i),
        OwnedDatum::Int8(i + 1),
      ]);
    }
    for _ in 0..10_000 {
      inner_rows.push(vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(42),
        OwnedDatum::Int8(5),
      ]);
    }
    // Key 3 has only `0 + 1 == 1`, and key 4 has `NULL + 1 == NULL` (`UNKNOWN`).
    inner_rows.push(vec![
      OwnedDatum::Int8(3),
      OwnedDatum::Int8(0),
      OwnedDatum::Int8(1),
    ]);
    inner_rows.push(vec![
      OwnedDatum::Int8(4),
      OwnedDatum::Null,
      OwnedDatum::Int8(1),
    ]);

    let outer_rows = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(7)], // matches (many p1+p2 != 7)
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(47)], // rejected (only p1+p2 == 47)
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(48)], // matches (47 != 48)
      vec![OwnedDatum::Int8(3), OwnedDatum::Int8(1)], // rejected (0 + 1 == 1)
      vec![OwnedDatum::Int8(4), OwnedDatum::Int8(1)], // rejected (NULL + 1 is UNKNOWN)
      vec![OwnedDatum::Int8(5), OwnedDatum::Int8(1)], // rejected (no key 5)
    ];

    let mut tables = HashMap::new();
    tables.insert(scan_outer, (vec![SqlType::Int8, SqlType::Int8], outer_rows));
    tables.insert(
      scan_inner,
      (
        vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
        inner_rows,
      ),
    );
    let leaf = Rc::new(RefCell::new(MemLeaf { tables }));
    let mut exec = compile_rc_as::<PgDialect, NoSysView, _, _>(Rc::new(plan), leaf)?;
    let mut ctx = TestCtx::new(TimeoutBudget::empty()).with_work_mem(64 * 1024 * 1024);
    let got = collect_rows(&mut exec, &mut ctx).await?;
    assert_eq!(
      got,
      vec![
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(7)],
        vec![OwnedDatum::Int8(2), OwnedDatum::Int8(48)],
      ]
    );
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rv7_02_parallel_agg_4_workers_20k_rows_matches_local() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let row_cnt = 20_000_usize;
    let group_cnt = 500_i64;
    let make_exec = || {
      let rows: Vec<DataRow> = (0..row_cnt)
        .map(|idx| {
          let g = (idx as i64) % group_cnt;
          vec![
            OwnedDatum::Int8(g),
            OwnedDatum::Text(format!("g{g}").into()),
            OwnedDatum::Int8((idx as i64) % 97),
          ]
        })
        .collect();
      PhysExec::Aggregate(Box::new(AggregateExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Text, SqlType::Int8], rows),
        vec![0, 1],
        Vec::new(),
        vec![
          AggSpec::count_star(),
          AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(2))),
          AggSpec::new(AggFunc::Min, Some(ScalarExpr::Col(2))),
          AggSpec::new(AggFunc::Max, Some(ScalarExpr::Col(2))),
        ],
        vec![
          SqlType::Int8,
          SqlType::Text,
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
        ],
      )))
    };

    let mut local_exec = make_exec();
    let mut local_ctx = TestCtx::new_in(TimeoutBudget::empty());
    let mut local_rows = collect_rows(&mut local_exec, &mut local_ctx).await?;

    let mut endpoints = ParallelEndpoint::build(4, PARALLEL_QUEUE_CAP);
    let first = endpoints.pop().ok_or("missing first endpoint")?;
    let (client0, worker0) = first.split();
    spawn_worker(worker0);
    let mut _clients = Vec::new();
    for ep in endpoints {
      let (client, worker) = ep.split();
      spawn_worker(worker);
      _clients.push(client);
    }
    let mut par_exec = make_exec();
    let mut par_ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(Rc::new(client0));
    let mut par_rows = collect_rows(&mut par_exec, &mut par_ctx).await?;

    local_rows.sort_by_key(|r| datum_text(&r[0]));
    par_rows.sort_by_key(|r| datum_text(&r[0]));
    assert_eq!(par_rows.len(), group_cnt as usize);
    assert_eq!(par_rows, local_rows);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rv7_03_window_high_cardinality_and_sliding_agg_parity() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // 1. High-cardinality: 10,000 unique partitions.
    let hc_rows: Vec<DataRow> = (0..10_000_i64)
      .map(|i| vec![OwnedDatum::Int8(i), OwnedDatum::Int8(i * 2)])
      .collect();
    let mut hc_exec = PhysExec::Window(Box::new(WindowExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], hc_rows),
      vec![
        WindowSpec {
          partition_col_li: vec![0],
          order_key_li: vec![SortKeySpec::asc(1)],
          func: WindowFuncSpec::RowNumber,
          frame: None,
          filter: None,
        },
        WindowSpec {
          partition_col_li: vec![0],
          order_key_li: vec![SortKeySpec::asc(1)],
          func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
          frame: None,
          filter: None,
        },
      ],
      2,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )));
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty());
    let hc_out = collect_rows(&mut hc_exec, &mut ctx).await?;
    assert_eq!(hc_out.len(), 10_000);
    for row in &hc_out {
      let k = match row[0] {
        OwnedDatum::Int8(v) => v,
        _ => panic!("expected int8"),
      };
      assert_eq!(row[2], OwnedDatum::Int8(1));
      assert_eq!(row[3], OwnedDatum::Int8(k * 2));
    }

    // 2. Low-cardinality sliding Aggregate vs AggregateExpr parity.
    let mut lc_rows = Vec::with_capacity(1_600);
    for p in 0..16_i64 {
      for o in 0..100_i64 {
        lc_rows.push(vec![
          OwnedDatum::Int8(p),
          OwnedDatum::Int8(o),
          OwnedDatum::Int8(o + 1),
        ]);
      }
    }
    let mut lc_exec = PhysExec::Window(Box::new(WindowExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8, SqlType::Int8], lc_rows),
      vec![
        WindowSpec {
          partition_col_li: vec![0],
          order_key_li: vec![SortKeySpec::asc(1)],
          func: WindowFuncSpec::Aggregate(AggFunc::Sum, 2),
          frame: None,
          filter: None,
        },
        WindowSpec {
          partition_col_li: vec![0],
          order_key_li: vec![SortKeySpec::asc(1)],
          func: WindowFuncSpec::AggregateExpr(AggFunc::Sum, Some(ScalarExpr::Col(2))),
          frame: None,
          filter: None,
        },
        WindowSpec {
          partition_col_li: vec![0],
          order_key_li: vec![SortKeySpec::asc(1)],
          func: WindowFuncSpec::Aggregate(AggFunc::Max, 2),
          frame: None,
          filter: None,
        },
        WindowSpec {
          partition_col_li: vec![0],
          order_key_li: vec![SortKeySpec::asc(1)],
          func: WindowFuncSpec::AggregateExpr(AggFunc::Max, Some(ScalarExpr::Col(2))),
          frame: None,
          filter: None,
        },
      ],
      3,
      vec![
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
      ],
    )));
    let lc_out = collect_rows(&mut lc_exec, &mut ctx).await?;
    assert_eq!(lc_out.len(), 1_600);
    for row in &lc_out {
      assert_eq!(row[3], row[4]);
      assert_eq!(row[5], row[6]);
      let o = match row[1] {
        OwnedDatum::Int8(v) => v,
        _ => panic!("expected int8"),
      };
      let expected_sum = (o + 1) * (o + 2) / 2;
      assert_eq!(row[3], OwnedDatum::Int8(expected_sum));
      assert_eq!(row[5], OwnedDatum::Int8(o + 1));
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rv7_04_distinct_50k_high_duplicate_ratio_preserves_exact_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let rows: Vec<DataRow> = (0..50_000_i64)
      .map(|i| vec![OwnedDatum::Int8(i % 10), OwnedDatum::Int8(i)])
      .collect();
    let mut exec = PhysExec::Distinct(Box::new(DistinctExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], rows),
      vec![SqlType::Int8, SqlType::Int8],
      vec![0],
    )));
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty());
    let got = collect_rows(&mut exec, &mut ctx).await?;
    let expected: Vec<DataRow> = (0..10_i64)
      .map(|i| vec![OwnedDatum::Int8(i), OwnedDatum::Int8(i)])
      .collect();
    assert_eq!(got, expected);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rv7_05_sort_top_n_and_external_merge_match_ground_truth() -> TestResult {
  let dir = TempDir::new("sort-rv7")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // 1. Top-N LIMIT 500 over 20,000 Int8 rows (with NULLs and negatives).
    let int_rows: Vec<DataRow> = (0..20_000_i64)
      .map(|i| {
        let k = if i % 97 == 0 {
          OwnedDatum::Null
        } else {
          OwnedDatum::Int8((i * 7919) % 10_003 - 5_000)
        };
        vec![k, OwnedDatum::Int8(i)]
      })
      .collect();
    let mut expected_int = int_rows.clone();
    let spec_int = vec![
      SortKeySpec {
        col: 0,
        dir: SortDir::Asc,
        null_order: NullOrder::Last,
      },
      SortKeySpec {
        col: 1,
        dir: SortDir::Asc,
        null_order: NullOrder::Last,
      },
    ];
    expected_int.sort_by(|a, b| cmp_datum(&a[0], &b[0]).then_with(|| cmp_datum(&a[1], &b[1])));
    expected_int.truncate(500);

    let mut top_exec = PhysExec::Sort(Box::new(
      SortedExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Int8], int_rows.clone()),
        vec![SqlType::Int8, SqlType::Int8],
        spec_int.clone(),
      )
      .with_limit(500),
    ));
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty());
    let got_top = collect_rows(&mut top_exec, &mut ctx).await?;
    assert_eq!(got_top, expected_int);

    // 2. Float8 NaN / -NaN / -0.0 / +Inf ordering under Exact prefix.
    let float_rows = vec![
      vec![OwnedDatum::Float8(f64::NAN), OwnedDatum::Int8(1)],
      vec![OwnedDatum::Float8(-f64::NAN), OwnedDatum::Int8(2)],
      vec![OwnedDatum::Float8(f64::INFINITY), OwnedDatum::Int8(3)],
      vec![OwnedDatum::Float8(-0.0), OwnedDatum::Int8(4)],
      vec![OwnedDatum::Float8(0.0), OwnedDatum::Int8(5)],
      vec![OwnedDatum::Float8(f64::NEG_INFINITY), OwnedDatum::Int8(6)],
      vec![OwnedDatum::Null, OwnedDatum::Int8(7)],
    ];
    let mut float_exec = PhysExec::Sort(Box::new(
      SortedExec::new(
        value_exec(vec![SqlType::Float8, SqlType::Int8], float_rows),
        vec![SqlType::Float8, SqlType::Int8],
        vec![
          SortKeySpec {
            col: 0,
            dir: SortDir::Asc,
            null_order: NullOrder::Last,
          },
          SortKeySpec::asc(1),
        ],
      )
      .with_limit(7),
    ));
    let got_float = collect_rows(&mut float_exec, &mut ctx).await?;
    let order_ids: Vec<i64> = got_float
      .iter()
      .map(|r| match r[1] {
        OwnedDatum::Int8(v) => v,
        _ => panic!("expected int8"),
      })
      .collect();
    assert_eq!(order_ids, vec![6, 4, 5, 3, 1, 2, 7]);

    // 3. External merge spill over multiple runs (`RunMerge` static comparator).
    let spill_rows: Vec<DataRow> = (0..4_000_i64)
      .map(|i| {
        vec![
          OwnedDatum::Int8(4_000 - i),
          OwnedDatum::Text(format!("r{i}").into()),
        ]
      })
      .collect();
    let mut expected_spill = spill_rows.clone();
    expected_spill.sort_by(|a, b| cmp_datum(&a[0], &b[0]));

    let mut spill_exec = PhysExec::Sort(Box::new(
      SortedExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Text], spill_rows),
        vec![SqlType::Int8, SqlType::Text],
        vec![SortKeySpec::asc(0)],
      )
      .with_work_mem(8 * 1024)
      .with_spill(dir.spill(8 * 1024)),
    ));
    let got_spill = collect_rows(&mut spill_exec, &mut ctx).await?;
    assert_eq!(got_spill, expected_spill);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rv7_06_hash_agg_no_distinct_and_with_distinct_ground_truth() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut rows = Vec::with_capacity(20_000);
    for i in 0..20_000_i64 {
      rows.push(vec![
        OwnedDatum::Int8(i % 5_000),
        OwnedDatum::Int8((i / 5_000) % 2),
      ]);
    }
    let mut no_distinct = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], rows.clone()),
      vec![0],
      Vec::new(),
      vec![
        AggSpec::count_star(),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
      ],
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )));
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty());
    let mut got_no_dist = collect_rows(&mut no_distinct, &mut ctx).await?;
    got_no_dist.sort_by(|a, b| cmp_datum(&a[0], &b[0]));
    assert_eq!(got_no_dist.len(), 5_000);
    for (idx, row) in got_no_dist.iter().enumerate() {
      assert_eq!(row[0], OwnedDatum::Int8(idx as i64));
      assert_eq!(row[1], OwnedDatum::Int8(4));
      assert_eq!(row[2], OwnedDatum::Int8(2));
    }

    let mut count_distinct = AggSpec::new(AggFunc::Count, Some(ScalarExpr::Col(1)));
    count_distinct.distinct = true;
    let mut with_distinct = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], rows),
      vec![0],
      Vec::new(),
      vec![count_distinct],
      vec![SqlType::Int8, SqlType::Int8],
    )));
    let mut got_dist = collect_rows(&mut with_distinct, &mut ctx).await?;
    got_dist.sort_by(|a, b| cmp_datum(&a[0], &b[0]));
    assert_eq!(got_dist.len(), 5_000);
    for (idx, row) in got_dist.iter().enumerate() {
      assert_eq!(row[0], OwnedDatum::Int8(idx as i64));
      assert_eq!(row[1], OwnedDatum::Int8(2));
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}
