use core::iter::once;
use std::rc::Rc;

use anydb_base::OwnedDatum;
use anydb_exec::{
  AggSpec, AggregateExec, DEFAULT_CHUNK_ROW_CNT, FilterExec, HashJoinExec, JoinKind, PhysExec,
  Predicate, ProjectExec, ScalarExpr,
};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_plan::{AggFunc, ExprTy, PlanBuilder};
use anydb_spi_type::SqlType;
use hio::Runtime;

use super::{TestResult, collect, ctx, hio_spill, value_exec};

#[test]
fn gv5_36_hash_join_grace_transition_preserves_accumulated_rows_and_nulls() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // Emit > DEFAULT_CHUNK_ROW_CNT build rows so chunk 0 is absorbed in memory
    // (populating `build_hash_li`) and chunk 1 triggers the Grace transition.
    let total = (DEFAULT_CHUNK_ROW_CNT as i64) * 2;
    let pad = "x".repeat(128);
    let mut build_rows = Vec::with_capacity(total as usize + 1);
    for i in 0..total {
      build_rows.push(vec![
        OwnedDatum::Int8(i),
        OwnedDatum::Text(format!("b-{i:04}-{pad}").into()),
      ]);
    }
    build_rows.push(vec![OwnedDatum::Null, OwnedDatum::Text("null-b".into())]);
    let probe_rows: Vec<_> = (0..total)
      .map(|i| vec![OwnedDatum::Int8(i), OwnedDatum::Int8(i * 10)])
      .chain(once(vec![OwnedDatum::Null, OwnedDatum::Int8(-1)]))
      .collect();
    let build = value_exec(vec![SqlType::Int8, SqlType::Text], build_rows);
    let probe = value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows);
    let budget = 200 * 1024;
    let join = HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Left,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Text],
    )
    .with_spill(hio_spill(budget))
    .with_probe_spill(hio_spill(budget))
    .with_work_mem(budget);
    let mut exec = PhysExec::HashJoin(Box::new(join));
    let mut exec_ctx = ctx().with_work_mem(budget);
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut exec_ctx).await? {
      out.extend(chunk.row_iter());
    }
    assert_eq!(out.len(), total as usize + 1);
    let null_probe = out
      .iter()
      .find(|row| matches!(row.first(), Some(OwnedDatum::Null)))
      .ok_or("missing unmatched NULL probe row")?;
    assert_eq!(null_probe.get(1), Some(&OwnedDatum::Int8(-1)));
    assert_eq!(null_probe.get(3), Some(&OwnedDatum::Null));
    Ok(())
  }))
}

#[test]
fn gv5_39_flat_ht_group_table_and_sparse_project_compaction() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut rows = Vec::new();
    for i in 0..200_i64 {
      rows.push(vec![
        OwnedDatum::Text(format!("g{}", i % 17).into()),
        OwnedDatum::Int8(i % 3),
        OwnedDatum::Int8(i),
      ]);
    }
    let agg_input = value_exec(vec![SqlType::Text, SqlType::Int8, SqlType::Int8], rows);
    let mut agg = PhysExec::Aggregate(Box::new(AggregateExec::new(
      agg_input,
      vec![0, 1],
      vec![AggSpec {
        func: AggFunc::Sum,
        arg: Some(ScalarExpr::Col(2)),
        distinct: false,
        filter: None,
        order_by: Vec::new(),
        separator: None,
        arg_ty: Some(SqlType::Int8),
        ret_ty: SqlType::Int8,
      }],
      vec![SqlType::Text, SqlType::Int8, SqlType::Int8],
    )));
    let grouped = collect(&mut agg).await?;
    assert_eq!(grouped.len(), 51);

    // Build a sparse selection (10 matching rows out of 256) and project both
    // an identity passthrough and a computed expression.
    let sparse_rows: Vec<_> = (0..256_i64)
      .map(|i| {
        vec![
          OwnedDatum::Int8(i),
          OwnedDatum::Text(format!("v{i}").into()),
        ]
      })
      .collect();
    let base = value_exec(vec![SqlType::Int8, SqlType::Text], sparse_rows);
    let mut passthrough = PhysExec::Project(Box::new(ProjectExec::new(
      base,
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![SqlType::Int8, SqlType::Text],
    )));
    let pt_rows = collect(&mut passthrough).await?;
    assert_eq!(pt_rows.len(), 256);

    let sparse_rows2: Vec<_> = (0..256_i64)
      .map(|i| {
        vec![
          OwnedDatum::Int8(i),
          OwnedDatum::Text(format!("v{i}").into()),
        ]
      })
      .collect();
    let mut b = PlanBuilder::new();
    let c0 = b.push(ExprNode::Column(0), ExprTy::new(SqlType::Int8));
    let ten = b.push(
      ExprNode::Literal(OwnedDatum::Int8(10)),
      ExprTy::new(SqlType::Int8),
    );
    let lt = b.push(
      ExprNode::Binary {
        op: BinaryOp::Lt,
        left: c0,
        right: ten,
      },
      ExprTy::new(SqlType::Bool),
    );
    let plan = Rc::new(b.finish(lt));
    let filtered = Box::new(PhysExec::Filter(Box::new(FilterExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Text], sparse_rows2),
      Predicate::bound(plan, lt),
    ))));
    let mut proj = PhysExec::Project(Box::new(ProjectExec::new(
      filtered,
      vec![ScalarExpr::Col(0)],
      vec![SqlType::Int8],
    )));
    let proj_rows = collect(&mut proj).await?;
    assert_eq!(proj_rows.len(), 10);
    assert_eq!(proj_rows[9], vec![OwnedDatum::Int8(9)]);
    Ok(())
  }))
}
