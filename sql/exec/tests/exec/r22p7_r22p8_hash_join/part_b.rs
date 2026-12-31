use std::{error, rc::Rc};

use anydb_base::{ColId, OwnedDatum};
use anydb_catalog::ColumnMeta;
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, FilterExec, HashJoinExec, JoinKind, PhysExec, Predicate,
  ScalarExpr,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_store::TableStore;
use hio::MockRuntime;

use super::{
  super::{Error, TestResult, collect, int, value_exec},
  RecordingKvStore, clone_store, collect_rec, probe_scan, rec_ctx, rec_values, rf_meta,
  seed_one_col, seed_two_col, sort_rows,
};

#[test]
fn r22p7_reset_clears_injected_runtime_filter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = rf_meta(
      4100,
      vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    );
    let store = seed_one_col(
      &cluster,
      meta,
      [1_i64, 2].into_iter().map(|v| (v, OwnedDatum::Int8(v))),
    )
    .await?;
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let probe = probe_scan(client, store, vec![ColId::new(1)], vec![SqlType::Int8]).await?;
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      rec_values(vec![SqlType::Int8], vec![int(&[1])]),
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8; 2],
    )));
    let mut ctx = rec_ctx();
    let mut first = Vec::new();
    while let Some(chunk) = join.next_chunk(&mut ctx).await? {
      first.extend(chunk.row_iter());
    }
    assert_eq!(first, vec![int(&[1, 1])]);
    if let PhysExec::HashJoin(hj) = &mut join {
      hj.reset()?;
    }
    let mut second = Vec::new();
    while let Some(chunk) = join.next_chunk(&mut ctx).await? {
      second.extend(chunk.row_iter());
    }
    assert_eq!(second, vec![int(&[1, 1])]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r23p2_runtime_filter_row_and_span_gates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let int_meta = rf_meta(
      4101,
      vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    );
    let int_store = seed_one_col(
      &cluster,
      int_meta,
      (1..=5_i64).map(|id| (id, OwnedDatum::Int8(id))),
    )
    .await?;
    let date_meta = rf_meta(
      4102,
      vec![ColumnMeta::new(ColId::new(1), "d", SqlType::Date)],
    );
    let date_store = seed_one_col(&cluster, date_meta, [(100_i64, OwnedDatum::Date(100))]).await?;

    let run = |ty: SqlType, rows: Vec<DataRow>, store: TableStore| {
      let cluster = cluster.clone();
      async move {
        let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
        let probe = probe_scan(client, store, vec![ColId::new(1)], vec![ty]).await?;
        let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
          rec_values(vec![ty], rows),
          probe,
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          JoinKind::Inner,
          vec![ty, ty],
        )));
        collect_rec(&mut join).await
      }
    };
    assert!(
      run(
        SqlType::Int8,
        vec![int(&[99]); 65_537],
        clone_store(&int_store)?
      )
      .await?
      .is_empty()
    );
    let wide: Vec<DataRow> = (1..=257_i64).map(|i| int(&[i * 5_000])).collect();
    assert!(
      run(SqlType::Int8, wide, clone_store(&int_store)?)
        .await?
        .is_empty()
    );
    let inset_57: Vec<DataRow> = (1..=57_i64).map(|v| int(&[v])).collect();
    assert_eq!(
      run(SqlType::Int8, inset_57, clone_store(&int_store)?)
        .await?
        .len(),
      5
    );
    let inset_200: Vec<DataRow> = (1..=200_i64).map(|v| int(&[v])).collect();
    assert_eq!(run(SqlType::Int8, inset_200, int_store).await?.len(), 5);
    let dates: Vec<DataRow> = (100..=356_i32).map(|d| vec![OwnedDatum::Date(d)]).collect();
    assert_eq!(run(SqlType::Date, dates, date_store).await?.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r22p8_sync_col_probe_matches_fallback_across_shapes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // 1. Single-column exact integer (including values above 2^53, duplicates, NULLs).
    let big_a = (1_i64 << 53) + 1;
    let big_b = (1_i64 << 53) + 2;
    let build_rows = vec![
      int(&[big_a, 10]),
      int(&[big_a, 11]),
      int(&[5, 20]),
      vec![OwnedDatum::Null, OwnedDatum::Int8(30)],
    ];
    let probe_rows = vec![
      int(&[big_a, 1]),
      int(&[big_b, 2]),
      int(&[5, 3]),
      int(&[5, 4]),
      vec![OwnedDatum::Null, OwnedDatum::Int8(5)],
    ];
    for kind in [
      JoinKind::Inner,
      JoinKind::Left,
      JoinKind::Right,
      JoinKind::Full,
      JoinKind::Semi,
      JoinKind::Anti,
    ] {
      let width = if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        2
      } else {
        4
      };
      let mut fast = PhysExec::HashJoin(Box::new(HashJoinExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Int8], build_rows.clone()),
        value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        vec![SqlType::Int8; width],
      )));
      let mut fallback = PhysExec::HashJoin(Box::new(
        HashJoinExec::new(
          value_exec(vec![SqlType::Int8, SqlType::Int8], build_rows.clone()),
          value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows.clone()),
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          kind,
          vec![SqlType::Int8; width],
        )
        .with_residual(Predicate::always(true)),
      ));
      let mut fast_rows = collect(&mut fast).await?;
      let mut fallback_rows = collect(&mut fallback).await?;
      sort_rows(&mut fast_rows);
      sort_rows(&mut fallback_rows);
      assert_eq!(fast_rows, fallback_rows, "single-int mismatch for {kind:?}");
    }

    // 2. Multi-column pure-column equi-join (Int8 + Text) with build projection.
    let mc_ty = vec![SqlType::Int8, SqlType::Text, SqlType::Int8];
    let mc_build = vec![
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("a".into()),
        OwnedDatum::Int8(100),
      ],
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("a".into()),
        OwnedDatum::Int8(101),
      ],
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("b".into()),
        OwnedDatum::Int8(102),
      ],
      vec![OwnedDatum::Int8(2), OwnedDatum::Null, OwnedDatum::Int8(103)],
    ];
    let mc_probe = vec![
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("a".into()),
        OwnedDatum::Int8(10),
      ],
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("c".into()),
        OwnedDatum::Int8(20),
      ],
      vec![OwnedDatum::Int8(2), OwnedDatum::Null, OwnedDatum::Int8(30)],
    ];
    let out_ty = vec![
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int8,
    ];
    let mut fast = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        value_exec(mc_ty.clone(), mc_build.clone()),
        value_exec(mc_ty.clone(), mc_probe.clone()),
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        JoinKind::Full,
        out_ty.clone(),
      )
      .with_build_output_col_li(vec![2]),
    ));
    let mut fallback = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        value_exec(mc_ty.clone(), mc_build),
        value_exec(mc_ty, mc_probe),
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        JoinKind::Full,
        out_ty,
      )
      .with_build_output_col_li(vec![2])
      .with_residual(Predicate::always(true)),
    ));
    let mut fast_rows = collect(&mut fast).await?;
    let mut fallback_rows = collect(&mut fallback).await?;
    sort_rows(&mut fast_rows);
    sort_rows(&mut fallback_rows);
    assert_eq!(fast_rows, fallback_rows);

    // 3. Sparse-selection probe batch via FilterExec matches fallback identically.
    let sparse_probe_fast = Box::new(PhysExec::Filter(FilterExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows.clone()),
      Predicate::Ne(
        ScalarExpr::Col(0),
        ScalarExpr::Const(OwnedDatum::Int8(big_b)),
      ),
      vec![SqlType::Int8, SqlType::Int8],
    )));
    let sparse_probe_fb = Box::new(PhysExec::Filter(FilterExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows),
      Predicate::Ne(
        ScalarExpr::Col(0),
        ScalarExpr::Const(OwnedDatum::Int8(big_b)),
      ),
      vec![SqlType::Int8, SqlType::Int8],
    )));
    let mut fast = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], build_rows.clone()),
      sparse_probe_fast,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Left,
      vec![SqlType::Int8; 4],
    )));
    let mut fallback = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Int8], build_rows),
        sparse_probe_fb,
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Left,
        vec![SqlType::Int8; 4],
      )
      .with_residual(Predicate::always(true)),
    ));
    let mut fast_rows = collect(&mut fast).await?;
    let mut fallback_rows = collect(&mut fallback).await?;
    sort_rows(&mut fast_rows);
    sort_rows(&mut fallback_rows);
    assert_eq!(fast_rows, fallback_rows);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

include!("../r22p7_r22p8_hash_join_agg_rf.rs");
