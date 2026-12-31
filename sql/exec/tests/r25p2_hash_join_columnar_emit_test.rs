//! Tests for `r25p2`: columnar batch gather output for `HashJoinExec` across
//! duplicate fan-out, chunk-boundary resume, NULL keys, empty build side,
//! `build_col_map` projection, sparse selections and `Semi`/`Anti` output.

use std::error;

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  DEFAULT_CHUNK_ROW_CNT, DataRow, Error, ExecContext, FilterExec, HashJoinExec, JoinKind, PhysExec,
  Predicate, ScalarExpr, ValuesExec,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
}

fn values(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn drain(exec: &mut PhysExec<ScopedMemKvStore>) -> Result<(Vec<DataRow>, Vec<usize>), Error> {
  let mut ctx = ctx();
  let mut row_li = Vec::new();
  let mut batch_len_li = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    batch_len_li.push(chunk.row_len());
    row_li.extend(chunk.row_iter());
  }
  Ok((row_li, batch_len_li))
}

fn datum_key(value: &OwnedDatum) -> (u8, String) {
  match value {
    OwnedDatum::Null => (0, String::new()),
    OwnedDatum::Bool(v) => (1, if *v { "1" } else { "0" }.to_owned()),
    OwnedDatum::Int4(v) => (2, format!("{v:+012}")),
    OwnedDatum::Int8(v) => (3, format!("{v:+022}")),
    OwnedDatum::Float4(v) => (4, format!("{:08x}", v.to_bits())),
    OwnedDatum::Float8(v) => (5, format!("{:016x}", v.to_bits())),
    OwnedDatum::Date(v) => (6, format!("{v:+012}")),
    OwnedDatum::Text(v) => (7, v.to_string()),
    OwnedDatum::Bytea(v) => (8, format!("{:02x?}", v.as_slice())),
    other => (9, format!("{other:?}")),
  }
}

fn sort_rows(row_li: &mut [DataRow]) {
  row_li.sort_by(|left, right| {
    let lk: Vec<(u8, String)> = left.iter().map(datum_key).collect();
    let rk: Vec<(u8, String)> = right.iter().map(datum_key).collect();
    lk.cmp(&rk)
  });
}

fn assert_same_multiset(mut left: Vec<DataRow>, mut right: Vec<DataRow>, label: &str) {
  sort_rows(&mut left);
  sort_rows(&mut right);
  assert_eq!(left, right, "{label}");
}

#[test]
fn duplicate_fanout_splits_at_chunk_bound_and_preserves_outer_found() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let build_ty = vec![SqlType::Int8, SqlType::Text];
    let probe_ty = vec![SqlType::Int8, SqlType::Int4];
    let out_ty = vec![SqlType::Int8, SqlType::Int4, SqlType::Int8, SqlType::Text];

    // 40 build rows share key 1, 2 build rows share key 2, 1 unmatched build row has key 99.
    let mut build_row_li: Vec<DataRow> = (0..40_i64)
      .map(|i| {
        vec![
          OwnedDatum::Int8(1),
          OwnedDatum::Text(format!("b{i}").into()),
        ]
      })
      .collect();
    build_row_li.push(vec![OwnedDatum::Int8(2), OwnedDatum::Text("k2a".into())]);
    build_row_li.push(vec![OwnedDatum::Int8(2), OwnedDatum::Text("k2b".into())]);
    build_row_li.push(vec![
      OwnedDatum::Int8(99),
      OwnedDatum::Text("unmatched".into()),
    ]);

    // 60 probe rows with key 1 yield 60 * 40 = 2400 matches (> 2 * DEFAULT_CHUNK_ROW_CNT),
    // pausing mid-chain across chunk boundaries. Also mix unmatched key 3 and NULL key.
    let mut probe_row_li: Vec<DataRow> = (0..60_i32)
      .map(|i| vec![OwnedDatum::Int8(1), OwnedDatum::Int4(i)])
      .collect();
    probe_row_li.push(vec![OwnedDatum::Int8(2), OwnedDatum::Int4(100)]);
    probe_row_li.push(vec![OwnedDatum::Int8(3), OwnedDatum::Int4(101)]);
    probe_row_li.push(vec![OwnedDatum::Null, OwnedDatum::Int4(102)]);

    for kind in [
      JoinKind::Inner,
      JoinKind::Left,
      JoinKind::Right,
      JoinKind::Full,
    ] {
      let mut fast = PhysExec::HashJoin(Box::new(HashJoinExec::new(
        values(build_ty.clone(), build_row_li.clone()),
        values(probe_ty.clone(), probe_row_li.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        out_ty.clone(),
      )));
      let mut fallback = PhysExec::HashJoin(Box::new(
        HashJoinExec::new(
          values(build_ty.clone(), build_row_li.clone()),
          values(probe_ty.clone(), probe_row_li.clone()),
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          kind,
          out_ty.clone(),
        )
        .with_residual(Predicate::always(true)),
      ));
      let (fast_rows, fast_batch_li) = drain(&mut fast).await?;
      let (fb_rows, fb_batch_li) = drain(&mut fallback).await?;
      assert!(
        fast_batch_li.len() >= 3,
        "expected chunk split for {kind:?}: {fast_batch_li:?}"
      );
      assert!(
        fb_batch_li.len() >= 3,
        "expected fallback split for {kind:?}: {fb_batch_li:?}"
      );
      for &len in fast_batch_li.iter().chain(&fb_batch_li) {
        assert!(len <= DEFAULT_CHUNK_ROW_CNT, "batch exceeded bound: {len}");
      }
      let extra_left = usize::from(matches!(kind, JoinKind::Left | JoinKind::Full)) * 2;
      let extra_right = usize::from(matches!(kind, JoinKind::Right | JoinKind::Full));
      assert_eq!(
        fast_rows.len(),
        2402 + extra_left + extra_right,
        "kind={kind:?}"
      );
      assert_same_multiset(fast_rows, fb_rows, &format!("fanout-{kind:?}"));
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn empty_build_and_null_keys_across_all_join_kinds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let ty = vec![SqlType::Int8, SqlType::Text];
    let probe_row_li = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("p1".into())],
      vec![OwnedDatum::Null, OwnedDatum::Text("pn".into())],
      vec![OwnedDatum::Int8(2), OwnedDatum::Text("p2".into())],
    ];
    for kind in [
      JoinKind::Inner,
      JoinKind::Left,
      JoinKind::Right,
      JoinKind::Full,
      JoinKind::Semi,
      JoinKind::Anti,
      JoinKind::AntiNullAware,
    ] {
      let out_ty = if matches!(
        kind,
        JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
      ) {
        ty.clone()
      } else {
        vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Text]
      };
      let mut exec = PhysExec::HashJoin(Box::new(HashJoinExec::new(
        values(ty.clone(), Vec::new()),
        values(ty.clone(), probe_row_li.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        out_ty,
      )));
      let (row_li, _) = drain(&mut exec).await?;
      match kind {
        JoinKind::Inner
        | JoinKind::Right
        | JoinKind::Semi
        | JoinKind::RightSemi
        | JoinKind::RightAnti => assert!(row_li.is_empty(), "{kind:?}"),
        JoinKind::Left | JoinKind::Full => {
          assert_eq!(row_li.len(), 3, "{kind:?}");
          assert!(
            row_li
              .iter()
              .all(|row| row[2].is_null() && row[3].is_null())
          );
        }
        JoinKind::Anti | JoinKind::AntiNullAware => {
          assert_same_multiset(row_li, probe_row_li.clone(), &format!("empty-{kind:?}"));
        }
        JoinKind::Cross => {}
      }
    }

    // Multi-key NULL semantics with AntiNullAware and Semi/Anti.
    let build_row_li = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("a".into())],
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("a".into())],
      vec![OwnedDatum::Int8(2), OwnedDatum::Null],
    ];
    let mk_probe_li = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("a".into())],
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("b".into())],
      vec![OwnedDatum::Int8(2), OwnedDatum::Text("x".into())],
      vec![OwnedDatum::Int8(3), OwnedDatum::Null],
    ];
    let mut semi = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(ty.clone(), build_row_li.clone()),
      values(ty.clone(), mk_probe_li.clone()),
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::Semi,
      ty.clone(),
    )));
    let (semi_rows, _) = drain(&mut semi).await?;
    assert_eq!(semi_rows, vec![mk_probe_li[0].clone()]);

    let mut anti = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(ty.clone(), build_row_li.clone()),
      values(ty.clone(), mk_probe_li.clone()),
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::Anti,
      ty.clone(),
    )));
    let (anti_rows, _) = drain(&mut anti).await?;
    assert_same_multiset(anti_rows, mk_probe_li[1..].to_vec(), "multi-key anti");

    let mut anti_na = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(ty.clone(), build_row_li),
      values(ty.clone(), mk_probe_li.clone()),
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::AntiNullAware,
      ty,
    )));
    let (anti_na_rows, _) = drain(&mut anti_na).await?;
    // (1, 'b') and (3, NULL) are definitely unequal to every build row; (2, 'x') is UNKNOWN.
    assert_same_multiset(
      anti_na_rows,
      vec![mk_probe_li[1].clone(), mk_probe_li[3].clone()],
      "multi-key anti-null-aware",
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn build_projection_mixed_lanes_sparse_both_sides_and_reset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Mixed typed lanes: Int4, Int8, Float8, Bool, Text, Bytea, Date, Float4.
    let build_ty = vec![
      SqlType::Int4,
      SqlType::Text,
      SqlType::Float8,
      SqlType::Bool,
      SqlType::Int8,
    ];
    let probe_ty = vec![
      SqlType::Int4,
      SqlType::Float4,
      SqlType::Date,
      SqlType::Bytea,
    ];
    let out_ty: Vec<SqlType> = probe_ty.iter().chain(&build_ty).copied().collect();

    let build_chunk_a = vec![
      vec![
        OwnedDatum::Int4(10),
        OwnedDatum::Text("drop_me".into()),
        OwnedDatum::Float8(1.5),
        OwnedDatum::Bool(true),
        OwnedDatum::Int8(100),
      ],
      vec![
        OwnedDatum::Int4(10),
        OwnedDatum::Text("drop_me2".into()),
        OwnedDatum::Float8(2.5),
        OwnedDatum::Bool(false),
        OwnedDatum::Int8(101),
      ],
      vec![
        OwnedDatum::Int4(20),
        OwnedDatum::Text("skip".into()),
        OwnedDatum::Float8(3.5),
        OwnedDatum::Bool(true),
        OwnedDatum::Int8(102),
      ],
      vec![
        OwnedDatum::Int4(30),
        OwnedDatum::Text("unmatched".into()),
        OwnedDatum::Float8(4.5),
        OwnedDatum::Bool(false),
        OwnedDatum::Int8(103),
      ],
    ];
    let probe_row_li = vec![
      vec![
        OwnedDatum::Int4(10),
        OwnedDatum::Float4(0.5),
        OwnedDatum::Date(100),
        OwnedDatum::Bytea(b"ab".as_slice().into()),
      ],
      vec![
        OwnedDatum::Int4(20),
        OwnedDatum::Float4(1.0),
        OwnedDatum::Date(101),
        OwnedDatum::Bytea(b"cd".as_slice().into()),
      ],
      vec![
        OwnedDatum::Int4(40),
        OwnedDatum::Float4(2.0),
        OwnedDatum::Date(102),
        OwnedDatum::Bytea(b"ef".as_slice().into()),
      ],
      vec![
        OwnedDatum::Null,
        OwnedDatum::Float4(3.0),
        OwnedDatum::Date(103),
        OwnedDatum::Bytea(b"gh".as_slice().into()),
      ],
    ];

    // Apply sparse FilterExec on BOTH build and probe sides, and drop build col 1 + col 3.
    let sparse_build = |rows: Vec<DataRow>| {
      Box::new(PhysExec::Filter(FilterExec::new(
        values(build_ty.clone(), rows),
        Predicate::Ne(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int4(20))),
        build_ty.clone(),
      )))
    };
    let sparse_probe = |rows: Vec<DataRow>| {
      Box::new(PhysExec::Filter(FilterExec::new(
        values(probe_ty.clone(), rows),
        Predicate::Ne(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int4(20))),
        probe_ty.clone(),
      )))
    };

    for kind in [
      JoinKind::Inner,
      JoinKind::Left,
      JoinKind::Right,
      JoinKind::Full,
    ] {
      let mut fast = PhysExec::HashJoin(Box::new(
        HashJoinExec::new(
          sparse_build(build_chunk_a.clone()),
          sparse_probe(probe_row_li.clone()),
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          kind,
          out_ty.clone(),
        )
        .with_build_output_col_li(vec![2, 4]),
      ));
      let mut fb = PhysExec::HashJoin(Box::new(
        HashJoinExec::new(
          sparse_build(build_chunk_a.clone()),
          sparse_probe(probe_row_li.clone()),
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          kind,
          out_ty.clone(),
        )
        .with_build_output_col_li(vec![2, 4])
        .with_residual(Predicate::always(true)),
      ));
      let (fast_rows, _) = drain(&mut fast).await?;
      let (fb_rows, _) = drain(&mut fb).await?;
      // Dropped build columns (indices 4+1=5 and 4+3=7) must be NULL on every row.
      for row in &fast_rows {
        assert!(
          row[5].is_null() && row[7].is_null(),
          "projected col must be NULL"
        );
      }
      assert_same_multiset(fast_rows, fb_rows, &format!("proj-sparse-{kind:?}"));
    }

    // Semi with truncated output schema (subset of probe columns).
    let mut trunc_semi = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(build_ty, build_chunk_a),
      values(probe_ty, probe_row_li),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Semi,
      vec![SqlType::Int4, SqlType::Float4],
    )));
    let (trunc_rows, _) = drain(&mut trunc_semi).await?;
    assert_eq!(
      trunc_rows,
      vec![
        vec![OwnedDatum::Int4(10), OwnedDatum::Float4(0.5)],
        vec![OwnedDatum::Int4(20), OwnedDatum::Float4(1.0)],
      ]
    );

    // Mid-stream reset clears PendingProbe cleanly and produces identical rows.
    let reset_build = vec![vec![OwnedDatum::Int8(7)]; 50];
    let reset_probe = vec![vec![OwnedDatum::Int8(7)]; 50];
    let mut hj = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(vec![SqlType::Int8], reset_build),
      values(vec![SqlType::Int8], reset_probe),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8],
    )));
    let mut ctx = ctx();
    let first = hj.next_chunk(&mut ctx).await?.expect("first bounded batch");
    assert_eq!(first.row_len(), DEFAULT_CHUNK_ROW_CNT);
    if let PhysExec::HashJoin(inner) = &mut hj {
      inner.reset()?;
    }
    let mut total = 0usize;
    while let Some(chunk) = hj.next_chunk(&mut ctx).await? {
      assert!(chunk.row_len() <= DEFAULT_CHUNK_ROW_CNT);
      total += chunk.row_len();
    }
    assert_eq!(total, 2500);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
