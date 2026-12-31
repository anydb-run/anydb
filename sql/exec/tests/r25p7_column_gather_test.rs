//! Integration tests for `r25p7`: `ColumnVec` batch gather across all major
//! scalar/variable/owned types (`Int8`, `Int4`, `Int2`, `Int1`, `Float8`,
//! `Float4`, `Bool`, `Date`, `Timestamp`, `Numeric`/`Decimal`, `Text`, `Bytea`)
//! through `HashJoinExec` with dense/sparse selections, multi-chunk build sides,
//! embedded NULL values, and outer-join NULL padding.

use std::error;

use anydb_base::{OwnedDatum, SqlDecimal, TimeoutBudget};
use anydb_exec::{
  DEFAULT_CHUNK_ROW_CNT, DataRow, Error, ExecContext, FilterExec, HashJoinExec, JoinKind, PhysExec,
  Predicate, ScalarExpr, ValuesExec,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;
use jiff::Timestamp;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
}

fn values(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn drain(exec: &mut PhysExec<ScopedMemKvStore>) -> Result<Vec<DataRow>, Error> {
  let mut ctx = ctx();
  let mut row_li = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    row_li.extend(chunk.row_iter());
  }
  Ok(row_li)
}

fn all_type_li() -> Vec<SqlType> {
  vec![
    SqlType::Int8,
    SqlType::Int4,
    SqlType::Int2,
    SqlType::Int1,
    SqlType::Float8,
    SqlType::Float4,
    SqlType::Bool,
    SqlType::Date,
    SqlType::Timestamp,
    SqlType::Numeric,
    SqlType::Text,
    SqlType::Bytea,
  ]
}

fn make_row(key: i64, idx: usize, with_null: bool, prefix: &str) -> DataRow {
  let is_null = with_null && idx.is_multiple_of(3);
  let ts = Timestamp::from_microsecond(1_700_000_000_000_000 + idx as i64 * 1_000_000)
    .expect("valid timestamp");
  let dec = if idx.is_multiple_of(5) {
    "1234567890123456789012345678901234567890.123"
      .parse::<SqlDecimal>()
      .expect("big decimal")
  } else {
    SqlDecimal::small(idx as i128 * 105 - 500, 2)
  };
  let text = if idx.is_multiple_of(4) {
    format!("{prefix}_long_utf8_值_{idx:05}_padding_bytes_for_heap")
  } else if idx.is_multiple_of(7) {
    String::new()
  } else {
    format!("{prefix}{idx}")
  };
  let raw = if idx.is_multiple_of(6) {
    Vec::new()
  } else {
    vec![idx as u8, 0xAB, (idx >> 8) as u8]
  };
  if is_null {
    vec![
      OwnedDatum::Int8(key),
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
    ]
  } else {
    vec![
      OwnedDatum::Int8(key),
      OwnedDatum::Int4(idx as i32),
      OwnedDatum::Int2((idx % 30_000) as i16),
      OwnedDatum::Int1((idx % 100) as i8),
      OwnedDatum::Float8(idx as f64 * 0.25),
      OwnedDatum::Float4(idx as f32 * 0.5),
      OwnedDatum::Bool(idx.is_multiple_of(2)),
      OwnedDatum::Date(19_000 + idx as i32),
      OwnedDatum::Timestamp(ts),
      OwnedDatum::Numeric(dec),
      OwnedDatum::Text(text.into()),
      OwnedDatum::Bytea(raw.into()),
    ]
  }
}

fn datum_key(value: &OwnedDatum) -> (u8, String) {
  match value {
    OwnedDatum::Null => (0, String::new()),
    OwnedDatum::Bool(v) => (1, if *v { "1" } else { "0" }.to_owned()),
    OwnedDatum::Int1(v) => (2, format!("{v:+06}")),
    OwnedDatum::Int2(v) => (3, format!("{v:+08}")),
    OwnedDatum::Int4(v) => (4, format!("{v:+012}")),
    OwnedDatum::Int8(v) => (5, format!("{v:+022}")),
    OwnedDatum::Float4(v) => (6, format!("{:08x}", v.to_bits())),
    OwnedDatum::Float8(v) => (7, format!("{:016x}", v.to_bits())),
    OwnedDatum::Date(v) => (8, format!("{v:+012}")),
    OwnedDatum::Timestamp(v) => (9, v.to_string()),
    OwnedDatum::Numeric(v) => (10, v.to_string()),
    OwnedDatum::Text(v) => (11, v.to_string()),
    OwnedDatum::Bytea(v) => (12, format!("{:02x?}", v.as_slice())),
    other => (13, format!("{other:?}")),
  }
}

fn assert_same_multiset(mut left: Vec<DataRow>, mut right: Vec<DataRow>, label: &str) {
  left.sort_by(|a, b| {
    let lk: Vec<_> = a.iter().map(datum_key).collect();
    let rk: Vec<_> = b.iter().map(datum_key).collect();
    lk.cmp(&rk)
  });
  right.sort_by(|a, b| {
    let lk: Vec<_> = a.iter().map(datum_key).collect();
    let rk: Vec<_> = b.iter().map(datum_key).collect();
    lk.cmp(&rk)
  });
  assert_eq!(left, right, "{label}");
}

#[test]
fn gather_all_types_single_and_multi_chunk_dense_and_nullable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let ty = all_type_li();
    let out_ty: Vec<SqlType> = ty.iter().chain(&ty).copied().collect();

    // Multi-chunk build (> DEFAULT_CHUNK_ROW_CNT) exercises `gather_opt_pairs`
    // across multiple source lanes for both non-null and nullable lanes.
    let multi_len = DEFAULT_CHUNK_ROW_CNT + 30;
    for with_null in [false, true] {
      let build_row_li: Vec<DataRow> = (0..multi_len)
        .map(|i| make_row((i % 200) as i64, i, with_null, "b"))
        .collect();
      let probe_row_li: Vec<DataRow> = (0..40)
        .map(|i| make_row((i * 7 % 260) as i64, i, with_null, "p"))
        .collect();

      for kind in [
        JoinKind::Inner,
        JoinKind::Left,
        JoinKind::Right,
        JoinKind::Full,
      ] {
        let mut fast = PhysExec::HashJoin(Box::new(HashJoinExec::new(
          values(ty.clone(), build_row_li.clone()),
          values(ty.clone(), probe_row_li.clone()),
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          kind,
          out_ty.clone(),
        )));
        let mut fb = PhysExec::HashJoin(Box::new(
          HashJoinExec::new(
            values(ty.clone(), build_row_li.clone()),
            values(ty.clone(), probe_row_li.clone()),
            vec![ScalarExpr::Col(0)],
            vec![ScalarExpr::Col(0)],
            kind,
            out_ty.clone(),
          )
          .with_residual(Predicate::always(true)),
        ));
        let fast_rows = drain(&mut fast).await?;
        let fb_rows = drain(&mut fb).await?;
        assert_eq!(fast_rows.len(), fb_rows.len());
        assert!(!fast_rows.is_empty());
        assert!(fast_rows.iter().all(|row| row.len() == out_ty.len()));
        assert_same_multiset(
          fast_rows,
          fb_rows,
          &format!("multi-null={with_null}-{kind:?}"),
        );
      }

      // Probe-only Semi/Anti exercises `emit_probe_chunk` -> `gather_rows`.
      let mut probe_part_cnt = 0_usize;
      for kind in [JoinKind::Semi, JoinKind::Anti] {
        let mut fast = PhysExec::HashJoin(Box::new(HashJoinExec::new(
          values(ty.clone(), build_row_li.clone()),
          values(ty.clone(), probe_row_li.clone()),
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          kind,
          ty.clone(),
        )));
        let mut fb = PhysExec::HashJoin(Box::new(
          HashJoinExec::new(
            values(ty.clone(), build_row_li.clone()),
            values(ty.clone(), probe_row_li.clone()),
            vec![ScalarExpr::Col(0)],
            vec![ScalarExpr::Col(0)],
            kind,
            ty.clone(),
          )
          .with_residual(Predicate::always(true)),
        ));
        let fast_rows = drain(&mut fast).await?;
        let fb_rows = drain(&mut fb).await?;
        assert_eq!(fast_rows.len(), fb_rows.len());
        assert!(fast_rows.iter().all(|row| row.len() == ty.len()));
        probe_part_cnt += fast_rows.len();
        assert_same_multiset(
          fast_rows,
          fb_rows,
          &format!("probe-only-null={with_null}-{kind:?}"),
        );
      }
      assert_eq!(probe_part_cnt, probe_row_li.len());
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gather_all_types_sparse_selection_both_sides_and_single_chunk_build() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let ty = all_type_li();
    let out_ty: Vec<SqlType> = ty.iter().chain(&ty).copied().collect();

    let build_row_li: Vec<DataRow> = (0..40)
      .map(|i| make_row((i % 15) as i64, i, true, "sb"))
      .collect();
    let probe_row_li: Vec<DataRow> = (0..30)
      .map(|i| make_row((i % 20) as i64, i, true, "sp"))
      .collect();

    let sparse = |rows: Vec<DataRow>| {
      Box::new(PhysExec::Filter(FilterExec::new(
        values(ty.clone(), rows),
        Predicate::Ne(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int8(2))),
        ty.clone(),
      )))
    };

    for kind in [
      JoinKind::Inner,
      JoinKind::Left,
      JoinKind::Right,
      JoinKind::Full,
    ] {
      let mut fast = PhysExec::HashJoin(Box::new(HashJoinExec::new(
        sparse(build_row_li.clone()),
        sparse(probe_row_li.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        out_ty.clone(),
      )));
      let mut fb = PhysExec::HashJoin(Box::new(
        HashJoinExec::new(
          sparse(build_row_li.clone()),
          sparse(probe_row_li.clone()),
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          kind,
          out_ty.clone(),
        )
        .with_residual(Predicate::always(true)),
      ));
      let fast_rows = drain(&mut fast).await?;
      let fb_rows = drain(&mut fb).await?;
      assert_eq!(fast_rows.len(), fb_rows.len());
      assert!(!fast_rows.is_empty());
      assert!(
        fast_rows
          .iter()
          .all(|row| row[0] != OwnedDatum::Int8(2) && row[ty.len()] != OwnedDatum::Int8(2))
      );
      assert_same_multiset(fast_rows, fb_rows, &format!("sparse-{kind:?}"));
    }

    let kept_probe_cnt = probe_row_li
      .iter()
      .filter(|row| row[0] != OwnedDatum::Int8(2))
      .count();
    let mut sparse_part_cnt = 0_usize;
    for kind in [JoinKind::Semi, JoinKind::Anti] {
      let mut fast = PhysExec::HashJoin(Box::new(HashJoinExec::new(
        sparse(build_row_li.clone()),
        sparse(probe_row_li.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        ty.clone(),
      )));
      let mut fb = PhysExec::HashJoin(Box::new(
        HashJoinExec::new(
          sparse(build_row_li.clone()),
          sparse(probe_row_li.clone()),
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          kind,
          ty.clone(),
        )
        .with_residual(Predicate::always(true)),
      ));
      let fast_rows = drain(&mut fast).await?;
      let fb_rows = drain(&mut fb).await?;
      assert_eq!(fast_rows.len(), fb_rows.len());
      assert!(fast_rows.iter().all(|row| row[0] != OwnedDatum::Int8(2)));
      sparse_part_cnt += fast_rows.len();
      assert_same_multiset(fast_rows, fb_rows, &format!("sparse-probe-{kind:?}"));
    }
    assert_eq!(sparse_part_cnt, kept_probe_cnt);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
