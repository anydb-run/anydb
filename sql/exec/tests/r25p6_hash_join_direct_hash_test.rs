//! Tests for `r25p6`: direct integer/date/time/timestamp hashing fast paths in
//! `HashJoinExec::hash_batch_col`, `hash_of_col_slice` (Grace spill), and
//! `RuntimeFilter` build/probe.

use std::{env, error, fs, process, str::FromStr};

use anydb_base::{CompactI128, CompactU128, OwnedDatum, SqlDecimal, TimeoutBudget};
use anydb_exec::{
  BLOB_BF8, DataRow, Error, ExecContext, FilterExec, HashJoinExec, HioSpillDevice, JoinKind,
  MAX_BLOOM_KEY_CNT, PhysExec, Predicate, RuntimeFilter, ScalarExpr, SpillManager, ValuesExec,
  canonical_hash, probe_blob,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use bigdecimal::BigDecimal;
use hio::Runtime;
use jiff::Timestamp;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
}

fn values(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

fn hio_spill(work_mem: usize, tag: &str) -> SpillManager<HioSpillDevice> {
  let root = env::temp_dir().join(format!("anydb-r25p6-spill-{}-{tag}", process::id()));
  fs::create_dir_all(&root).ok();
  SpillManager::new(HioSpillDevice::new(root), work_mem)
}

async fn drain(exec: &mut PhysExec<ScopedMemKvStore>) -> Result<Vec<DataRow>, Error> {
  let mut ctx = ctx();
  let mut row_li = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    row_li.extend(chunk.row_iter());
  }
  Ok(row_li)
}

fn datum_key(value: &OwnedDatum) -> (u8, String) {
  match value {
    OwnedDatum::Null => (0, String::new()),
    OwnedDatum::Bool(v) => (1, if *v { "1" } else { "0" }.to_owned()),
    OwnedDatum::Int1(v) => (2, format!("{v:+06}")),
    OwnedDatum::Int2(v) => (3, format!("{v:+08}")),
    OwnedDatum::Int4(v) => (4, format!("{v:+012}")),
    OwnedDatum::Int8(v) => (5, format!("{v:+022}")),
    OwnedDatum::Int128(v) => (6, format!("{:+042}", v.get())),
    OwnedDatum::Uint1(v) => (7, format!("{v:05}")),
    OwnedDatum::Uint2(v) => (8, format!("{v:08}")),
    OwnedDatum::Uint4(v) => (9, format!("{v:012}")),
    OwnedDatum::Uint8(v) => (10, format!("{v:022}")),
    OwnedDatum::Uint128(v) => (11, format!("{:042}", v.get())),
    OwnedDatum::Oid(v) => (12, format!("{v:012}")),
    OwnedDatum::Float4(v) => (13, format!("{:08x}", v.to_bits())),
    OwnedDatum::Float8(v) => (14, format!("{:016x}", v.to_bits())),
    OwnedDatum::Date(v) => (15, format!("{v:+012}")),
    OwnedDatum::Time(v) => (16, format!("{v:+022}")),
    OwnedDatum::Timestamp(v) => (17, format!("{}:{}", v.as_second(), v.subsec_nanosecond())),
    OwnedDatum::Text(v) => (18, v.to_string()),
    OwnedDatum::Numeric(v) => (19, format!("{v:?}")),
    other => (20, format!("{other:?}")),
  }
}

fn assert_same_multiset(mut left: Vec<DataRow>, mut right: Vec<DataRow>, label: &str) {
  let key = |row: &DataRow| row.iter().map(datum_key).collect::<Vec<_>>();
  left.sort_by_key(key);
  right.sort_by_key(key);
  assert_eq!(left, right, "{label}");
}

fn numeric(text: &str) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::finite(
    BigDecimal::from_str(text).expect("decimal"),
  ))
}

#[test]
fn single_key_exact_int_widths_and_null_bitmap_boundary() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // 100 rows span two 64-bit null bitmap words, mixing negative, boundary and NULL keys.
    let mut build_rows = Vec::new();
    let mut probe_rows = Vec::new();
    for i in 0..100_i64 {
      let key_b = if i == 0 || i == 63 || i == 64 || i == 99 {
        OwnedDatum::Null
      } else {
        OwnedDatum::Int4((i - 50) as i32)
      };
      let key_p = if i == 10 || i == 64 {
        OwnedDatum::Null
      } else {
        OwnedDatum::Int8(i - 50)
      };
      build_rows.push(vec![key_b, OwnedDatum::Int8(i)]);
      probe_rows.push(vec![key_p, OwnedDatum::Int8(i * 10)]);
    }
    let build_ty = vec![SqlType::Int4, SqlType::Int8];
    let probe_ty = vec![SqlType::Int8, SqlType::Int8];
    let out_ty = vec![SqlType::Int8, SqlType::Int8, SqlType::Int4, SqlType::Int8];

    for kind in [
      JoinKind::Inner,
      JoinKind::Left,
      JoinKind::Right,
      JoinKind::Full,
      JoinKind::Semi,
      JoinKind::Anti,
    ] {
      let kind_out_ty = if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        probe_ty.clone()
      } else {
        out_ty.clone()
      };
      let mut fast = PhysExec::HashJoin(Box::new(HashJoinExec::new(
        values(build_ty.clone(), build_rows.clone()),
        values(probe_ty.clone(), probe_rows.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        kind_out_ty.clone(),
      )));
      let mut fallback = PhysExec::HashJoin(Box::new(
        HashJoinExec::new(
          values(build_ty.clone(), build_rows.clone()),
          values(probe_ty.clone(), probe_rows.clone()),
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          kind,
          kind_out_ty,
        )
        .with_residual(Predicate::always(true)),
      ));
      let fast_rows = drain(&mut fast).await?;
      let fb_rows = drain(&mut fallback).await?;
      assert_same_multiset(
        fast_rows,
        fb_rows,
        &format!("single mixed Int4/Int8 {kind:?}"),
      );
    }

    // Extreme i64 / u64 / i128 / u128 / Bool / Oid / Int1 / Int2 coverage.
    let mut b_ext = vec![
      vec![OwnedDatum::Int8(i64::MIN), OwnedDatum::Text("min".into())],
      vec![OwnedDatum::Int8(i64::MAX), OwnedDatum::Text("max".into())],
      vec![OwnedDatum::Int8(-1), OwnedDatum::Text("neg1".into())],
      vec![
        OwnedDatum::Int8((1_i64 << 53) + 1),
        OwnedDatum::Text("p1".into()),
      ],
      vec![
        OwnedDatum::Int8((1_i64 << 53) + 2),
        OwnedDatum::Text("p2".into()),
      ],
    ];
    let p_ext = vec![
      vec![OwnedDatum::Int8(i64::MIN), OwnedDatum::Int4(1)],
      vec![OwnedDatum::Int8(i64::MAX), OwnedDatum::Int4(2)],
      vec![OwnedDatum::Int8((1_i64 << 53) + 1), OwnedDatum::Int4(3)],
      vec![OwnedDatum::Int8((1_i64 << 53) + 2), OwnedDatum::Int4(4)],
      vec![OwnedDatum::Int8(42), OwnedDatum::Int4(5)],
    ];
    b_ext.push(vec![OwnedDatum::Null, OwnedDatum::Text("null".into())]);
    let mut exec = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(vec![SqlType::Int8, SqlType::Text], b_ext),
      values(vec![SqlType::Int8, SqlType::Int4], p_ext),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int4, SqlType::Int8, SqlType::Text],
    )));
    let rows = drain(&mut exec).await?;
    assert_eq!(rows.len(), 4);

    // Int128(-1) vs Uint128(u128::MAX) must never falsely match.
    let b128 = vec![
      vec![
        OwnedDatum::Int128(CompactI128::new(-1)),
        OwnedDatum::Int4(1),
      ],
      vec![
        OwnedDatum::Int128(CompactI128::new(55)),
        OwnedDatum::Int4(2),
      ],
    ];
    let p128 = vec![
      vec![
        OwnedDatum::Uint128(CompactU128::new(u128::MAX)),
        OwnedDatum::Int4(10),
      ],
      vec![
        OwnedDatum::Uint128(CompactU128::new(55)),
        OwnedDatum::Int4(20),
      ],
    ];
    let mut exec128 = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(vec![SqlType::Int128, SqlType::Int4], b128),
      values(vec![SqlType::Uint128, SqlType::Int4], p128),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![
        SqlType::Uint128,
        SqlType::Int4,
        SqlType::Int128,
        SqlType::Int4,
      ],
    )));
    let rows128 = drain(&mut exec128).await?;
    assert_eq!(rows128.len(), 1);
    assert_eq!(rows128[0][1], OwnedDatum::Int4(20));
    assert_eq!(rows128[0][3], OwnedDatum::Int4(2));

    // Bool / Int1 / Int2 / Oid single-column exact integer join.
    let b_bool = vec![
      vec![OwnedDatum::Bool(true), OwnedDatum::Int4(1)],
      vec![OwnedDatum::Bool(false), OwnedDatum::Int4(0)],
      vec![OwnedDatum::Null, OwnedDatum::Int4(-1)],
    ];
    let p_bool = vec![
      vec![OwnedDatum::Bool(true), OwnedDatum::Int4(10)],
      vec![OwnedDatum::Null, OwnedDatum::Int4(20)],
    ];
    let mut exec_bool = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(vec![SqlType::Bool, SqlType::Int4], b_bool),
      values(vec![SqlType::Bool, SqlType::Int4], p_bool),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Bool, SqlType::Int4, SqlType::Bool, SqlType::Int4],
    )));
    let rows_bool = drain(&mut exec_bool).await?;
    assert_eq!(rows_bool.len(), 1);
    assert_eq!(rows_bool[0][1], OwnedDatum::Int4(10));

    let b_i1 = vec![
      vec![OwnedDatum::Int1(-7), OwnedDatum::Int4(1)],
      vec![OwnedDatum::Int1(12), OwnedDatum::Int4(2)],
    ];
    let p_i2 = vec![
      vec![OwnedDatum::Int2(-7), OwnedDatum::Int4(10)],
      vec![OwnedDatum::Int2(15), OwnedDatum::Int4(20)],
    ];
    let mut exec_i12 = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(vec![SqlType::Int1, SqlType::Int4], b_i1),
      values(vec![SqlType::Int2, SqlType::Int4], p_i2),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int2, SqlType::Int4, SqlType::Int1, SqlType::Int4],
    )));
    let rows_i12 = drain(&mut exec_i12).await?;
    assert_eq!(rows_i12.len(), 1);
    assert_eq!(rows_i12[0][1], OwnedDatum::Int4(10));

    Ok(())
  }))
}

#[test]
fn multi_key_exact_int_dense_mixed_null_sparse_and_grace_consistency() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // Mix Int4/Int8 in both orders, swapped tuples (1, 2) vs (2, 1), negatives, and NULLs.
    let mut build_rows = Vec::new();
    let mut probe_rows = Vec::new();
    for i in 0..80_i64 {
      let a = if i == 5 || i == 70 {
        OwnedDatum::Null
      } else {
        OwnedDatum::Int4(((i % 17) - 8) as i32)
      };
      let b = if i == 11 || i == 70 {
        OwnedDatum::Null
      } else {
        OwnedDatum::Int8((i % 11) - 5)
      };
      build_rows.push(vec![a, b, OwnedDatum::Int8(i)]);
      let pa = if i == 13 {
        OwnedDatum::Null
      } else {
        OwnedDatum::Int8((i % 17) - 8)
      };
      let pb = if i == 19 {
        OwnedDatum::Null
      } else {
        OwnedDatum::Int4(((i % 11) - 5) as i32)
      };
      probe_rows.push(vec![pa, pb, OwnedDatum::Int8(i * 100)]);
    }
    // Add swapped tuple that must not match (1, 2) != (2, 1).
    build_rows.push(vec![
      OwnedDatum::Int4(100),
      OwnedDatum::Int8(200),
      OwnedDatum::Int8(999),
    ]);
    probe_rows.push(vec![
      OwnedDatum::Int8(200),
      OwnedDatum::Int4(100),
      OwnedDatum::Int8(999),
    ]);

    let build_ty = vec![SqlType::Int4, SqlType::Int8, SqlType::Int8];
    let probe_ty = vec![SqlType::Int8, SqlType::Int4, SqlType::Int8];
    let out_ty = vec![
      SqlType::Int8,
      SqlType::Int4,
      SqlType::Int8,
      SqlType::Int4,
      SqlType::Int8,
      SqlType::Int8,
    ];

    // 1. In-memory vs Grace spill (directly verifies hash_batch_col == hash_of_col_slice).
    for kind in [
      JoinKind::Inner,
      JoinKind::Left,
      JoinKind::Right,
      JoinKind::Full,
    ] {
      let mut mem = PhysExec::HashJoin(Box::new(HashJoinExec::new(
        values(build_ty.clone(), build_rows.clone()),
        values(probe_ty.clone(), probe_rows.clone()),
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        kind,
        out_ty.clone(),
      )));
      let mut grace = PhysExec::HashJoin(Box::new(
        HashJoinExec::new(
          values(build_ty.clone(), build_rows.clone()),
          values(probe_ty.clone(), probe_rows.clone()),
          vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
          vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
          kind,
          out_ty.clone(),
        )
        .with_work_mem(64)
        .with_spill(hio_spill(64, &format!("mb-{kind:?}")))
        .with_probe_spill(hio_spill(64, &format!("mp-{kind:?}"))),
      ));
      let mem_rows = drain(&mut mem).await?;
      let grace_rows = drain(&mut grace).await?;
      assert_eq!(mem_rows.len(), grace_rows.len());
      assert!(!mem_rows.is_empty());
      if kind == JoinKind::Inner {
        assert!(
          !mem_rows
            .iter()
            .any(|row| row[2] == OwnedDatum::Int8(999) || row[5] == OwnedDatum::Int8(999))
        );
      }
      assert_same_multiset(mem_rows, grace_rows, &format!("multi grace {kind:?}"));
    }

    // 2. Sparse sel_row_li on both build and probe via FilterExec.
    let sparse_build = Box::new(PhysExec::Filter(FilterExec::new(
      values(build_ty.clone(), build_rows.clone()),
      Predicate::Ge(ScalarExpr::Col(2), ScalarExpr::Const(OwnedDatum::Int8(10))),
      build_ty.clone(),
    )));
    let sparse_probe = Box::new(PhysExec::Filter(FilterExec::new(
      values(probe_ty.clone(), probe_rows.clone()),
      Predicate::Ge(
        ScalarExpr::Col(2),
        ScalarExpr::Const(OwnedDatum::Int8(1000)),
      ),
      probe_ty.clone(),
    )));
    let mut sparse_fast = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      sparse_build,
      sparse_probe,
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::Inner,
      out_ty.clone(),
    )));
    let sparse_build_fb = Box::new(PhysExec::Filter(FilterExec::new(
      values(build_ty.clone(), build_rows.clone()),
      Predicate::Ge(ScalarExpr::Col(2), ScalarExpr::Const(OwnedDatum::Int8(10))),
      build_ty.clone(),
    )));
    let sparse_probe_fb = Box::new(PhysExec::Filter(FilterExec::new(
      values(probe_ty.clone(), probe_rows.clone()),
      Predicate::Ge(
        ScalarExpr::Col(2),
        ScalarExpr::Const(OwnedDatum::Int8(1000)),
      ),
      probe_ty.clone(),
    )));
    let mut sparse_fb = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        sparse_build_fb,
        sparse_probe_fb,
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        JoinKind::Inner,
        out_ty.clone(),
      )
      .with_residual(Predicate::always(true)),
    ));
    let sparse_rows = drain(&mut sparse_fast).await?;
    let sparse_fb_rows = drain(&mut sparse_fb).await?;
    assert_eq!(sparse_rows.len(), sparse_fb_rows.len());
    assert!(!sparse_rows.is_empty());
    assert!(
      sparse_rows
        .iter()
        .all(|row| matches!((&row[2], &row[5]), (OwnedDatum::Int8(p), OwnedDatum::Int8(b)) if *p >= 1000 && *b >= 10))
    );
    assert_same_multiset(sparse_rows, sparse_fb_rows, "sparse multi Int4/Int8");

    // 3. Dense no-null (Int4, Int4), (Int8, Int8), (Int4, Int8), (Int8, Int4) + 3-col mixed.
    let b_3: Vec<DataRow> = (0..40_i32)
      .map(|i| {
        vec![
          OwnedDatum::Int2((i % 5) as i16),
          OwnedDatum::Int4(i % 7),
          OwnedDatum::Int8(i64::from(i % 3)),
        ]
      })
      .collect();
    let p_3: Vec<DataRow> = (0..40_i32)
      .map(|i| {
        vec![
          OwnedDatum::Int8(i64::from(i % 5)),
          OwnedDatum::Int8(i64::from(i % 7)),
          OwnedDatum::Int4(i % 3),
        ]
      })
      .collect();
    let mut fast_3 = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(
        vec![SqlType::Int2, SqlType::Int4, SqlType::Int8],
        b_3.clone(),
      ),
      values(
        vec![SqlType::Int8, SqlType::Int8, SqlType::Int4],
        p_3.clone(),
      ),
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1), ScalarExpr::Col(2)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1), ScalarExpr::Col(2)],
      JoinKind::Inner,
      vec![
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int4,
        SqlType::Int2,
        SqlType::Int4,
        SqlType::Int8,
      ],
    )));
    let mut grace_3 = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        values(vec![SqlType::Int2, SqlType::Int4, SqlType::Int8], b_3),
        values(vec![SqlType::Int8, SqlType::Int8, SqlType::Int4], p_3),
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1), ScalarExpr::Col(2)],
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1), ScalarExpr::Col(2)],
        JoinKind::Inner,
        vec![
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int4,
          SqlType::Int2,
          SqlType::Int4,
          SqlType::Int8,
        ],
      )
      .with_work_mem(64)
      .with_spill(hio_spill(64, "3cb"))
      .with_probe_spill(hio_spill(64, "3cp")),
    ));
    let rows_3 = drain(&mut fast_3).await?;
    let grace_rows_3 = drain(&mut grace_3).await?;
    assert_eq!(rows_3.len(), grace_rows_3.len());
    assert!(!rows_3.is_empty());
    assert_same_multiset(rows_3, grace_rows_3, "3-col mixed grace");

    Ok(())
  }))
}

#[test]
fn non_integer_date_timestamp_mixed_numeric_and_non_binary_collation() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // Mixed Int8 / Float8 / Numeric join uses unified domain hashing.
    let b_mix = vec![
      vec![OwnedDatum::Int8(5), OwnedDatum::Text("i5".into())],
      vec![OwnedDatum::Int8(0), OwnedDatum::Text("i0".into())],
      vec![OwnedDatum::Null, OwnedDatum::Text("n".into())],
    ];
    let p_mix = vec![
      vec![OwnedDatum::Float8(5.0), OwnedDatum::Int4(1)],
      vec![OwnedDatum::Float8(-0.0), OwnedDatum::Int4(2)],
      vec![OwnedDatum::Float8(9.5), OwnedDatum::Int4(3)],
    ];
    let mut exec_mix = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(vec![SqlType::Int8, SqlType::Text], b_mix),
      values(vec![SqlType::Float8, SqlType::Int4], p_mix),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Float8, SqlType::Int4, SqlType::Int8, SqlType::Text],
    )));
    let mix_rows = drain(&mut exec_mix).await?;
    assert_eq!(mix_rows.len(), 2);

    // Date join (both in-memory and Grace spill).
    let b_date: Vec<DataRow> = (10_000..10_050_i32)
      .map(|d| {
        vec![
          if d == 10_010 {
            OwnedDatum::Null
          } else {
            OwnedDatum::Date(d)
          },
          OwnedDatum::Int4(d),
        ]
      })
      .collect();
    let p_date: Vec<DataRow> = (10_025..10_075_i32)
      .map(|d| vec![OwnedDatum::Date(d), OwnedDatum::Int4(d)])
      .collect();
    let mut date_mem = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(vec![SqlType::Date, SqlType::Int4], b_date.clone()),
      values(vec![SqlType::Date, SqlType::Int4], p_date.clone()),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Date, SqlType::Int4, SqlType::Date, SqlType::Int4],
    )));
    let mut date_grace = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        values(vec![SqlType::Date, SqlType::Int4], b_date),
        values(vec![SqlType::Date, SqlType::Int4], p_date),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Inner,
        vec![SqlType::Date, SqlType::Int4, SqlType::Date, SqlType::Int4],
      )
      .with_work_mem(64)
      .with_spill(hio_spill(64, "dateb"))
      .with_probe_spill(hio_spill(64, "datep")),
    ));
    let date_mem_rows = drain(&mut date_mem).await?;
    let date_grace_rows = drain(&mut date_grace).await?;
    assert_eq!(date_mem_rows.len(), 25);
    assert_same_multiset(date_mem_rows, date_grace_rows, "date grace");

    // Timestamp join.
    let ts1 = Timestamp::from_second(1_700_000_000)?;
    let ts2 = Timestamp::from_second(1_700_000_001)?;
    let ts3 = Timestamp::from_second(1_700_000_002)?;
    let mut ts_exec = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(
        vec![SqlType::Timestamp, SqlType::Int4],
        vec![
          vec![OwnedDatum::Timestamp(ts1), OwnedDatum::Int4(1)],
          vec![OwnedDatum::Timestamp(ts2), OwnedDatum::Int4(2)],
        ],
      ),
      values(
        vec![SqlType::Timestamp, SqlType::Int4],
        vec![
          vec![OwnedDatum::Timestamp(ts2), OwnedDatum::Int4(20)],
          vec![OwnedDatum::Timestamp(ts3), OwnedDatum::Int4(30)],
        ],
      ),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![
        SqlType::Timestamp,
        SqlType::Int4,
        SqlType::Timestamp,
        SqlType::Int4,
      ],
    )));
    let ts_rows = drain(&mut ts_exec).await?;
    assert_eq!(ts_rows.len(), 1);
    assert_eq!(ts_rows[0][1], OwnedDatum::Int4(20));

    // Non-binary collation disables the runtime filter safely.
    let mut nb_exec = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        values(
          vec![SqlType::Text, SqlType::Int4],
          vec![vec![OwnedDatum::Text("abc".into()), OwnedDatum::Int4(1)]],
        ),
        values(
          vec![SqlType::Text, SqlType::Int4],
          vec![vec![OwnedDatum::Text("abc".into()), OwnedDatum::Int4(2)]],
        ),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Inner,
        vec![SqlType::Text, SqlType::Int4, SqlType::Text, SqlType::Int4],
      )
      .with_collation_is_binary(false),
    ));
    let nb_rows = drain(&mut nb_exec).await?;
    assert_eq!(nb_rows.len(), 1);

    Ok(())
  }))
}

#[test]
fn runtime_filter_direct_hash_unified_and_exact_consistency() -> TestResult {
  // ExactInt mode distinguishes integers wider than 53-bit f64 mantissa and matches cross-width.
  let wide1 = OwnedDatum::Int8((1_i64 << 53) + 1);
  let wide2 = OwnedDatum::Int8((1_i64 << 53) + 2);
  let rf_exact = RuntimeFilter::build_with_null_datum_exact(
    [OwnedDatum::Int4(42), OwnedDatum::Int8(-7), wide1.clone()]
      .iter()
      .map(OwnedDatum::as_datum),
    SqlType::Int8,
    false,
  )?;
  assert!(rf_exact.is_enabled());
  assert!(rf_exact.may_contain(&OwnedDatum::Int8(42), SqlType::Int8));
  assert!(rf_exact.may_contain(&OwnedDatum::Int4(42), SqlType::Int4));
  assert!(rf_exact.may_contain(&OwnedDatum::Uint8(42), SqlType::Uint8));
  assert!(rf_exact.may_contain(&OwnedDatum::Int2(-7), SqlType::Int2));
  assert!(rf_exact.may_contain(&wide1, SqlType::Int8));
  assert!(!rf_exact.may_contain(&wide2, SqlType::Int8));
  assert!(rf_exact.may_contain(&OwnedDatum::Null, SqlType::Int8));

  // Unified mode agrees across Int8 / Float8 / Numeric / -0.0 / NaN and Date / Time / Timestamp.
  let rf_unified = RuntimeFilter::build(
    &[OwnedDatum::Int8(5), OwnedDatum::Float8(-0.0)],
    SqlType::Unknown,
    true,
  )?;
  assert!(rf_unified.may_contain(&OwnedDatum::Float8(5.0), SqlType::Float8));
  assert!(rf_unified.may_contain(&numeric("5.00"), SqlType::Numeric));
  assert!(rf_unified.may_contain(&OwnedDatum::Int4(5), SqlType::Int4));
  assert!(rf_unified.may_contain(&OwnedDatum::Float8(0.0), SqlType::Float8));
  assert!(!rf_unified.may_contain(&OwnedDatum::Int8(6), SqlType::Int8));

  // Date / Time / Timestamp blob roundtrip agrees with canonical_hash.
  let ts = Timestamp::from_second(1_700_000_123)?;
  let date_keys: Vec<OwnedDatum> = (100..200_i32).map(OwnedDatum::Date).collect();
  let rf_date = RuntimeFilter::build(&date_keys, SqlType::Date, true)?;
  let blob = rf_date.to_blob().expect("date blob");
  let present_hash = canonical_hash(&OwnedDatum::Date(150), SqlType::Date).expect("hash");
  let absent_hash = canonical_hash(&OwnedDatum::Date(9_999), SqlType::Date).expect("hash");
  assert_eq!(probe_blob(&blob, present_hash), Some(true));
  assert_eq!(probe_blob(&blob, absent_hash), Some(false));

  let rf_ts = RuntimeFilter::build(&[OwnedDatum::Timestamp(ts)], SqlType::Timestamp, true)?;
  let ts_blob = rf_ts.to_blob().expect("ts blob");
  let ts_hash = canonical_hash(&OwnedDatum::Timestamp(ts), SqlType::Timestamp).expect("ts hash");
  assert_eq!(probe_blob(&ts_blob, ts_hash), Some(true));

  let rf_time = RuntimeFilter::build(&[OwnedDatum::Time(12_345_678)], SqlType::Time, true)?;
  let time_blob = rf_time.to_blob().expect("time blob");
  let time_hash = canonical_hash(&OwnedDatum::Time(12_345_678), SqlType::Time).expect("time hash");
  assert_eq!(probe_blob(&time_blob, time_hash), Some(true));

  // Large Date build uses Bf8 and preserves direct hash roundtrip.
  let big_dates: Vec<OwnedDatum> = (0..(MAX_BLOOM_KEY_CNT + 1_000) as i32)
    .map(OwnedDatum::Date)
    .collect();
  let rf_big = RuntimeFilter::build(&big_dates, SqlType::Date, true)?;
  assert_eq!(rf_big.to_blob().expect("bf8 blob")[0], BLOB_BF8);
  assert!(rf_big.may_contain(&OwnedDatum::Date(12_345), SqlType::Date));
  assert!(!rf_big.may_contain(&OwnedDatum::Date(-9_999_999), SqlType::Date));

  // NULL build still forbids ANTI shortcut.
  let rf_null = RuntimeFilter::build_with_null_datum_exact(
    [OwnedDatum::Int4(1), OwnedDatum::Null]
      .iter()
      .map(OwnedDatum::as_datum),
    SqlType::Int4,
    true,
  )?;
  assert!(rf_null.forbids_anti_shortcut());
  assert!(!rf_null.may_skip_anti(&OwnedDatum::Int4(999), SqlType::Int4));

  Ok(())
}
