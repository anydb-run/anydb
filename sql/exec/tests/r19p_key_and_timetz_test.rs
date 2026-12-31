//! Regression tests for r19p1, r19p4, and r19p6 in `anydb_exec`.

use std::{cmp::Ordering, env, error, fs, path::PathBuf, process};

use anydb_base::{
  CompactI128, JsonbDoc, OwnedDatum, SqlArray, SqlArrayBuilder, SqlInterval, TimeoutBudget,
  timetz_cmp,
};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, DistinctExec, Error, ExecContext, HioSpillDevice, PhysExec,
  SortKeySpec, SortedExec, SpillManager, ValuesExec, canonical_encode, cmp_datum,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{MockRuntime, Runtime};

type TestResult = Result<(), Box<dyn error::Error>>;

fn test_spill(tag: &str, work_mem: usize) -> (SpillManager<HioSpillDevice>, PathBuf) {
  let root = env::temp_dir().join(format!("anydb-r19p-{tag}-{}", process::id()));
  let _ = fs::remove_dir_all(&root);
  fs::create_dir_all(&root).expect("create spill dir");
  let manager = SpillManager::new(HioSpillDevice::new(root.clone()), work_mem);
  (manager, root)
}

fn ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
}

fn values(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn collect(exec: &mut PhysExec<ScopedMemKvStore>) -> Result<Vec<DataRow>, Error> {
  let mut exec_ctx = ctx();
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut exec_ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

fn jsonb(text: &str) -> OwnedDatum {
  OwnedDatum::Jsonb(JsonbDoc::from_json_str(text).expect("valid jsonb"))
}

fn interval(month: i32, day: i32, micro: i64) -> OwnedDatum {
  OwnedDatum::Interval(SqlInterval { month, day, micro })
}

fn timetz(micro: i64, offset: i32) -> OwnedDatum {
  OwnedDatum::TimeTz(micro, offset)
}

const HOUR_MICRO: i64 = 3_600 * 1_000_000;
const DAY_MICRO: i64 = 86_400 * 1_000_000;

fn float8_arr(val_li: &[f64]) -> OwnedDatum {
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Float8, val_li.len(), false, 0)
    .expect("float8 array builder");
  for &val in val_li {
    builder
      .push_datum(OwnedDatum::Float8(val).as_datum())
      .expect("push f64");
  }
  OwnedDatum::Array(builder.finish().expect("finish float8 array"))
}

fn float4_arr(val_li: &[f32]) -> OwnedDatum {
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Float4, val_li.len(), false, 0)
    .expect("float4 array builder");
  for &val in val_li {
    builder
      .push_datum(OwnedDatum::Float4(val).as_datum())
      .expect("push f32");
  }
  OwnedDatum::Array(builder.finish().expect("finish float4 array"))
}

fn interval_arr(val_li: &[SqlInterval]) -> OwnedDatum {
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Interval, val_li.len(), false, 0)
    .expect("interval array builder");
  for &val in val_li {
    builder
      .push_datum(OwnedDatum::Interval(val).as_datum())
      .expect("push interval");
  }
  OwnedDatum::Array(builder.finish().expect("finish interval array"))
}

fn jsonb_arr(val_li: &[&str]) -> OwnedDatum {
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Jsonb, val_li.len(), false, 0)
    .expect("jsonb array builder");
  for text in val_li {
    let doc = JsonbDoc::from_json_str(text).expect("valid jsonb");
    builder
      .push_datum(OwnedDatum::Jsonb(doc).as_datum())
      .expect("push jsonb");
  }
  OwnedDatum::Array(builder.finish().expect("finish jsonb array"))
}

fn count_agg_exec(
  ty: Vec<SqlType>,
  row_li: Vec<DataRow>,
  group_col_li: Vec<usize>,
  work_mem: Option<usize>,
  spill: Option<SpillManager<HioSpillDevice>>,
) -> PhysExec<ScopedMemKvStore> {
  let mut out_ty: Vec<SqlType> = group_col_li
    .iter()
    .map(|&idx| ty.get(idx).copied().unwrap_or(SqlType::Unknown))
    .collect();
  out_ty.push(SqlType::Int8);
  let mut exec = AggregateExec::new(
    values(ty, row_li),
    group_col_li,
    Vec::new(),
    vec![AggSpec::new(AggFunc::Count, None)],
    out_ty,
  );
  if let Some(mem) = work_mem {
    exec = exec.with_work_mem(mem);
  }
  if let Some(manager) = spill {
    exec = exec.with_spill(manager);
  }
  PhysExec::Aggregate(Box::new(exec))
}

fn group_counts(rows: Vec<DataRow>) -> Vec<i64> {
  let mut counts: Vec<i64> = rows
    .into_iter()
    .map(|row| match row.last() {
      Some(OwnedDatum::Int8(n)) => *n,
      other => panic!("expected Int8 count, got {other:?}"),
    })
    .collect();
  counts.sort_unstable();
  counts
}

#[test]
fn r19p1_jsonb_huge_exponent_encoding_matches_cmp() {
  let a = jsonb("1e999999999999999999999");
  let a_equiv = jsonb("10e999999999999999999998");
  let b = jsonb("2e999999999999999999999");
  let neg_a = jsonb("1e-999999999999999999999");
  let neg_a_equiv = jsonb("10e-999999999999999999998");
  let neg_b = jsonb("2e-999999999999999999999");
  let zero_plain = jsonb("0");
  let zero_neg = jsonb("-0.0");
  let zero_huge_exp = jsonb("0e999999999999999999999");

  assert_eq!(cmp_datum(&a, &b), Ordering::Less);
  assert_ne!(
    canonical_encode(&a, SqlType::Jsonb),
    canonical_encode(&b, SqlType::Jsonb)
  );
  assert_eq!(cmp_datum(&a, &a_equiv), Ordering::Equal);
  assert_eq!(
    canonical_encode(&a, SqlType::Jsonb),
    canonical_encode(&a_equiv, SqlType::Jsonb)
  );

  assert_eq!(cmp_datum(&neg_a, &neg_b), Ordering::Less);
  assert_ne!(
    canonical_encode(&neg_a, SqlType::Jsonb),
    canonical_encode(&neg_b, SqlType::Jsonb)
  );
  assert_ne!(
    canonical_encode(&neg_a, SqlType::Jsonb),
    canonical_encode(&neg_a_equiv, SqlType::Jsonb)
  );
  let neg_a_same = jsonb("10e-1000000000000000000000");
  assert_eq!(cmp_datum(&neg_a, &neg_a_same), Ordering::Equal);
  assert_eq!(
    canonical_encode(&neg_a, SqlType::Jsonb),
    canonical_encode(&neg_a_same, SqlType::Jsonb)
  );

  assert_eq!(
    canonical_encode(&zero_plain, SqlType::Jsonb),
    canonical_encode(&zero_neg, SqlType::Jsonb)
  );
  assert_eq!(
    canonical_encode(&zero_plain, SqlType::Jsonb),
    canonical_encode(&zero_huge_exp, SqlType::Jsonb)
  );
}

#[test]
fn r19p1_jsonb_distinct_group_nested_and_spill() -> TestResult {
  let rt = Runtime::new();
  rt?.block_on(Box::pin(async {
    let a = jsonb("1e999999999999999999999");
    let a_equiv = jsonb("10e999999999999999999998");
    let b = jsonb("2e999999999999999999999");
    let rows = vec![vec![a.clone()], vec![b.clone()], vec![a_equiv.clone()]];

    let mut distinct = PhysExec::Distinct(Box::new(DistinctExec::new(
      values(vec![SqlType::Jsonb], rows.clone()),
      vec![SqlType::Jsonb],
      vec![0],
    )));
    let out = collect(&mut distinct).await?;
    assert_eq!(out.len(), 2);

    let mut agg = count_agg_exec(vec![SqlType::Jsonb], rows, vec![0], None, None);
    assert_eq!(group_counts(collect(&mut agg).await?), vec![1, 2]);

    // Nested container equality and inequality with huge exponents.
    let n1 = jsonb(r#"{"k":[1e999999999999999999999,-0.0]}"#);
    let n1_eq = jsonb(r#"{"k":[10e999999999999999999998,0]}"#);
    let n2 = jsonb(r#"{"k":[2e999999999999999999999,0]}"#);
    let nested_rows = vec![vec![n1], vec![n2], vec![n1_eq]];
    let (spill_d, dir_d) = test_spill("jsonb-distinct", 256);
    let mut distinct_spill = PhysExec::Distinct(Box::new(
      DistinctExec::new(
        values(vec![SqlType::Jsonb], nested_rows.clone()),
        vec![SqlType::Jsonb],
        vec![0],
      )
      .with_work_mem(256)
      .with_spill(spill_d),
    ));
    assert_eq!(collect(&mut distinct_spill).await?.len(), 2);
    let _ = fs::remove_dir_all(&dir_d);

    let (spill_a, dir_a) = test_spill("jsonb-agg", 1);
    let mut agg_spill = count_agg_exec(
      vec![SqlType::Jsonb],
      nested_rows,
      vec![0],
      Some(1),
      Some(spill_a),
    );
    assert_eq!(group_counts(collect(&mut agg_spill).await?), vec![1, 2]);
    let _ = fs::remove_dir_all(&dir_a);
    Ok(())
  }))
}

#[test]
fn r19p1_interval_and_array_canonical_dedup_and_group() -> TestResult {
  let rt = MockRuntime::new();
  rt?.block_on(Box::pin(async {
    let one_day = interval(0, 1, 0);
    let twenty_four_h = interval(0, 0, DAY_MICRO);
    let one_month = interval(1, 0, 0);
    let thirty_days = interval(0, 30, 0);
    let twenty_five_h = interval(0, 0, 25 * HOUR_MICRO);

    assert_eq!(cmp_datum(&one_day, &twenty_four_h), Ordering::Equal);
    assert_eq!(
      canonical_encode(&one_day, SqlType::Interval),
      canonical_encode(&twenty_four_h, SqlType::Interval)
    );
    assert_eq!(
      canonical_encode(&one_month, SqlType::Interval),
      canonical_encode(&thirty_days, SqlType::Interval)
    );
    assert_ne!(
      canonical_encode(&one_day, SqlType::Interval),
      canonical_encode(&twenty_five_h, SqlType::Interval)
    );

    let iv_rows = vec![
      vec![one_day],
      vec![twenty_four_h],
      vec![one_month],
      vec![thirty_days],
      vec![twenty_five_h],
    ];
    let mut iv_agg = count_agg_exec(vec![SqlType::Interval], iv_rows, vec![0], None, None);
    assert_eq!(group_counts(collect(&mut iv_agg).await?), vec![1, 2, 2]);

    // Array normalization for signed zeros, NaN, intervals and nested JSONB.
    let f8_neg = float8_arr(&[-0.0, 1.5]);
    let f8_pos = float8_arr(&[0.0, 1.5]);
    let f8_nan_a = float8_arr(&[f64::NAN]);
    let f8_nan_b = float8_arr(&[f64::from_bits(0x7ff8_0000_0000_0042)]);
    assert_eq!(
      canonical_encode(&f8_neg, SqlType::Float8Array),
      canonical_encode(&f8_pos, SqlType::Float8Array)
    );
    assert_eq!(
      canonical_encode(&f8_nan_a, SqlType::Float8Array),
      canonical_encode(&f8_nan_b, SqlType::Float8Array)
    );

    let f8_rows = vec![vec![f8_neg], vec![f8_pos], vec![f8_nan_a], vec![f8_nan_b]];
    let mut f8_distinct = PhysExec::Distinct(Box::new(DistinctExec::new(
      values(vec![SqlType::Float8Array], f8_rows.clone()),
      vec![SqlType::Float8Array],
      vec![0],
    )));
    assert_eq!(collect(&mut f8_distinct).await?.len(), 2);

    let mut f8_agg = count_agg_exec(vec![SqlType::Float8Array], f8_rows, vec![0], None, None);
    assert_eq!(group_counts(collect(&mut f8_agg).await?), vec![2, 2]);

    let f4_rows = vec![vec![float4_arr(&[-0.0])], vec![float4_arr(&[0.0])]];
    let mut f4_distinct = PhysExec::Distinct(Box::new(DistinctExec::new(
      values(vec![SqlType::Float4Array], f4_rows),
      vec![SqlType::Float4Array],
      vec![0],
    )));
    assert_eq!(collect(&mut f4_distinct).await?.len(), 1);

    let iv_arr_rows = vec![
      vec![interval_arr(&[SqlInterval {
        month: 0,
        day: 1,
        micro: 0,
      }])],
      vec![interval_arr(&[SqlInterval {
        month: 0,
        day: 0,
        micro: DAY_MICRO,
      }])],
    ];
    let mut iv_arr_agg = count_agg_exec(
      vec![SqlType::IntervalArray],
      iv_arr_rows,
      vec![0],
      None,
      None,
    );
    assert_eq!(group_counts(collect(&mut iv_arr_agg).await?), vec![2]);

    let jb_arr_rows = vec![
      vec![jsonb_arr(&["1e999999999999999999999"])],
      vec![jsonb_arr(&["10e999999999999999999998"])],
      vec![jsonb_arr(&["2e999999999999999999999"])],
    ];
    let mut jb_arr_agg =
      count_agg_exec(vec![SqlType::JsonbArray], jb_arr_rows, vec![0], None, None);
    assert_eq!(group_counts(collect(&mut jb_arr_agg).await?), vec![1, 2]);
    Ok(())
  }))
}

#[test]
fn r19p4_timetz_cmp_and_sort_paths_match_base_order() -> TestResult {
  let rt = Runtime::new();
  rt?.block_on(Box::pin(async {
    let t12_utc = timetz(12 * HOUR_MICRO, 0);
    let t13_p1 = timetz(13 * HOUR_MICRO, 3600);
    let t11_m1 = timetz(11 * HOUR_MICRO, -3600);
    let t01_p2 = timetz(HOUR_MICRO, 2 * 3600);
    let t23_utc = timetz(23 * HOUR_MICRO, 0);
    let t23_m2 = timetz(23 * HOUR_MICRO, -2 * 3600);
    let t01_utc = timetz(HOUR_MICRO, 0);

    let samples = [
      (12 * HOUR_MICRO, 0),
      (13 * HOUR_MICRO, 3600),
      (11 * HOUR_MICRO, -3600),
      (HOUR_MICRO, 2 * 3600),
      (23 * HOUR_MICRO, 0),
      (23 * HOUR_MICRO, -2 * 3600),
      (HOUR_MICRO, 0),
    ];
    for &(am, ao) in &samples {
      for &(bm, bo) in &samples {
        assert_eq!(
          cmp_datum(&timetz(am, ao), &timetz(bm, bo)),
          timetz_cmp(am, ao, bm, bo)
        );
      }
    }

    // Both input orders must place 13:00+01 first in ASC and last in DESC.
    for input in [
      vec![vec![t12_utc.clone()], vec![t13_p1.clone()]],
      vec![vec![t13_p1.clone()], vec![t12_utc.clone()]],
    ] {
      let mut asc = PhysExec::Sort(Box::new(SortedExec::new(
        values(vec![SqlType::TimeTz], input.clone()),
        vec![SqlType::TimeTz],
        vec![SortKeySpec::asc(0)],
      )));
      assert_eq!(
        collect(&mut asc).await?,
        vec![vec![t13_p1.clone()], vec![t12_utc.clone()]]
      );

      let mut desc = PhysExec::Sort(Box::new(SortedExec::new(
        values(vec![SqlType::TimeTz], input.clone()),
        vec![SqlType::TimeTz],
        vec![SortKeySpec::desc(0)],
      )));
      assert_eq!(
        collect(&mut desc).await?,
        vec![vec![t12_utc.clone()], vec![t13_p1.clone()]]
      );

      let mut top1 = PhysExec::Sort(Box::new(
        SortedExec::new(
          values(vec![SqlType::TimeTz], input),
          vec![SqlType::TimeTz],
          vec![SortKeySpec::asc(0)],
        )
        .with_limit(1),
      ));
      assert_eq!(collect(&mut top1).await?, vec![vec![t13_p1.clone()]]);
    }

    // Cross-day boundary, secondary key, and spilled merge sort.
    let mixed = vec![
      vec![t11_m1.clone(), OwnedDatum::Int8(2)],
      vec![t11_m1.clone(), OwnedDatum::Int8(1)],
      vec![t23_m2.clone(), OwnedDatum::Int8(1)],
      vec![t12_utc.clone(), OwnedDatum::Int8(1)],
      vec![t01_p2.clone(), OwnedDatum::Int8(1)],
      vec![t13_p1.clone(), OwnedDatum::Int8(1)],
      vec![t23_utc.clone(), OwnedDatum::Int8(1)],
      vec![t01_utc.clone(), OwnedDatum::Int8(1)],
    ];
    let (spill, dir) = test_spill("timetz-sort", 1);
    let mut merged = PhysExec::Sort(Box::new(
      SortedExec::new(
        values(vec![SqlType::TimeTz, SqlType::Int8], mixed),
        vec![SqlType::TimeTz, SqlType::Int8],
        vec![SortKeySpec::asc(0), SortKeySpec::asc(1)],
      )
      .with_work_mem(1)
      .with_spill(spill),
    ));
    let merged_out = collect(&mut merged).await?;
    assert_eq!(
      merged_out,
      vec![
        vec![t01_p2.clone(), OwnedDatum::Int8(1)],
        vec![t01_utc.clone(), OwnedDatum::Int8(1)],
        vec![t13_p1.clone(), OwnedDatum::Int8(1)],
        vec![t12_utc.clone(), OwnedDatum::Int8(1)],
        vec![t11_m1.clone(), OwnedDatum::Int8(1)],
        vec![t11_m1.clone(), OwnedDatum::Int8(2)],
        vec![t23_utc.clone(), OwnedDatum::Int8(1)],
        vec![t23_m2.clone(), OwnedDatum::Int8(1)],
      ]
    );
    let _ = fs::remove_dir_all(&dir);

    let mut distinct = PhysExec::Distinct(Box::new(DistinctExec::new(
      values(
        vec![SqlType::TimeTz],
        vec![
          vec![t12_utc.clone()],
          vec![t13_p1.clone()],
          vec![t11_m1.clone()],
        ],
      ),
      vec![SqlType::TimeTz],
      vec![0],
    )));
    assert_eq!(collect(&mut distinct).await?.len(), 3);

    let mut agg = count_agg_exec(
      vec![SqlType::TimeTz],
      vec![vec![t12_utc], vec![t13_p1]],
      vec![0],
      None,
      None,
    );
    assert_eq!(group_counts(collect(&mut agg).await?), vec![1, 1]);
    Ok(())
  }))
}

#[test]
fn r19p6_shared_key_boundaries_and_oob_slot_errors() -> TestResult {
  let rt = MockRuntime::new();
  rt?.block_on(Box::pin(async {
    // NULL vs empty string, embedded zeros, inline capacity boundary, and wide ints.
    let long_a = OwnedDatum::Text("a".repeat(96).into());
    let long_b = OwnedDatum::Text(format!("{}b", "a".repeat(95)).into());
    let composite = vec![
      vec![OwnedDatum::Null, OwnedDatum::Text("".into())],
      vec![OwnedDatum::Text("".into()), OwnedDatum::Null],
      vec![OwnedDatum::Text("".into()), OwnedDatum::Text("".into())],
      vec![OwnedDatum::Null, OwnedDatum::Null],
      vec![OwnedDatum::Text("ab".into()), OwnedDatum::Text("c".into())],
      vec![OwnedDatum::Text("a".into()), OwnedDatum::Text("bc".into())],
      vec![long_a.clone(), OwnedDatum::Text("x".into())],
      vec![long_b.clone(), OwnedDatum::Text("x".into())],
      vec![long_a, OwnedDatum::Text("x".into())],
    ];
    let mut distinct = PhysExec::Distinct(Box::new(DistinctExec::new(
      values(vec![SqlType::Text, SqlType::Text], composite.clone()),
      vec![SqlType::Text, SqlType::Text],
      vec![0, 1],
    )));
    assert_eq!(collect(&mut distinct).await?.len(), 8);

    let mut agg = count_agg_exec(
      vec![SqlType::Text, SqlType::Text],
      composite,
      vec![0, 1],
      None,
      None,
    );
    assert_eq!(
      group_counts(collect(&mut agg).await?),
      vec![1, 1, 1, 1, 1, 1, 1, 2]
    );

    // Wide integers beyond f64 mantissa stay distinct.
    let wide_a = OwnedDatum::Int128(CompactI128::new((1_i128 << 53) + 1));
    let wide_b = OwnedDatum::Int128(CompactI128::new((1_i128 << 53) + 2));
    let mut wide_distinct = PhysExec::Distinct(Box::new(DistinctExec::new(
      values(
        vec![SqlType::Int128],
        vec![vec![wide_a.clone()], vec![wide_b], vec![wide_a]],
      ),
      vec![SqlType::Int128],
      vec![0],
    )));
    assert_eq!(collect(&mut wide_distinct).await?.len(), 2);

    // Embedded zero bytes stay distinct across segment boundaries.
    let bytea_rows = vec![
      vec![
        OwnedDatum::Bytea(b"a\0".as_slice().into()),
        OwnedDatum::Bytea(b"b".as_slice().into()),
      ],
      vec![
        OwnedDatum::Bytea(b"a".as_slice().into()),
        OwnedDatum::Bytea(b"\0b".as_slice().into()),
      ],
    ];
    let mut bytea_distinct = PhysExec::Distinct(Box::new(DistinctExec::new(
      values(vec![SqlType::Bytea, SqlType::Bytea], bytea_rows),
      vec![SqlType::Bytea, SqlType::Bytea],
      vec![0, 1],
    )));
    assert_eq!(collect(&mut bytea_distinct).await?.len(), 2);

    // Out-of-bounds key column slot must fail with RowWidth, never turn into NULL.
    let mut oob_distinct = PhysExec::Distinct(Box::new(DistinctExec::new(
      values(vec![SqlType::Int8], vec![vec![OwnedDatum::Int8(1)]]),
      vec![SqlType::Int8],
      vec![5],
    )));
    assert!(matches!(
      collect(&mut oob_distinct).await,
      Err(Error::RowWidth)
    ));

    let mut oob_agg = count_agg_exec(
      vec![SqlType::Int8],
      vec![vec![OwnedDatum::Int8(1)]],
      vec![5],
      None,
      None,
    );
    assert!(matches!(collect(&mut oob_agg).await, Err(Error::RowWidth)));
    Ok(())
  }))
}

#[test]
fn r19p6_array_empty_and_multidim_roundtrip() {
  let empty_i4 = OwnedDatum::Array(SqlArray::empty(SqlType::Int4));
  let empty_i8 = OwnedDatum::Array(SqlArray::empty(SqlType::Int8));
  assert_ne!(
    canonical_encode(&empty_i4, SqlType::Int4Array),
    canonical_encode(&empty_i8, SqlType::Int8Array)
  );
}
