//! Tests for `r27p2`: multi-key `HashJoinExec` `RuntimeFilter` batch probing,
//! `key0` pre-filtering, `probe_chunk_general` batch probing, and zero-`Datum`
//! `IntSlice` equality fast paths with `NULL`, mixed-width, selection-vector,
//! and fan-out resume boundaries.

use std::{env, error, fs, iter::repeat_n, process};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  DEFAULT_CHUNK_ROW_CNT, DataRow, Error, ExecContext, FilterExec, HashJoinExec, HioSpillDevice,
  JoinKind, PhysExec, Predicate, ScalarExpr, SpillManager, ValuesExec,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::Runtime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
}

fn values(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

fn hio_spill(work_mem: usize, tag: &str) -> SpillManager<HioSpillDevice> {
  let root = env::temp_dir().join(format!("anydb-r27p2-spill-{}-{tag}", process::id()));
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
    OwnedDatum::Int4(v) => (1, format!("{v:+012}")),
    OwnedDatum::Int8(v) => (2, format!("{v:+022}")),
    OwnedDatum::Uint8(v) => (3, format!("{v:022}")),
    OwnedDatum::Text(v) => (4, v.to_string()),
    other => (5, format!("{other:?}")),
  }
}

fn assert_same_multiset(mut left: Vec<DataRow>, mut right: Vec<DataRow>, label: &str) {
  let key = |row: &DataRow| row.iter().map(datum_key).collect::<Vec<_>>();
  left.sort_by_key(key);
  right.sort_by_key(key);
  assert_eq!(left, right, "{label}");
}

fn reference_join(
  build_rows: &[DataRow],
  probe_rows: &[DataRow],
  key_idx_li: &[(usize, usize)],
  kind: JoinKind,
) -> Vec<DataRow> {
  let build_width = build_rows.first().map_or(0, Vec::len);
  let eq = |p: &OwnedDatum, b: &OwnedDatum| match (p, b) {
    (OwnedDatum::Null, _) | (_, OwnedDatum::Null) => false,
    (OwnedDatum::Int4(a), OwnedDatum::Int8(b)) => i64::from(*a) == *b,
    (OwnedDatum::Int8(a), OwnedDatum::Int4(b)) => *a == i64::from(*b),
    (OwnedDatum::Int8(a), OwnedDatum::Uint8(b)) => *a >= 0 && (*a as u64) == *b,
    (OwnedDatum::Uint8(a), OwnedDatum::Int8(b)) => *b >= 0 && *a == (*b as u64),
    (a, b) => a == b,
  };
  let mut matched_build = vec![false; build_rows.len()];
  let mut out = Vec::new();
  for p_row in probe_rows {
    let mut found = false;
    for (b_idx, b_row) in build_rows.iter().enumerate() {
      if key_idx_li
        .iter()
        .all(|&(pc, bc)| eq(&p_row[pc], &b_row[bc]))
      {
        found = true;
        matched_build[b_idx] = true;
        if matches!(
          kind,
          JoinKind::Inner | JoinKind::Left | JoinKind::Right | JoinKind::Full
        ) {
          let mut joined = p_row.clone();
          joined.extend(b_row.iter().cloned());
          out.push(joined);
        }
      }
    }
    match kind {
      JoinKind::Semi if found => out.push(p_row.clone()),
      JoinKind::Anti if !found => out.push(p_row.clone()),
      JoinKind::Left | JoinKind::Full if !found => {
        let mut joined = p_row.clone();
        joined.extend(repeat_n(OwnedDatum::Null, build_width));
        out.push(joined);
      }
      _ => {}
    }
  }
  if matches!(kind, JoinKind::Right | JoinKind::Full) {
    let probe_width = probe_rows.first().map_or(0, Vec::len);
    for (b_idx, b_row) in build_rows.iter().enumerate() {
      if !matched_build[b_idx] {
        let mut joined = vec![OwnedDatum::Null; probe_width];
        joined.extend(b_row.iter().cloned());
        out.push(joined);
      }
    }
  }
  out
}

#[test]
fn multi_key_int_rf_batch_probe_with_nulls_and_all_join_kinds() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut build_rows = Vec::new();
    let mut probe_rows = Vec::new();
    for i in 0..80_i64 {
      let b0 = if i == 0 || i == 64 {
        OwnedDatum::Null
      } else {
        OwnedDatum::Int4((i % 15) as i32)
      };
      let b1 = if i == 5 || i == 65 {
        OwnedDatum::Null
      } else {
        OwnedDatum::Int8((i % 7) * 3)
      };
      build_rows.push(vec![b0, b1, OwnedDatum::Int8(i)]);
    }
    // Include RF misses (key0 >= 100), hits, NULL key0, NULL key1, and both NULL.
    for i in 0..160_i64 {
      let p0 = match i {
        1 | 64 | 130 => OwnedDatum::Null,
        x if x % 3 == 0 => OwnedDatum::Int4((100 + x) as i32),
        x => OwnedDatum::Int4((x % 15) as i32),
      };
      let p1 = match i {
        2 | 64 | 131 => OwnedDatum::Null,
        x => OwnedDatum::Int8((x % 7) * 3),
      };
      probe_rows.push(vec![p0, p1, OwnedDatum::Int8(i * 10)]);
    }
    let build_ty = vec![SqlType::Int4, SqlType::Int8, SqlType::Int8];
    let probe_ty = vec![SqlType::Int4, SqlType::Int8, SqlType::Int8];
    let joined_ty = [probe_ty.as_slice(), build_ty.as_slice()].concat();

    let mut probe_part_cnt = 0_usize;
    for kind in [
      JoinKind::Inner,
      JoinKind::Left,
      JoinKind::Right,
      JoinKind::Full,
      JoinKind::Semi,
      JoinKind::Anti,
    ] {
      let out_ty = if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        probe_ty.clone()
      } else {
        joined_ty.clone()
      };
      let mut exec = PhysExec::HashJoin(Box::new(HashJoinExec::new(
        values(build_ty.clone(), build_rows.clone()),
        values(probe_ty.clone(), probe_rows.clone()),
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        kind,
        out_ty,
      )));
      let got = drain(&mut exec).await?;
      let expected = reference_join(&build_rows, &probe_rows, &[(0, 0), (1, 1)], kind);
      assert_eq!(got.len(), expected.len());
      if kind == JoinKind::Inner {
        assert!(!got.is_empty());
        assert!(
          got
            .iter()
            .all(|row| row[0] != OwnedDatum::Null && row[1] != OwnedDatum::Null)
        );
      }
      if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        probe_part_cnt += got.len();
      }
      assert_same_multiset(got, expected, &format!("multi_key_int {kind:?}"));
    }
    assert_eq!(probe_part_cnt, probe_rows.len());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn multi_key_mixed_signed_unsigned_and_selection_vectors() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let build_rows = vec![
      vec![
        OwnedDatum::Int8(-1),
        OwnedDatum::Uint8(10),
        OwnedDatum::Int8(1),
      ],
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Uint8(10),
        OwnedDatum::Int8(2),
      ],
      vec![
        OwnedDatum::Int8(5),
        OwnedDatum::Uint8(u64::MAX),
        OwnedDatum::Int8(3),
      ],
      vec![
        OwnedDatum::Int8(99),
        OwnedDatum::Uint8(1),
        OwnedDatum::Int8(4),
      ],
      vec![OwnedDatum::Null, OwnedDatum::Uint8(1), OwnedDatum::Int8(5)],
    ];
    let probe_rows = vec![
      // u64::MAX must NOT equal i64(-1).
      vec![
        OwnedDatum::Uint8(u64::MAX),
        OwnedDatum::Int8(10),
        OwnedDatum::Int8(100),
      ],
      vec![
        OwnedDatum::Uint8(1),
        OwnedDatum::Int8(10),
        OwnedDatum::Int8(101),
      ],
      vec![
        OwnedDatum::Uint8(5),
        OwnedDatum::Int8(-1),
        OwnedDatum::Int8(102),
      ],
      // Filtered out by FilterExec so both build & probe carry sel_row_li().
      vec![
        OwnedDatum::Uint8(99),
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(103),
      ],
      vec![
        OwnedDatum::Uint8(777),
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(104),
      ],
      vec![OwnedDatum::Null, OwnedDatum::Int8(1), OwnedDatum::Int8(105)],
    ];
    let build_ty = vec![SqlType::Int8, SqlType::Uint8, SqlType::Int8];
    let probe_ty = vec![SqlType::Uint8, SqlType::Int8, SqlType::Int8];
    let out_ty = [probe_ty.as_slice(), build_ty.as_slice()].concat();

    // Filter out row id 4 on build (99) and keep all other rows via sel_row_li.
    let build_pred = Predicate::Ne(ScalarExpr::Col(2), ScalarExpr::Const(OwnedDatum::Int8(4)));
    let probe_pred = Predicate::Ne(ScalarExpr::Col(2), ScalarExpr::Const(OwnedDatum::Int8(103)));
    let build_filtered = Box::new(PhysExec::Filter(FilterExec::new(
      values(build_ty.clone(), build_rows.clone()),
      build_pred,
      build_ty.clone(),
    )));
    let probe_filtered = Box::new(PhysExec::Filter(FilterExec::new(
      values(probe_ty.clone(), probe_rows.clone()),
      probe_pred,
      probe_ty.clone(),
    )));
    let mut exec = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build_filtered,
      probe_filtered,
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::Left,
      out_ty.clone(),
    )));
    let got = drain(&mut exec).await?;

    let kept_build: Vec<DataRow> = build_rows
      .iter()
      .filter(|r| r[2] != OwnedDatum::Int8(4))
      .cloned()
      .collect();
    let kept_probe: Vec<DataRow> = probe_rows
      .iter()
      .filter(|r| r[2] != OwnedDatum::Int8(103))
      .cloned()
      .collect();
    let expected = reference_join(&kept_build, &kept_probe, &[(0, 0), (1, 1)], JoinKind::Left);
    assert_eq!(got.len(), expected.len());
    assert!(
      got
        .iter()
        .all(|row| row[2] != OwnedDatum::Int8(103) && row[5] != OwnedDatum::Int8(4))
    );
    assert!(
      got
        .iter()
        .any(|row| row[2] == OwnedDatum::Int8(100) && row[3] == OwnedDatum::Null)
    );
    assert_same_multiset(
      got.clone(),
      expected,
      "mixed signed/unsigned with sel_row_li",
    );

    // Cross-check against Grace spill path.
    let mut grace_exec = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        values(build_ty, kept_build),
        values(probe_ty, kept_probe),
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        JoinKind::Left,
        out_ty,
      )
      .with_work_mem(1)
      .with_spill(hio_spill(1, "mixed-b"))
      .with_probe_spill(hio_spill(1, "mixed-p")),
    ));
    let grace_got = drain(&mut grace_exec).await?;
    assert_eq!(got.len(), grace_got.len());
    assert_same_multiset(got, grace_got, "in-memory vs grace mixed signed/unsigned");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn multi_key_text_unified_rf_batch_probe() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let build_rows = vec![
      vec![OwnedDatum::Text("alpha".into()), OwnedDatum::Int8(1)],
      vec![OwnedDatum::Text("beta".into()), OwnedDatum::Int8(2)],
      vec![OwnedDatum::Text("gamma".into()), OwnedDatum::Int8(3)],
      vec![OwnedDatum::Null, OwnedDatum::Int8(1)],
    ];
    let probe_rows = vec![
      vec![OwnedDatum::Text("alpha".into()), OwnedDatum::Int8(1)],
      vec![OwnedDatum::Text("alpha".into()), OwnedDatum::Int8(99)],
      vec![OwnedDatum::Text("miss".into()), OwnedDatum::Int8(1)],
      vec![OwnedDatum::Text("beta".into()), OwnedDatum::Null],
      vec![OwnedDatum::Null, OwnedDatum::Int8(1)],
    ];
    let ty = vec![SqlType::Text, SqlType::Int8];
    let joined_ty = [ty.as_slice(), ty.as_slice()].concat();

    let mut probe_part_cnt = 0_usize;
    for kind in [
      JoinKind::Inner,
      JoinKind::Left,
      JoinKind::Semi,
      JoinKind::Anti,
    ] {
      let out_ty = if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        ty.clone()
      } else {
        joined_ty.clone()
      };
      let mut exec = PhysExec::HashJoin(Box::new(HashJoinExec::new(
        values(ty.clone(), build_rows.clone()),
        values(ty.clone(), probe_rows.clone()),
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        kind,
        out_ty,
      )));
      let got = drain(&mut exec).await?;
      let expected = reference_join(&build_rows, &probe_rows, &[(0, 0), (1, 1)], kind);
      assert_eq!(got.len(), expected.len());
      if kind == JoinKind::Inner {
        assert_eq!(got.len(), 1);
      }
      if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        probe_part_cnt += got.len();
      }
      assert_same_multiset(got, expected, &format!("multi_key_text {kind:?}"));
    }
    assert_eq!(probe_part_cnt, probe_rows.len());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn probe_chunk_general_multi_key_batch_rf_and_anti_null_aware() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // 1. General path via residual predicate on multi-key Col first key.
    let build_rows = vec![
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(10),
        OwnedDatum::Int8(5),
      ],
      vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(20),
        OwnedDatum::Int8(1),
      ],
      vec![
        OwnedDatum::Int8(3),
        OwnedDatum::Int8(30),
        OwnedDatum::Int8(10),
      ],
    ];
    let probe_rows = vec![
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(10),
        OwnedDatum::Int8(3),
      ],
      vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(20),
        OwnedDatum::Int8(9),
      ],
      vec![
        OwnedDatum::Int8(999),
        OwnedDatum::Int8(10),
        OwnedDatum::Int8(9),
      ],
      vec![OwnedDatum::Null, OwnedDatum::Int8(10), OwnedDatum::Int8(9)],
    ];
    let ty = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let joined_ty = [ty.as_slice(), ty.as_slice()].concat();
    let residual = Predicate::Gt(ScalarExpr::Col(2), ScalarExpr::Col(5));
    let mut exec = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        values(ty.clone(), build_rows.clone()),
        values(ty.clone(), probe_rows.clone()),
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        JoinKind::Left,
        joined_ty,
      )
      .with_residual(residual),
    ));
    let got = drain(&mut exec).await?;
    let expected = vec![
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(10),
        OwnedDatum::Int8(3),
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
      ],
      vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(20),
        OwnedDatum::Int8(9),
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(20),
        OwnedDatum::Int8(1),
      ],
      vec![
        OwnedDatum::Int8(999),
        OwnedDatum::Int8(10),
        OwnedDatum::Int8(9),
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
      ],
      vec![
        OwnedDatum::Null,
        OwnedDatum::Int8(10),
        OwnedDatum::Int8(9),
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
      ],
    ];
    assert_same_multiset(got, expected, "general multi-key residual left join");

    // 2. AntiNullAware with NULL build row must NOT short-circuit RF misses.
    let build_with_null = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Null, OwnedDatum::Int8(20)],
    ];
    let probe_anti = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(20)], // != (1,10) and UNKNOWN vs (NULL,20) -> excluded
      vec![OwnedDatum::Int8(999), OwnedDatum::Int8(30)], // definitely != both -> kept
    ];
    let pair_ty = vec![SqlType::Int8, SqlType::Int8];
    let mut anti_exec = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(pair_ty.clone(), build_with_null),
      values(pair_ty.clone(), probe_anti),
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::AntiNullAware,
      pair_ty,
    )));
    let anti_got = drain(&mut anti_exec).await?;
    assert_eq!(
      anti_got,
      vec![vec![OwnedDatum::Int8(999), OwnedDatum::Int8(30)]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn multi_key_fanout_resume_preserves_rf_filtered_rows() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // Build duplicates exceed DEFAULT_CHUNK_ROW_CNT so PendingProbe pauses mid-chunk.
    let dup_cnt = DEFAULT_CHUNK_ROW_CNT + 20;
    let mut build_rows = Vec::with_capacity(dup_cnt);
    for i in 0..dup_cnt {
      build_rows.push(vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(i as i64),
      ]);
    }
    let probe_rows = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(2)],
      vec![OwnedDatum::Int8(999), OwnedDatum::Int8(2)],
      vec![OwnedDatum::Null, OwnedDatum::Int8(2)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(2)],
    ];
    let build_ty = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let probe_ty = vec![SqlType::Int8, SqlType::Int8];
    let out_ty = [probe_ty.as_slice(), build_ty.as_slice()].concat();

    let mut exec = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      values(build_ty, build_rows),
      values(probe_ty, probe_rows),
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::Left,
      out_ty,
    )));
    let got = drain(&mut exec).await?;
    // Two matching probe rows fan out to `dup_cnt` each, plus two unmatched rows.
    assert_eq!(got.len(), dup_cnt * 2 + 2);
    let unmatched = got.iter().filter(|row| row[2] == OwnedDatum::Null).count();
    assert_eq!(unmatched, 2);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
