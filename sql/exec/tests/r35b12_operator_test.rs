//! Operator unit tests migrated from inline modules in recursive, flat hash join and set-op spill.

use core::mem::size_of;
use std::{
  cell::RefCell,
  env, fs,
  iter::once,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, SPLITMIX_GAMMA, TimeoutBudget, unbiject64};
use anydb_exec::{
  ChunkRowsExec, DataChunk, DataRow, DeltaExec, Error, ExecContext, HashJoinExec, HioSpillDevice,
  JoinKind, PhysExec, RecursiveCteExec, RowChunkSource, ScalarExpr, ScanExec, SetOpExec,
  SpillManager, ValuesExec,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::SetOpKind;
use hio::Runtime;

type TestCtx = ExecContext<PgDialect, NoSysView, ScopedMemKvStore>;

async fn collect_chunks(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut TestCtx,
) -> anydb_exec::Result<Vec<DataRow>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

fn sort_rows(row_li: &mut [DataRow]) {
  row_li.sort_by_key(|row| format!("{row:?}"));
}

fn u64_for_hash(hash: u64) -> u64 {
  unbiject64(hash).wrapping_add(SPLITMIX_GAMMA)
}

struct ChunkedRowSource {
  chunk_li: Vec<Vec<DataRow>>,
  cursor: usize,
}

impl RowChunkSource for ChunkedRowSource {
  fn next_chunk(&mut self) -> Result<Option<Vec<DataRow>>, Error> {
    let Some(chunk) = self.chunk_li.get(self.cursor).cloned() else {
      return Ok(None);
    };
    self.cursor += 1;
    Ok(Some(chunk))
  }

  fn reset(&mut self) {
    self.cursor = 0;
  }
}

fn chunked_exec(
  out_ty: Vec<SqlType>,
  chunk_li: Vec<Vec<DataRow>>,
) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
    ChunkRowsExec::new(
      out_ty,
      Box::new(ChunkedRowSource {
        chunk_li,
        cursor: 0,
      }),
    ),
  ))))
}

fn hash_join_exec(
  build: Box<PhysExec<ScopedMemKvStore>>,
  probe: Box<PhysExec<ScopedMemKvStore>>,
  kind: JoinKind,
  out_ty: Vec<SqlType>,
) -> PhysExec<ScopedMemKvStore> {
  PhysExec::HashJoin(Box::new(HashJoinExec::new(
    build,
    probe,
    vec![ScalarExpr::Col(0)],
    vec![ScalarExpr::Col(0)],
    kind,
    out_ty,
  )))
}

#[test]
fn recursive_cte_rejects_budget_overflow_and_accepts_exact_boundary() {
  let rt = Runtime::new().expect("hio runtime");
  rt.block_on(Box::pin(async {
    let schema = vec![SqlType::Text];
    let pad = "x".repeat(2048);
    let delta = Rc::new(RefCell::new(Vec::new()));
    let exec = RecursiveCteExec::new(
      Box::new(PhysExec::Values(ValuesExec::new(
        schema.clone(),
        vec![vec![OwnedDatum::Text(pad.into())]],
      ))),
      Box::new(PhysExec::Values(ValuesExec::new(
        schema.clone(),
        Vec::new(),
      ))),
      true,
      schema,
      delta,
    );
    let mut phys: PhysExec<ScopedMemKvStore> = PhysExec::RecursiveCte(Box::new(exec));
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_work_mem(3000);
    let err = collect_chunks(&mut phys, &mut ctx).await.err();
    assert!(matches!(err, Some(Error::WorkMemExceeded)), "{err:?}");

    let row = vec![OwnedDatum::Int8(7)];
    let two_row_byte = (size_of::<OwnedDatum>() + 24) * 2;
    let int_schema = vec![SqlType::Int8];
    let ok_delta = Rc::new(RefCell::new(Vec::new()));
    let ok_exec = RecursiveCteExec::new(
      Box::new(PhysExec::Values(ValuesExec::new(
        int_schema.clone(),
        vec![row.clone()],
      ))),
      Box::new(PhysExec::Values(ValuesExec::new(
        int_schema.clone(),
        Vec::new(),
      ))),
      true,
      int_schema.clone(),
      ok_delta,
    );
    let mut ok_phys: PhysExec<ScopedMemKvStore> = PhysExec::RecursiveCte(Box::new(ok_exec));
    let mut ok_ctx = TestCtx::new_in(TimeoutBudget::empty()).with_work_mem(two_row_byte);
    let rows = collect_chunks(&mut ok_phys, &mut ok_ctx)
      .await
      .expect("exact boundary");
    assert_eq!(rows, vec![row.clone()]);

    let over_delta = Rc::new(RefCell::new(Vec::new()));
    let over_exec = RecursiveCteExec::new(
      Box::new(PhysExec::Values(ValuesExec::new(
        int_schema.clone(),
        vec![row],
      ))),
      Box::new(PhysExec::Values(ValuesExec::new(int_schema, Vec::new()))),
      true,
      vec![SqlType::Int8],
      over_delta,
    );
    let mut over_phys: PhysExec<ScopedMemKvStore> = PhysExec::RecursiveCte(Box::new(over_exec));
    let mut over_ctx = TestCtx::new_in(TimeoutBudget::empty()).with_work_mem(two_row_byte - 1);
    let err = collect_chunks(&mut over_phys, &mut over_ctx).await.err();
    assert!(matches!(err, Some(Error::WorkMemExceeded)), "{err:?}");
  }));
}

#[test]
fn recursive_cte_union_dedup_does_not_charge_duplicate_rows() {
  let rt = Runtime::new().expect("hio runtime");
  rt.block_on(Box::pin(async {
    let schema = vec![SqlType::Text];
    let row = vec![OwnedDatum::Text("d".repeat(512).into())];
    let seed_rows = vec![row.clone(); 10];

    let delta = Rc::new(RefCell::new(Vec::new()));
    let exec = RecursiveCteExec::new(
      Box::new(PhysExec::Values(ValuesExec::new(
        schema.clone(),
        seed_rows.clone(),
      ))),
      Box::new(PhysExec::Delta(DeltaExec::new(
        Rc::clone(&delta),
        schema.clone(),
      ))),
      false,
      schema.clone(),
      delta,
    );
    let mut phys: PhysExec<ScopedMemKvStore> = PhysExec::RecursiveCte(Box::new(exec));
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_work_mem(7000);
    let rows = collect_chunks(&mut phys, &mut ctx)
      .await
      .expect("dedup recursive");
    assert_eq!(rows, vec![row]);

    let delta = Rc::new(RefCell::new(Vec::new()));
    let exec = RecursiveCteExec::new(
      Box::new(PhysExec::Values(ValuesExec::new(schema.clone(), seed_rows))),
      Box::new(PhysExec::Delta(DeltaExec::new(
        Rc::clone(&delta),
        schema.clone(),
      ))),
      true,
      schema,
      delta,
    );
    let mut phys: PhysExec<ScopedMemKvStore> = PhysExec::RecursiveCte(Box::new(exec));
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_work_mem(7000);
    let err = collect_chunks(&mut phys, &mut ctx).await.err();
    assert!(matches!(err, Some(Error::WorkMemExceeded)), "{err:?}");
  }));
}

#[test]
fn hash_join_handles_duplicate_keys_low32_collisions_and_grow() {
  let rt = Runtime::new().expect("hio runtime");
  rt.block_on(Box::pin(async {
    let schema = vec![SqlType::Uint8];
    let h_low_a = (0x1111_2222_u64 << 32) | 0x0000_0005;
    let h_low_b = (0x3333_4444_u64 << 32) | 0x0000_0005;
    let h_hi_a = (0xAAAA_BBBB_u64 << 32) | 0x0000_0007;
    let h_hi_b = (0xAAAA_BBBB_u64 << 32) | 0x0000_0047;
    let key_low_a = u64_for_hash(h_low_a);
    let key_low_b = u64_for_hash(h_low_b);
    let key_hi_a = u64_for_hash(h_hi_a);
    let key_hi_b = u64_for_hash(h_hi_b);
    let mut build_keys = vec![key_low_a, key_low_a, key_low_b, key_hi_a, key_hi_b];
    let mut probe_keys = vec![key_low_a, key_low_b, key_hi_a, key_hi_b];
    for i in 0..96_u64 {
      let key = u64_for_hash(((i + 1) << 32) | (i + 100));
      build_keys.push(key);
      probe_keys.push(key);
    }
    probe_keys.push(u64_for_hash((0xDEAD_BEEF_u64 << 32) | 0x0000_0005));

    let mut build_rows: Vec<DataRow> = build_keys
      .iter()
      .map(|&key| vec![OwnedDatum::Uint8(key)])
      .collect();
    build_rows.push(vec![OwnedDatum::Null]);
    build_rows.push(vec![OwnedDatum::Null]);
    let mut probe_rows: Vec<DataRow> = probe_keys
      .iter()
      .map(|&key| vec![OwnedDatum::Uint8(key)])
      .collect();
    probe_rows.push(vec![OwnedDatum::Null]);

    let mut expected = Vec::new();
    for &probe_key in &probe_keys {
      for &build_key in &build_keys {
        if probe_key == build_key {
          expected.push(vec![
            OwnedDatum::Uint8(probe_key),
            OwnedDatum::Uint8(build_key),
          ]);
        }
      }
    }

    let mut phys = hash_join_exec(
      Box::new(PhysExec::Values(ValuesExec::new(
        schema.clone(),
        build_rows,
      ))),
      Box::new(PhysExec::Values(ValuesExec::new(schema, probe_rows))),
      JoinKind::Inner,
      vec![SqlType::Uint8, SqlType::Uint8],
    );
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty());
    let mut actual = collect_chunks(&mut phys, &mut ctx)
      .await
      .expect("hash join");
    sort_rows(&mut actual);
    sort_rows(&mut expected);
    assert_eq!(actual, expected);
  }));
}

#[test]
fn hash_join_low32_collision_growth_triggers_grace_spill_peak_fallback() {
  let rt = Runtime::new().expect("hio runtime");
  rt.block_on(Box::pin(async {
    let schema = vec![SqlType::Uint8];
    let keys: Vec<u64> = (0..57_u64)
      .map(|i| u64_for_hash(((0x1111_0000_u64 + i) << 32) | 0x0000_0005))
      .collect();
    let build_chunk_li = vec![
      keys[..56]
        .iter()
        .map(|&key| vec![OwnedDatum::Uint8(key)])
        .collect::<Vec<DataRow>>(),
      vec![vec![OwnedDatum::Uint8(keys[56])]],
    ];
    let probe_rows: Vec<DataRow> = keys
      .iter()
      .map(|&key| vec![OwnedDatum::Uint8(key)])
      .collect();
    let work_mem = 2300 + 6 * size_of::<DataChunk>();
    let mut expected: Vec<DataRow> = keys
      .iter()
      .map(|&key| vec![OwnedDatum::Uint8(key), OwnedDatum::Uint8(key)])
      .collect();
    sort_rows(&mut expected);

    let make_join = |chunk_li: Vec<Vec<DataRow>>| {
      hash_join_exec(
        chunked_exec(schema.clone(), chunk_li),
        Box::new(PhysExec::Values(ValuesExec::new(
          schema.clone(),
          probe_rows.clone(),
        ))),
        JoinKind::Inner,
        vec![SqlType::Uint8; 2],
      )
    };

    let mut no_spill = make_join(build_chunk_li.clone());
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_work_mem(work_mem);
    let err = no_spill.next_chunk(&mut ctx).await.err();
    assert!(matches!(err, Some(Error::WorkMemExceeded)), "{err:?}");

    let dir = SpillTempDir::new("grace-peak");
    let mut spill_join = make_join(build_chunk_li);
    let mut spill_ctx = TestCtx::new_in(TimeoutBudget::empty())
      .with_work_mem(work_mem)
      .with_spill_dir(dir.0.clone());
    let mut actual = collect_chunks(&mut spill_join, &mut spill_ctx)
      .await
      .expect("grace spill join");
    sort_rows(&mut actual);
    assert_eq!(actual, expected);
    assert_eq!(fs::read_dir(&dir.0).expect("spill dir").count(), 0);

    spill_join.reset().expect("join reset");
    let mut again = collect_chunks(&mut spill_join, &mut spill_ctx)
      .await
      .expect("grace spill reset join");
    sort_rows(&mut again);
    assert_eq!(again, expected);
    assert_eq!(fs::read_dir(&dir.0).expect("spill dir").count(), 0);
  }));
}

struct SpillTempDir(PathBuf);

impl SpillTempDir {
  fn new(tag: &str) -> Self {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!("anydb-r35b12-{tag}-{}-{nanos}", process::id()));
    let _ = fs::create_dir_all(&path);
    Self(path)
  }

  fn spill(&self, work_mem: usize) -> SpillManager<HioSpillDevice> {
    SpillManager::new(HioSpillDevice::new(&self.0), work_mem)
  }
}

impl Drop for SpillTempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn set_op_distinct_and_all_with_tight_budget_spill_and_dedup_accurately() {
  let rt = Runtime::new().expect("hio runtime");
  let dir = SpillTempDir::new("setop");
  let schema = vec![SqlType::Int8, SqlType::Text];
  let pad = "p".repeat(128);
  let mut left_rows: Vec<DataRow> = Vec::new();
  let mut right_rows: Vec<DataRow> = Vec::new();
  for k in 0..80_i64 {
    let txt = format!("{k:03}-{pad}");
    left_rows.push(vec![
      OwnedDatum::Int8(k),
      OwnedDatum::Text(txt.clone().into()),
    ]);
    if k % 3 == 0 {
      // Duplicate left rows must dedup properly under DISTINCT and track counts under ALL.
      left_rows.push(vec![
        OwnedDatum::Int8(k),
        OwnedDatum::Text(txt.clone().into()),
      ]);
    }
    if k % 2 == 0 {
      right_rows.push(vec![
        OwnedDatum::Int8(k),
        OwnedDatum::Text(txt.clone().into()),
      ]);
      if k % 6 == 0 {
        right_rows.push(vec![OwnedDatum::Int8(k), OwnedDatum::Text(txt.into())]);
      }
    }
  }
  // Include NULL keys in both sides to cover null-equality semantics in set ops.
  left_rows.push(vec![OwnedDatum::Null, OwnedDatum::Text(pad.clone().into())]);
  left_rows.push(vec![OwnedDatum::Null, OwnedDatum::Text(pad.clone().into())]);
  right_rows.push(vec![OwnedDatum::Null, OwnedDatum::Text(pad.clone().into())]);

  let run_case = |kind: SetOpKind, all: bool, work_mem: usize| -> Vec<Option<i64>> {
    rt.block_on(Box::pin(async {
      let mut ctx =
        ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
          .with_work_mem(work_mem);
      let left = Box::new(PhysExec::Values(ValuesExec::new(
        schema.clone(),
        left_rows.clone(),
      )));
      let right = Box::new(PhysExec::Values(ValuesExec::new(
        schema.clone(),
        right_rows.clone(),
      )));
      let exec = SetOpExec::new(left, right, kind, all, schema.clone())
        .with_work_mem(work_mem)
        .with_spill(dir.spill(work_mem));
      let mut phys = PhysExec::SetOp(Box::new(exec));
      let mut keys = Vec::new();
      while let Some(chunk) = phys.next_chunk(&mut ctx).await.expect("setop chunk") {
        for r in 0..chunk.row_len() {
          let row = chunk.row(r).expect("row");
          let key = match row.first() {
            Some(OwnedDatum::Int8(v)) => Some(*v),
            Some(OwnedDatum::Null) => None,
            other => panic!("unexpected datum {other:?}"),
          };
          keys.push(key);
        }
      }
      keys.sort_unstable();
      keys
    }))
  };

  // Both resident (8 MiB) and spilled (512 B) paths must match exact SQL set semantics.
  for budget in [8 * 1024 * 1024, 512] {
    let expected_intersect: Vec<Option<i64>> = once(None)
      .chain((0..80_i64).filter(|k| k % 2 == 0).map(Some))
      .collect();
    assert_eq!(
      run_case(SetOpKind::Intersect, false, budget),
      expected_intersect
    );

    let expected_except: Vec<Option<i64>> = (0..80_i64).filter(|k| k % 2 != 0).map(Some).collect();
    assert_eq!(run_case(SetOpKind::Except, false, budget), expected_except);

    let mut expected_intersect_all: Vec<Option<i64>> = vec![None];
    for k in (0..80_i64).filter(|k| k % 2 == 0) {
      let l_cnt = if k % 3 == 0 { 2 } else { 1 };
      let r_cnt = if k % 6 == 0 { 2 } else { 1 };
      for _ in 0..l_cnt.min(r_cnt) {
        expected_intersect_all.push(Some(k));
      }
    }
    expected_intersect_all.sort_unstable();
    assert_eq!(
      run_case(SetOpKind::Intersect, true, budget),
      expected_intersect_all
    );

    let mut expected_except_all: Vec<Option<i64>> = vec![None];
    for k in 0..80_i64 {
      let l_cnt: usize = if k % 3 == 0 { 2 } else { 1 };
      let r_cnt: usize = if k % 2 == 0 {
        if k % 6 == 0 { 2 } else { 1 }
      } else {
        0
      };
      for _ in 0..l_cnt.saturating_sub(r_cnt) {
        expected_except_all.push(Some(k));
      }
    }
    expected_except_all.sort_unstable();
    assert_eq!(
      run_case(SetOpKind::Except, true, budget),
      expected_except_all
    );
  }
}
