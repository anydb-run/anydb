//! Regression tests for GV7_38 (spill header/lane bounds), GV7_90
//! (distinct group keys & fail-closed encode), and GV8_13 (incremental agg
//! heap_bytes tracking).

use std::{
  env, error, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataChunk, DataRow, Error, ExecContext, HioSpillDevice, PhysExec,
  RunFilterKind, RunProbe, ScalarExpr, SpillManager, SpillRunReader, ValuesExec, decode_chunk,
  encode_chunk_range,
  parallel::{ParallelEndpoint, spawn_worker},
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{MockRuntime, Runtime};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> TestResult<Self> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!("anydb-gv78-{tag}-{}-{nanos}", process::id()));
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn values(ty: Vec<SqlType>, rows: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, rows)))
}

async fn drain(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> Result<Vec<DataRow>, Error> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn gv7_38_spill_codec_and_reader_reject_dirty_padding_and_corrupt_headers() -> TestResult {
  // 1. Dirty padding bits in packed Bool null/value bitmap fail closed.
  let bool_chunk =
    DataChunk::from_row_iter(vec![SqlType::Bool], vec![vec![OwnedDatum::Bool(true)]])?;
  let mut bool_raw = encode_chunk_range(&[SqlType::Bool], &bool_chunk, 0, 1)?;
  let dirty_idx = bool_raw.len() - 1;
  bool_raw[dirty_idx] |= 0x80;
  assert!(matches!(
    decode_chunk(&[SqlType::Bool], &bool_raw, 1),
    Err(Error::CorruptSpill(_))
  ));

  // 2. Out-of-range TimeTz offset fails closed.
  let tz_chunk = DataChunk::from_row_iter(
    vec![SqlType::TimeTz],
    vec![vec![OwnedDatum::TimeTz(1_000_000, 3_600)]],
  )?;
  let mut tz_raw = encode_chunk_range(&[SqlType::TimeTz], &tz_chunk, 0, 1)?;
  let off_start = tz_raw.len() - 4;
  tz_raw[off_start..].copy_from_slice(&i32::MAX.to_le_bytes());
  assert!(matches!(
    decode_chunk(&[SqlType::TimeTz], &tz_raw, 1),
    Err(Error::CorruptSpill(_))
  ));

  // 3. Valid COL_DATUM wire representations round-trip while mismatched schemas fail closed.
  let compat_ty = vec![
    SqlType::Tid,
    SqlType::Point,
    SqlType::Int4Range,
    SqlType::Oid,
  ];
  let compat_row = vec![
    OwnedDatum::Text("(0,1)".into()),
    OwnedDatum::Text("(1,2)".into()),
    OwnedDatum::Text("[1,10)".into()),
    OwnedDatum::Uint4(42),
  ];
  let compat_chunk = DataChunk::from_row_iter(compat_ty.clone(), vec![compat_row.clone()])?;
  let compat_raw = encode_chunk_range(&compat_ty, &compat_chunk, 0, 1)?;
  let compat_decoded = decode_chunk(&compat_ty, &compat_raw, 1)?;
  assert_eq!(
    compat_decoded.row_iter().collect::<Vec<_>>(),
    vec![compat_row]
  );

  let any_chunk = DataChunk::from_row_iter(vec![SqlType::Any], vec![vec![OwnedDatum::Int4(7)]])?;
  let any_raw = encode_chunk_range(&[SqlType::Any], &any_chunk, 0, 1)?;
  assert!(matches!(
    decode_chunk(&[SqlType::Bool], &any_raw, 1),
    Err(Error::CorruptSpill(_))
  ));

  // 4. SpillRunReader rejects non-zero reserved byte and filter_crc mismatch.
  let dir = TempDir::new("hdr-crc")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut manager = SpillManager::new(HioSpillDevice::new(&dir.0), 64 * 1024);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let chunk = DataChunk::from_row_iter(
      vec![SqlType::Int8],
      vec![vec![OwnedDatum::Int8(1)], vec![OwnedDatum::Int8(2)]],
    )?;
    let run_id = manager
      .write_run(
        0,
        &chunk,
        RunFilterKind::Hash {
          key_col: 0,
          ty: SqlType::Int8,
        },
        &mut ctx,
      )
      .await?;

    let mut path_li = Vec::new();
    for entry in fs::read_dir(&dir.0)? {
      path_li.push(entry?.path());
    }
    let path = path_li.pop().ok_or("missing spill run file")?;
    let orig = fs::read(&path)?;

    let mut bad_crc = orig.clone();
    bad_crc[8] ^= 0xff;
    fs::write(&path, &bad_crc)?;
    let probe = RunProbe::Hash {
      key: OwnedDatum::Int8(1),
      ty: SqlType::Int8,
    };
    let crc_res =
      SpillRunReader::open(&manager, run_id, &[SqlType::Int8], Some(&probe), &mut ctx).await;
    assert!(matches!(crc_res, Err(Error::CorruptSpill(_))));

    let mut bad_reserved = orig;
    bad_reserved[7] = 1;
    fs::write(&path, &bad_reserved)?;
    let res_err = SpillRunReader::open(&manager, run_id, &[SqlType::Int8], None, &mut ctx).await;
    assert!(matches!(res_err, Err(Error::CorruptSpill(_))));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv7_90_single_col_text_group_keys_keep_nul_empty_and_null_distinct() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let ty = vec![SqlType::Text];
    let rows = vec![
      vec![OwnedDatum::Text("".into())],
      vec![OwnedDatum::Text("\x00".into())],
      vec![OwnedDatum::Text("\x00\x00".into())],
      vec![OwnedDatum::Null],
      vec![OwnedDatum::Text("\x00".into())],
    ];
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      values(ty, rows),
      vec![0],
      Vec::new(),
      vec![AggSpec::count_star()],
      vec![SqlType::Text, SqlType::Int8],
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let mut got = drain(&mut exec, &mut ctx).await?;
    got.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(got.len(), 4);
    assert!(got.contains(&vec![OwnedDatum::Text("".into()), OwnedDatum::Int8(1)]));
    assert!(got.contains(&vec![OwnedDatum::Text("\x00".into()), OwnedDatum::Int8(2)]));
    assert!(got.contains(&vec![
      OwnedDatum::Text("\x00\x00".into()),
      OwnedDatum::Int8(1)
    ]));
    assert!(got.contains(&vec![OwnedDatum::Null, OwnedDatum::Int8(1)]));
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn gv7_90_parallel_merge_group_li_matches_local_fallback_domain_tag() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Mix Text, Null, and fallback Uint8(u64::MAX) across 6000 rows on a 1-slot
    // parallel queue so early chunks merge via `merge_group_li` and overflow
    // chunks fold locally via `encode_group_key_into_small` into the same table.
    let mut rows = Vec::with_capacity(6_000);
    for idx in 0..6_000_usize {
      let datum = match idx % 3 {
        0 => OwnedDatum::Uint8(u64::MAX),
        1 => OwnedDatum::Text("\x00\x00\x00\x01".into()),
        _ => OwnedDatum::Null,
      };
      rows.push(vec![datum]);
    }
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      values(vec![SqlType::Any], rows),
      vec![0],
      Vec::new(),
      vec![AggSpec::count_star()],
      vec![SqlType::Any, SqlType::Int8],
    )));

    let mut endpoints = ParallelEndpoint::build(2, 1);
    let first = endpoints.pop().ok_or("missing parallel endpoint")?;
    let (client0, worker0) = first.split();
    spawn_worker(worker0);
    let mut extra_clients = Vec::new();
    for ep in endpoints {
      let (client, worker) = ep.split();
      spawn_worker(worker);
      extra_clients.push(client);
    }

    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_parallel(Rc::new(client0));
    let got = drain(&mut exec, &mut ctx).await?;
    drop(extra_clients);

    assert_eq!(got.len(), 3);
    assert!(got.contains(&vec![OwnedDatum::Uint8(u64::MAX), OwnedDatum::Int8(2_000)]));
    assert!(got.contains(&vec![
      OwnedDatum::Text("\x00\x00\x00\x01".into()),
      OwnedDatum::Int8(2_000),
    ]));
    assert!(got.contains(&vec![OwnedDatum::Null, OwnedDatum::Int8(2_000)]));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv8_13_string_array_jsonb_agg_enforces_incremental_heap_bytes() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let payload = "a".repeat(1_024);
    let rows: Vec<DataRow> = (0..180_i64)
      .map(|i| {
        vec![
          OwnedDatum::Int8(1),
          OwnedDatum::Text(format!("{i:04}{payload}").into()),
        ]
      })
      .collect();
    let ty = vec![SqlType::Int8, SqlType::Text];

    let mut string_agg = AggSpec::new(AggFunc::StringAgg, Some(ScalarExpr::Col(1)));
    string_agg.delim = Some(ScalarExpr::Const(OwnedDatum::Text(",".into())));
    let agg_li = vec![
      string_agg,
      AggSpec::new(AggFunc::ArrayAgg, Some(ScalarExpr::Col(1))),
      AggSpec::new(AggFunc::JsonbAgg, Some(ScalarExpr::Col(1))),
    ];
    let out_ty = vec![
      SqlType::Int8,
      SqlType::Text,
      SqlType::TextArray,
      SqlType::Jsonb,
    ];

    // Total incremental heap bytes (> 540 KB) exceeds tight 64 KB work_mem -> fail closed.
    let mut oom_exec = PhysExec::Aggregate(Box::new(
      AggregateExec::new(
        values(ty.clone(), rows.clone()),
        vec![0],
        Vec::new(),
        agg_li.clone(),
        out_ty.clone(),
      )
      .with_work_mem(64 * 1024),
    ));
    let mut oom_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(64 * 1024);
    let oom_res = drain(&mut oom_exec, &mut oom_ctx).await;
    assert!(matches!(oom_res, Err(Error::WorkMemExceeded)));

    // Larger budget comfortably accommodates the tracked state and returns 1 row.
    let mut ok_exec = PhysExec::Aggregate(Box::new(
      AggregateExec::new(values(ty, rows), vec![0], Vec::new(), agg_li, out_ty)
        .with_work_mem(4 * 1024 * 1024),
    ));
    let mut ok_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(4 * 1024 * 1024);
    let got = drain(&mut ok_exec, &mut ok_ctx).await?;
    assert_eq!(got.len(), 1);
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn gv11_16_hio_spill_multi_block_scan_avoids_metadata_syscalls() -> TestResult {
  let dir = TempDir::new("gv11-16-stat")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut manager = SpillManager::new(HioSpillDevice::new(&dir.0), 64 * 1024);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let rows: Vec<Vec<OwnedDatum>> = (0..2_500_i64).map(|i| vec![OwnedDatum::Int8(i)]).collect();
    let chunk = DataChunk::from_row_iter(vec![SqlType::Int8], rows)?;
    let run_id = manager
      .write_run(0, &chunk, RunFilterKind::None, &mut ctx)
      .await?;

    let mut reader = SpillRunReader::open(&manager, run_id, &[SqlType::Int8], None, &mut ctx)
      .await?
      .ok_or("expected open spill run")?;
    let mut read_cnt = 0_usize;
    while reader.next_row(&mut ctx).await?.is_some() {
      read_cnt = read_cnt.saturating_add(1);
    }
    assert_eq!(read_cnt, 2_500);
    assert_eq!(
      manager.device().ok_or("device busy")?.stat_cnt(),
      0,
      "sealed HioSpillDevice multi-block scan must use byte_map cache with zero metadata syscalls"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
