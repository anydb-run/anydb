//! Spill runs, static filters, CRC fallback and cleanup.

use anydb_base::SqlDecimal;
use anydb_exec::SpillRunReader;
#[path = "support/mem_spill.rs"]
mod spill_support;

use std::{
  env, error, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  DataChunk, ExecContext, HioSpillDevice, RunFilterKind, RunProbe, SpillBackend, SpillManager,
  sorted_key,
};
use hio::MockRuntime;
use spill_support::MemSpillDevice;

type TestResult = Result<(), Box<dyn error::Error>>;

fn hio_root() -> PathBuf {
  let root = env::temp_dir().join(format!(
    "anydb-exec-spill-{}-{}",
    process::id(),
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|elapsed| elapsed.as_nanos())
      .unwrap_or_default()
  ));
  fs::create_dir_all(&root).ok();
  root
}

fn chunk(item_li: &[(i64, &str)]) -> Result<DataChunk, Box<dyn error::Error>> {
  let row_li = item_li
    .iter()
    .map(|(id, name)| vec![OwnedDatum::Int8(*id), OwnedDatum::Text((*name).into())])
    .collect::<Vec<_>>();
  Ok(DataChunk::from_row_iter(
    vec![SqlType::Int8, SqlType::Text],
    row_li,
  )?)
}

#[test]
fn hash_run_filter_prunes_absent_partition() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(MemSpillDevice::new(), 1 << 20);
    let data = chunk(&[(1, "a"), (2, "b")])?;
    let id = manager
      .write_run(
        0,
        &data,
        RunFilterKind::Hash {
          key_col: 0,
          ty: SqlType::Int8,
        },
        &mut ctx,
      )
      .await?;
    let present = RunProbe::Hash {
      key: OwnedDatum::Int8(2),
      ty: SqlType::Int8,
    };
    let absent = RunProbe::Hash {
      key: OwnedDatum::Int8(99),
      ty: SqlType::Int8,
    };
    let col_ty = vec![SqlType::Int8, SqlType::Text];
    assert!(
      manager
        .read_run(id, &col_ty, Some(&present), &mut ctx)
        .await?
        .is_some()
    );
    assert!(
      manager
        .read_run(id, &col_ty, Some(&absent), &mut ctx)
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn sorted_run_digest_prunes_disjoint_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(MemSpillDevice::new(), 1 << 20);
    let data = chunk(&[(1, "a"), (5, "b"), (9, "c")])?;
    let id = manager
      .write_run(
        0,
        &data,
        RunFilterKind::Sorted {
          key_col_li: vec![0],
        },
        &mut ctx,
      )
      .await?;
    let present = RunProbe::Sorted {
      key: sorted_key(&[OwnedDatum::Int8(5)], &[0])?,
    };
    let absent = RunProbe::Sorted {
      key: sorted_key(&[OwnedDatum::Int8(500)], &[0])?,
    };
    let col_ty = vec![SqlType::Int8, SqlType::Text];
    assert!(
      manager
        .read_run(id, &col_ty, Some(&present), &mut ctx)
        .await?
        .is_some()
    );
    assert!(
      manager
        .read_run(id, &col_ty, Some(&absent), &mut ctx)
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn corrupted_filter_checksum_falls_back_to_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(MemSpillDevice::new(), 1 << 20);
    let data = chunk(&[(1, "a"), (2, "b")])?;
    let id = manager
      .write_run(
        0,
        &data,
        RunFilterKind::Hash {
          key_col: 0,
          ty: SqlType::Int8,
        },
        &mut ctx,
      )
      .await?;
    // Flip the filter CRC in the run header; the row frame keeps its own CRC.
    let mut raw = manager
      .device()
      .ok_or("busy device")?
      .raw(id)
      .ok_or("run is missing")?
      .to_vec();
    if let Some(slot) = raw.get_mut(8) {
      *slot ^= 0xff;
    }
    manager
      .device_mut()
      .ok_or("busy device")?
      .overwrite(id, raw);
    let absent = RunProbe::Hash {
      key: OwnedDatum::Int8(99),
      ty: SqlType::Int8,
    };
    let col_ty = vec![SqlType::Int8, SqlType::Text];
    let chunk = manager
      .read_run(id, &col_ty, Some(&absent), &mut ctx)
      .await?;
    assert!(
      chunk.is_some(),
      "a corrupt filter must degrade to a full scan"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn zero_column_rows_roundtrip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(MemSpillDevice::new(), 1 << 20);
    let data = DataChunk::from_row_iter(Vec::new(), vec![Vec::new(), Vec::new()])?;
    let id = manager
      .write_run(0, &data, RunFilterKind::None, &mut ctx)
      .await?;
    let chunk = manager
      .read_run(id, &[], None, &mut ctx)
      .await?
      .ok_or("run is missing")?;
    assert_eq!(chunk.row_len(), 2);
    assert!(
      chunk
        .row_iter()
        .collect::<Vec<_>>()
        .iter()
        .all(Vec::is_empty)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn drop_cleans_every_run() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(MemSpillDevice::new(), 1 << 20);
    let data = chunk(&[(1, "a")])?;
    manager
      .write_run(0, &data, RunFilterKind::None, &mut ctx)
      .await?;
    assert_eq!(manager.run_cnt(), 1);
    manager.clear();
    assert_eq!(manager.run_cnt(), 0);
    assert_eq!(manager.device().ok_or("busy device")?.byte_cnt(), 0);
    assert_eq!(manager.used_byte(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn discard_subtracts_only_the_discarded_run() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(MemSpillDevice::new(), 1 << 20);
    let id_a = manager
      .write_run(0, &chunk(&[(1, "a")])?, RunFilterKind::None, &mut ctx)
      .await?;
    let id_b = manager
      .write_run(
        0,
        &chunk(&[(2, "b"), (3, "c")])?,
        RunFilterKind::None,
        &mut ctx,
      )
      .await?;
    let byte_b = manager
      .run_li()
      .iter()
      .find(|run| run.id == id_b)
      .map(|run| run.byte_len)
      .unwrap_or_default();
    manager.drop_run(id_a);
    assert_eq!(manager.run_cnt(), 1);
    assert_eq!(manager.used_byte(), byte_b);
    assert_eq!(
      manager.device().ok_or("busy device")?.byte_cnt(),
      manager.used_byte()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn production_spill_backend_persists_runs_to_disk() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let root = hio_root();
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(
      SpillBackend::Hio(HioSpillDevice::new(root.clone())),
      1 << 20,
    );
    manager
      .write_run(0, &chunk(&[(1, "a")])?, RunFilterKind::None, &mut ctx)
      .await?;
    let file_cnt = fs::read_dir(&root)?.count();
    assert!(file_cnt > 0, "the production backend must use files");
    manager.clear();
    fs::remove_dir_all(&root).ok();
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn run_reader_streams_whole_blocks_as_chunks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(MemSpillDevice::new(), 1 << 20);
    let item_li = (0..2_500_i64).map(|id| (id, "row")).collect::<Vec<_>>();
    let data = chunk(&item_li)?;
    let id = manager
      .write_run(0, &data, RunFilterKind::None, &mut ctx)
      .await?;
    let col_ty = vec![SqlType::Int8, SqlType::Text];
    let mut reader = SpillRunReader::open(&manager, id, &col_ty, None, &mut ctx)
      .await?
      .ok_or("missing run")?;
    let mut row_cnt = 0usize;
    while let Some(batch) = reader.next_chunk(&mut ctx).await? {
      row_cnt = row_cnt.saturating_add(batch.row_len());
    }
    assert_eq!(row_cnt, 2_500);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn numeric_values_round_trip_through_the_binary_codec() -> TestResult {
  let value_li = vec![SqlDecimal::small(123_456, 2), SqlDecimal::small(-7, 0)];
  let row_li = value_li
    .into_iter()
    .map(|value| vec![OwnedDatum::Numeric(value)])
    .collect::<Vec<_>>();
  let raw = anydb_exec::encode_row_li(&[SqlType::Numeric], &row_li)?;
  let back = anydb_exec::decode_row_li(&raw, row_li.len())?;
  assert_eq!(back, row_li);
  Ok(())
}
