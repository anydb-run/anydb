//! Spill runs, static filters, CRC fallback and cleanup.

use std::error;

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  DataChunk, ExecContext, MemSpillDevice, RunFilterKind, RunProbe, SpillManager, sorted_key,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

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
