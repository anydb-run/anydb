//! Spill runs, static filters, CRC fallback and cleanup.

use std::{
  cell::RefCell,
  env, error, fs,
  future::Future,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, SqlDecimal, TimeoutBudget};
use anydb_exec::{
  DataChunk, Error, ExecContext, HioSpillDevice, RunFilterKind, RunProbe, SpillDevice,
  SpillManager, SpillRunReader,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::Runtime;
use hio_sync::AbortSource;

use crate::mem_spill::MemSpillDevice;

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

type SpillReadLog = Rc<RefCell<Vec<(u64, usize, usize)>>>;

/// In-memory device recording every range read to observe on-demand opening.
struct LogDevice {
  inner: MemSpillDevice,
  read_log: SpillReadLog,
}

impl LogDevice {
  fn new() -> (Self, SpillReadLog) {
    let read_log = Rc::new(RefCell::new(Vec::new()));
    (
      Self {
        inner: MemSpillDevice::new(),
        read_log: Rc::clone(&read_log),
      },
      read_log,
    )
  }
}

impl SpillDevice for LogDevice {
  async fn write(&mut self, id: u64, raw: &[u8]) -> anydb_exec::Result<()> {
    self.inner.write(id, raw).await
  }

  async fn read(&self, id: u64) -> anydb_exec::Result<Vec<u8>> {
    self.read_log.borrow_mut().push((id, 0, usize::MAX));
    self.inner.read(id).await
  }

  async fn run_len(&self, id: u64) -> anydb_exec::Result<usize> {
    self.inner.run_len(id).await
  }

  fn read_range(
    &self,
    id: u64,
    offset: usize,
    len: usize,
  ) -> impl Future<Output = anydb_exec::Result<Vec<u8>>> {
    self.read_log.borrow_mut().push((id, offset, len));
    let result = self
      .inner
      .raw(id)
      .and_then(|raw| offset.checked_add(len).and_then(|end| raw.get(offset..end)))
      .map(<[u8]>::to_vec)
      .ok_or(Error::CorruptSpill("run range is truncated"));
    async move { result }
  }

  fn discard(&mut self, id: u64) {
    self.inner.discard(id);
  }

  fn byte_cnt(&self) -> usize {
    self.inner.byte_cnt()
  }
}

#[test]
fn hash_run_filter_prunes_absent_partition() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
  }))?;
  Ok(())
}

#[test]
fn sequential_part_reader_opens_runs_on_demand() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let (device, read_log) = LogDevice::new();
    let mut manager = SpillManager::new(device, 1 << 30);
    let run_cnt = 10_000_i64;
    for id in 0..run_cnt {
      manager
        .write_run(0, &chunk(&[(id, "row")])?, RunFilterKind::None, &mut ctx)
        .await?;
    }
    assert!(read_log.borrow().is_empty());
    let col_ty = vec![SqlType::Int8, SqlType::Text];
    let mut reader = manager.part_reader(0, &col_ty, None);
    assert!(read_log.borrow().is_empty());
    let first = reader
      .next_row(&mut ctx)
      .await?
      .ok_or("missing first row")?;
    assert_eq!(
      first,
      vec![OwnedDatum::Int8(0), OwnedDatum::Text("row".into())]
    );
    {
      let log = read_log.borrow();
      assert_eq!(log.len(), 3, "first row reads only header, index and block");
      assert!(log.iter().all(|&(id, ..)| id == 1));
    }
    for id in 1..run_cnt {
      let row = reader.next_row(&mut ctx).await?.ok_or("missing row")?;
      assert_eq!(
        row,
        vec![OwnedDatum::Int8(id), OwnedDatum::Text("row".into())]
      );
    }
    assert!(reader.next_row(&mut ctx).await?.is_none());
    let log = read_log.borrow();
    assert_eq!(log.len() as i64, run_cnt * 3);
    for (index, &(id, ..)) in log.iter().enumerate() {
      assert_eq!(
        id,
        (index as u64 / 3) + 1,
        "runs are opened one at a time in write order"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sequential_part_reader_streams_chunks_in_order_and_skips_dead_runs() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(MemSpillDevice::new(), 1 << 20);
    let mut dropped_id = 0;
    for id in 0..16_i64 {
      let run_id = manager
        .write_run(
          if id % 2 == 0 { 0 } else { 1 },
          &chunk(&[(id, "row")])?,
          RunFilterKind::None,
          &mut ctx,
        )
        .await?;
      if id == 6 {
        dropped_id = run_id;
      }
    }
    manager.drop_run(dropped_id);
    let col_ty = vec![SqlType::Int8, SqlType::Text];
    let mut reader = manager.part_reader(0, &col_ty, None);
    let mut actual = Vec::new();
    while let Some(batch) = reader.next_chunk(&mut ctx).await? {
      actual.extend(batch.row_iter().map(|row| row[0].clone()));
    }
    let expected: Vec<OwnedDatum> = (0..16_i64)
      .filter(|id| id % 2 == 0 && *id != 6)
      .map(OwnedDatum::Int8)
      .collect();
    assert_eq!(actual, expected);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn canceled_sequential_part_reader_does_not_touch_later_runs() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let (device, read_log) = LogDevice::new();
    let mut manager = SpillManager::new(device, 1 << 20);
    for id in 0..8_i64 {
      manager
        .write_run(0, &chunk(&[(id, "row")])?, RunFilterKind::None, &mut ctx)
        .await?;
    }
    let col_ty = vec![SqlType::Int8, SqlType::Text];
    let mut reader = manager.part_reader(0, &col_ty, None);
    let abort = AbortSource::new();
    abort.abort();
    let mut canceled_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_abort(abort.token());
    let err = reader
      .next_row(&mut canceled_ctx)
      .await
      .expect_err("cancelled scan must stop");
    assert!(matches!(err, Error::Canceled));
    assert!(
      read_log.borrow().is_empty(),
      "a cancelled first run must not read any run"
    );
    reader
      .next_row(&mut ctx)
      .await?
      .ok_or("missing first row")?;
    let err = reader
      .next_row(&mut canceled_ctx)
      .await
      .expect_err("cancelled scan must stop before the next run");
    assert!(matches!(err, Error::Canceled));
    let log = read_log.borrow();
    assert_eq!(log.len(), 3);
    assert!(log.iter().all(|&(id, ..)| id == 1));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn corrupted_filter_checksum_rejects_with_corrupt_spill() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
    // Flip the filter CRC in the run header; reading with a probe must fail closed.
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
    let err = manager
      .read_run(id, &col_ty, Some(&absent), &mut ctx)
      .await
      .expect_err("a corrupt filter must fail closed with CorruptSpill");
    assert!(matches!(
      err,
      Error::CorruptSpill("run filter checksum mismatch")
    ));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn zero_column_rows_roundtrip() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
  }))?;
  Ok(())
}

#[test]
fn drop_cleans_every_run() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
  }))?;
  Ok(())
}

#[test]
fn discard_subtracts_only_the_discarded_run() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
  }))?;
  Ok(())
}

#[test]
fn production_spill_backend_persists_runs_to_disk() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let root = hio_root();
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(HioSpillDevice::new(root.clone()), 1 << 20);
    manager
      .write_run(0, &chunk(&[(1, "a")])?, RunFilterKind::None, &mut ctx)
      .await?;
    let file_cnt = fs::read_dir(&root)?.count();
    assert!(file_cnt > 0, "the production backend must use files");
    manager.clear();
    fs::remove_dir_all(&root).ok();
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn run_reader_streams_whole_blocks_as_chunks() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
  }))?;
  Ok(())
}

#[test]
fn numeric_values_round_trip_through_the_binary_codec() -> TestResult {
  let value_li = vec![SqlDecimal::small(123_456, 2), SqlDecimal::small(-7, 0)];
  let row_li = value_li
    .into_iter()
    .map(|value| vec![OwnedDatum::Numeric(value)])
    .collect::<Vec<_>>();
  let data = DataChunk::from_row_iter(vec![SqlType::Numeric], row_li.clone())?;
  let raw = anydb_exec::encode_chunk_range(&[SqlType::Numeric], &data, 0, data.row_len())?;
  let back = anydb_exec::decode_chunk(&[SqlType::Numeric], &raw, row_li.len())?;
  assert_eq!(back.row_iter().collect::<Vec<_>>(), row_li);
  Ok(())
}

#[test]
fn discard_unlinks_spill_files_through_the_reactor() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let root = hio_root();
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(HioSpillDevice::new(root.clone()), 1 << 20);
    let id = manager
      .write_run(0, &chunk(&[(1, "a")])?, RunFilterKind::None, &mut ctx)
      .await?;
    assert!(fs::read_dir(&root)?.count() > 0);
    manager.drop_run(id);
    for _ in 0..200 {
      if fs::read_dir(&root)?.count() == 0 {
        break;
      }
      hio_exec::sleep(Duration::from_millis(1)).await;
      hio::yield_now().await;
    }
    assert_eq!(
      fs::read_dir(&root)?.count(),
      0,
      "discard must unlink spill files on the reactor"
    );
    drop(manager);
    fs::remove_dir_all(&root).ok();
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn drop_run_keeps_surviving_runs_in_write_order() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(MemSpillDevice::new(), 1 << 20);
    let data = chunk(&[(1, "a")])?;
    let mut id_li = Vec::new();
    for _ in 0..512 {
      id_li.push(
        manager
          .write_run(0, &data, RunFilterKind::None, &mut ctx)
          .await?,
      );
    }
    for &id in id_li.iter().step_by(2) {
      manager.drop_run(id);
    }
    let expected: Vec<u64> = id_li.iter().copied().skip(1).step_by(2).collect();
    assert_eq!(manager.run_cnt(), expected.len());
    assert_eq!(manager.part_run_li(0), expected);
    let live: Vec<u64> = manager.run_li().iter().map(|run| run.id).collect();
    assert_eq!(live, expected);
    assert_eq!(
      manager.device().ok_or("busy device")?.byte_cnt(),
      manager.used_byte()
    );
    manager.clear();
    assert_eq!(manager.run_cnt(), 0);
    assert_eq!(manager.device().ok_or("busy device")?.byte_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn fd2_41_pspr_v3_container_rejects_v2_header_and_corrupt_block() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(MemSpillDevice::new(), 1 << 20);
    let data = chunk(&[(10, "alpha-payload"), (20, "beta-payload")])?;
    let id = manager
      .write_run(0, &data, RunFilterKind::None, &mut ctx)
      .await?;

    let saved = manager
      .device()
      .ok_or("busy device")?
      .raw(id)
      .ok_or("missing run")?
      .to_vec();
    assert_eq!(saved.get(..5), Some(&b"PSPR\x03"[..]));

    // Downgrading version byte to v2 must fail closed without a legacy reader fallback.
    let mut legacy_v2 = saved.clone();
    legacy_v2[4] = 2;
    manager
      .device_mut()
      .ok_or("busy device")?
      .overwrite(id, legacy_v2);
    let col_ty = vec![SqlType::Int8, SqlType::Text];
    let v2_err = match manager.read_run(id, &col_ty, None, &mut ctx).await {
      Err(err) => err,
      Ok(_) => return Err("legacy PSPR v2 header must be rejected".into()),
    };
    assert!(matches!(
      v2_err,
      Error::CorruptSpill("run header is invalid")
    ));

    // Restoring v3 and flipping one byte in the block CRC must fail when loading the block.
    let mut bad_block = saved;
    if let Some(last) = bad_block.last_mut() {
      *last ^= 0x80;
    }
    manager
      .device_mut()
      .ok_or("busy device")?
      .overwrite(id, bad_block);
    let block_err = match manager.read_run(id, &col_ty, None, &mut ctx).await {
      Err(err) => err,
      Ok(_) => return Err("corrupt v3 block checksum must fail".into()),
    };
    assert!(matches!(block_err, Error::Frame(_)));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv10_10_rejects_inflated_filter_len_block_cnt_and_mismatched_run_len() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let mut manager = SpillManager::new(MemSpillDevice::new(), 1 << 20);
    let data = chunk(&[(10, "alpha"), (20, "beta")])?;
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
    let saved = manager
      .device()
      .ok_or("busy device")?
      .raw(id)
      .ok_or("missing run")?
      .to_vec();
    let col_ty = vec![SqlType::Int8, SqlType::Text];
    let probe = RunProbe::Hash {
      key: OwnedDatum::Int8(10),
      ty: SqlType::Int8,
    };

    // 1. Inflated filter_len = u32::MAX must fail before read_range preallocation.
    let mut bad_filter_len = saved.clone();
    bad_filter_len[12..16].copy_from_slice(&u32::MAX.to_le_bytes());
    manager
      .device_mut()
      .ok_or("busy device")?
      .overwrite(id, bad_filter_len);
    let err = match manager.read_run(id, &col_ty, Some(&probe), &mut ctx).await {
      Err(err) => err,
      Ok(_) => return Err("inflated filter_len must be rejected".into()),
    };
    assert!(matches!(err, Error::CorruptSpill(_)));

    // 2. Inflated row_cnt + block_cnt must fail before index Vec::with_capacity.
    let mut bad_blocks = saved.clone();
    let huge_rows = u32::MAX;
    let huge_blocks = huge_rows.div_ceil(1024);
    bad_blocks[16..20].copy_from_slice(&huge_rows.to_le_bytes());
    bad_blocks[20..24].copy_from_slice(&huge_blocks.to_le_bytes());
    manager
      .device_mut()
      .ok_or("busy device")?
      .overwrite(id, bad_blocks);
    let err = match manager.read_run(id, &col_ty, None, &mut ctx).await {
      Err(err) => err,
      Ok(_) => return Err("inflated block_cnt must be rejected".into()),
    };
    assert!(matches!(err, Error::CorruptSpill(_)));

    // 3. Trailing unindexed byte at end of run must be rejected.
    let mut trailing = saved.clone();
    trailing.push(0xAA);
    manager
      .device_mut()
      .ok_or("busy device")?
      .overwrite(id, trailing);
    let err = match manager.read_run(id, &col_ty, None, &mut ctx).await {
      Err(err) => err,
      Ok(_) => return Err("trailing run bytes must be rejected".into()),
    };
    assert!(matches!(err, Error::CorruptSpill(_)));

    // 4. Inflated block_len in index table must be rejected on open before load_block.
    let filter_len = u32::from_le_bytes(saved[12..16].try_into()?) as usize;
    let index_off = 24 + filter_len;
    let mut bad_block_len = saved;
    bad_block_len[index_off..index_off + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    manager
      .device_mut()
      .ok_or("busy device")?
      .overwrite(id, bad_block_len);
    let err = match manager.read_run(id, &col_ty, None, &mut ctx).await {
      Err(err) => err,
      Ok(_) => return Err("inflated block_len must be rejected".into()),
    };
    assert!(matches!(err, Error::CorruptSpill(_)));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
