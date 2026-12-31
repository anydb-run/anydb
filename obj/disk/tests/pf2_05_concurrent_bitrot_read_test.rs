//! PF2_05 regression tests: concurrent data-block + CRC-trailer read issuance via `try_join`,
//! short-read handling, and sibling cancellation / error propagation.

use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs,
  future::poll_fn,
  io::{Error as StdIoError, ErrorKind},
  path::PathBuf,
  process,
  rc::Rc,
  task::Poll,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec, UnsupportedPinned, VolErr,
  VolKind, VolResult, VolStore,
};
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!(
    "anydb-pf2-05-bitrot-{tag}-{}-{nanos}",
    process::id()
  ))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

async fn yield_n(polls: usize) {
  let mut remaining = polls;
  poll_fn(|cx| {
    if remaining == 0 {
      Poll::Ready(())
    } else {
      remaining -= 1;
      cx.waker().wake_by_ref();
      Poll::Pending
    }
  })
  .await;
}

struct DropGuard {
  inflight: Rc<Cell<usize>>,
  side_flag: Rc<Cell<bool>>,
  completed: bool,
  incomplete_drop_flag: Rc<Cell<bool>>,
}

impl Drop for DropGuard {
  fn drop(&mut self) {
    self.inflight.set(self.inflight.get().saturating_sub(1));
    self.side_flag.set(false);
    if !self.completed {
      self.incomplete_drop_flag.set(true);
    }
  }
}

#[derive(Default)]
struct SpyFaults {
  data_min_off: u64,
  trailer_min_off: u64,
  active: bool,
  data_yields: usize,
  crc_yields: usize,
  fail_data_io: bool,
  fail_crc_io: bool,
  short_data: bool,
  short_crc: bool,
}

#[derive(Clone)]
struct SpyConcurrentVol {
  inner: MemVolStore,
  faults: Rc<RefCell<SpyFaults>>,
  inflight: Rc<Cell<usize>>,
  peak_inflight: Rc<Cell<usize>>,
  data_inflight: Rc<Cell<bool>>,
  crc_inflight: Rc<Cell<bool>>,
  saw_concurrent: Rc<Cell<bool>>,
  data_dropped_incomplete: Rc<Cell<bool>>,
  crc_dropped_incomplete: Rc<Cell<bool>>,
}

impl SpyConcurrentVol {
  fn new(inner: MemVolStore) -> Self {
    Self {
      inner,
      faults: Rc::new(RefCell::new(SpyFaults::default())),
      inflight: Rc::new(Cell::new(0)),
      peak_inflight: Rc::new(Cell::new(0)),
      data_inflight: Rc::new(Cell::new(false)),
      crc_inflight: Rc::new(Cell::new(false)),
      saw_concurrent: Rc::new(Cell::new(false)),
      data_dropped_incomplete: Rc::new(Cell::new(false)),
      crc_dropped_incomplete: Rc::new(Cell::new(false)),
    }
  }

  fn reset_metrics(&self) {
    self.inflight.set(0);
    self.peak_inflight.set(0);
    self.data_inflight.set(false);
    self.crc_inflight.set(false);
    self.saw_concurrent.set(false);
    self.data_dropped_incomplete.set(false);
    self.crc_dropped_incomplete.set(false);
  }
}

impl VolStore for SpyConcurrentVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    let cfg = {
      let f = self.faults.borrow();
      if !f.active || offset < f.data_min_off {
        None
      } else {
        Some((
          offset >= f.trailer_min_off,
          f.data_yields,
          f.crc_yields,
          f.fail_data_io,
          f.fail_crc_io,
          f.short_data,
          f.short_crc,
        ))
      }
    };

    let Some((is_crc, data_yields, crc_yields, fail_data_io, fail_crc_io, short_data, short_crc)) =
      cfg
    else {
      return self.inner.read_at(offset, buf).await;
    };

    let cur = self.inflight.get() + 1;
    self.inflight.set(cur);
    if cur > self.peak_inflight.get() {
      self.peak_inflight.set(cur);
    }

    let side_flag = if is_crc {
      self.crc_inflight.set(true);
      if self.data_inflight.get() {
        self.saw_concurrent.set(true);
      }
      Rc::clone(&self.crc_inflight)
    } else {
      self.data_inflight.set(true);
      if self.crc_inflight.get() {
        self.saw_concurrent.set(true);
      }
      Rc::clone(&self.data_inflight)
    };

    let mut guard = DropGuard {
      inflight: Rc::clone(&self.inflight),
      side_flag,
      completed: false,
      incomplete_drop_flag: if is_crc {
        Rc::clone(&self.crc_dropped_incomplete)
      } else {
        Rc::clone(&self.data_dropped_incomplete)
      },
    };

    let yields = if is_crc { crc_yields } else { data_yields };
    if yields > 0 {
      yield_n(yields).await;
    }

    if is_crc && fail_crc_io {
      guard.completed = true;
      return Err(VolErr::Io(Box::new(StdIoError::new(
        ErrorKind::UnexpectedEof,
        "injected CRC tail read failure",
      ))));
    }
    if !is_crc && fail_data_io {
      guard.completed = true;
      return Err(VolErr::Io(Box::new(StdIoError::new(
        ErrorKind::BrokenPipe,
        "injected data block read failure",
      ))));
    }

    let got = self.inner.read_at(offset, buf).await?;
    guard.completed = true;
    if is_crc && short_crc {
      return Ok(got.saturating_sub(1));
    }
    if !is_crc && short_data {
      return Ok(got.saturating_sub(1));
    }
    Ok(got)
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    self.inner.write_at(offset, data).await
  }

  async fn flush(&self) -> VolResult<()> {
    self.inner.flush().await
  }

  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    self.inner.discard(offset, len).await
  }

  fn capacity_byte(&self) -> u64 {
    self.inner.capacity_byte()
  }

  async fn refresh_capacity(&self) -> VolResult<u64> {
    self.inner.refresh_capacity().await
  }

  fn align_byte(&self) -> u32 {
    self.inner.align_byte()
  }

  fn vol_kind(&self) -> VolKind {
    self.inner.vol_kind()
  }
}

#[test]
fn pf2_05_raw_bitrot_range_read_concurrent_data_and_crc_failure_propagation() {
  let dir = CleanDir(temp_root("concurrent-read"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let seg_bytes = 4 * 1024 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096).unwrap();
    let vol = SpyConcurrentVol::new(mem.clone());
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), seg_bytes)
      .await
      .unwrap();

    // Write a 512 KiB Raw object (4 * 128 KiB blocks + 16 B CRC32C trailer).
    let total_len = 512 * 1024_usize;
    let payload: Vec<u8> = (0..total_len)
      .map(|i| ((i * 37 + 13) & 0xff) as u8)
      .collect();
    let key = ObjKey::parse("pf2_05/raw-512k").unwrap();
    store
      .put(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    let entry = store.catalog_entry(&key).await.unwrap().unwrap();
    let frame_abs = SUPERBLOCK_GUARD_SIZE as u64 + (entry.vol_id - 1) * seg_bytes + entry.offset;
    let payload_abs = frame_abs + 32 + u64::from(entry.key_len);
    let trailer_abs = payload_abs + total_len as u64;

    let off = 128 * 1024 + 4096;
    let len = 16 * 1024;
    let range = RangeSpec {
      off: off as u64,
      len: len as u32,
    };

    // 1. Data block and CRC tail reads must overlap concurrently via `try_join`.
    {
      let mut f = vol.faults.borrow_mut();
      f.data_min_off = ((payload_abs + 128 * 1024) / 4096) * 4096;
      f.trailer_min_off = (trailer_abs / 4096) * 4096;
      f.active = true;
      f.data_yields = 1;
      f.crc_yields = 1;
    }
    vol.reset_metrics();
    let got = store.range_read(&key, range).await.unwrap();
    assert_eq!(got, payload[off..off + len]);
    assert_eq!(
      vol.peak_inflight.get(),
      2,
      "data block and CRC tail reads must run concurrently"
    );
    assert!(vol.saw_concurrent.get());
    assert_eq!(vol.inflight.get(), 0);

    // 2. Data block I/O failure propagates immediately and cancels pending CRC read.
    {
      let mut f = vol.faults.borrow_mut();
      f.data_yields = 1;
      f.crc_yields = 3;
      f.fail_data_io = true;
      f.fail_crc_io = false;
      f.short_data = false;
      f.short_crc = false;
    }
    vol.reset_metrics();
    let err = store.range_read(&key, range).await.unwrap_err();
    assert!(
      matches!(err, ObjErr::Io(ref io) if io.kind() == ErrorKind::BrokenPipe),
      "expected BrokenPipe from data block failure, got {err:?}"
    );
    assert!(
      vol.crc_dropped_incomplete.get(),
      "try_join must drop pending CRC future when data read fails"
    );
    assert_eq!(vol.inflight.get(), 0);

    // 3. CRC tail I/O failure propagates immediately and cancels pending data read.
    {
      let mut f = vol.faults.borrow_mut();
      f.data_yields = 3;
      f.crc_yields = 1;
      f.fail_data_io = false;
      f.fail_crc_io = true;
    }
    vol.reset_metrics();
    let err = store.range_read(&key, range).await.unwrap_err();
    assert!(
      matches!(err, ObjErr::Io(ref io) if io.kind() == ErrorKind::UnexpectedEof),
      "expected UnexpectedEof from CRC tail failure, got {err:?}"
    );
    assert!(
      vol.data_dropped_incomplete.get(),
      "try_join must drop pending data future when CRC read fails"
    );
    assert_eq!(vol.inflight.get(), 0);

    // 4. Short read on either data block or CRC tail returns Corrupt.
    {
      let mut f = vol.faults.borrow_mut();
      f.data_yields = 0;
      f.crc_yields = 0;
      f.fail_crc_io = false;
      f.short_data = true;
      f.short_crc = false;
    }
    let err = store.range_read(&key, range).await.unwrap_err();
    assert!(
      matches!(err, ObjErr::Corrupt { .. }),
      "expected Corrupt on short data read, got {err:?}"
    );

    {
      let mut f = vol.faults.borrow_mut();
      f.short_data = false;
      f.short_crc = true;
    }
    let err = store.range_read(&key, range).await.unwrap_err();
    assert!(
      matches!(err, ObjErr::Corrupt { .. }),
      "expected Corrupt on short CRC read, got {err:?}"
    );

    // 5. Out-of-bounds range preserves InvalidRange, and 1-bit CRC trailer flip returns Corrupt.
    {
      let mut f = vol.faults.borrow_mut();
      f.active = false;
      f.short_crc = false;
    }
    let oob = store
      .range_read(
        &key,
        RangeSpec {
          off: (total_len - 16) as u64,
          len: 32,
        },
      )
      .await
      .unwrap_err();
    assert!(matches!(oob, ObjErr::InvalidRange), "got {oob:?}");

    let crc_blk1_abs = trailer_abs + 4;
    let crc_page_off = (crc_blk1_abs / 4096) * 4096;
    let mut crc_page = vec![0_u8; 4096];
    mem.read_at(crc_page_off, &mut crc_page).await.unwrap();
    crc_page[(crc_blk1_abs - crc_page_off) as usize] ^= 0x01;
    mem.write_at(crc_page_off, &crc_page).await.unwrap();

    let corrupt = store.range_read(&key, range).await.unwrap_err();
    assert!(
      matches!(corrupt, ObjErr::Corrupt { .. }),
      "expected Corrupt on 1-bit CRC trailer flip, got {corrupt:?}"
    );
  }));
}
