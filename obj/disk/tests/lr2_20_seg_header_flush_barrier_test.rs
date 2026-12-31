//! Regression tests for LR2_20: flush barrier after writing a fresh segment header.

use core::error::Error;
use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE};
use anydb_spi_obj::{
  ChecksumAlg, ObjKey, ObjStore, PutCond, UnsupportedPinned, VolErr, VolKind, VolResult, VolStore,
};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

const SEG_BYTES: u64 = 64 * 1024;
const USABLE_SEGS: u64 = 4;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-lr2-20-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VolOp {
  WriteAt { offset: u64, len: usize },
  Flush,
}

#[derive(Clone)]
struct FlushOrderVol {
  inner: MemVolStore,
  ops: Rc<RefCell<Vec<VolOp>>>,
  fail_next_flush: Rc<Cell<bool>>,
  armed_after_seg_hdr: Rc<Cell<bool>>,
}

impl FlushOrderVol {
  fn new(usable_segs: u64) -> Self {
    let cap = SUPERBLOCK_GUARD_SIZE as u64 + usable_segs * SEG_BYTES;
    Self {
      inner: MemVolStore::new(cap, 4096).expect("mem vol"),
      ops: Rc::new(RefCell::new(Vec::new())),
      fail_next_flush: Rc::new(Cell::new(false)),
      armed_after_seg_hdr: Rc::new(Cell::new(false)),
    }
  }

  fn clear_ops(&self) {
    self.ops.borrow_mut().clear();
  }

  fn snapshot_ops(&self) -> Vec<VolOp> {
    self.ops.borrow().clone()
  }

  fn fail_next_seg_header_flush(&self) {
    self.fail_next_flush.set(true);
    self.armed_after_seg_hdr.set(false);
  }

  fn is_seg_header_offset(offset: u64) -> bool {
    let guard = SUPERBLOCK_GUARD_SIZE as u64;
    offset >= guard && (offset - guard).is_multiple_of(SEG_BYTES)
  }
}

impl VolStore for FlushOrderVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.inner.read_at(offset, buf).await
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    self.ops.borrow_mut().push(VolOp::WriteAt {
      offset,
      len: data.len(),
    });
    if self.fail_next_flush.get() && Self::is_seg_header_offset(offset) {
      self.armed_after_seg_hdr.set(true);
    }
    self.inner.write_at(offset, data).await
  }

  async fn flush(&self) -> VolResult<()> {
    self.ops.borrow_mut().push(VolOp::Flush);
    if self.fail_next_flush.get() && self.armed_after_seg_hdr.get() {
      self.fail_next_flush.set(false);
      self.armed_after_seg_hdr.set(false);
      return Err(VolErr::Backend("injected seg header flush error".into()));
    }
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

fn synced_cfg(root: PathBuf) -> DiskCfg {
  DiskCfg {
    root,
    block_byte: 4096,
    sync_policy: SyncPolicy::SyncData,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

fn assert_seg_header_flushed_before_superblock(ops: &[VolOp], seg_id: u64) -> TestResult {
  let target = SUPERBLOCK_GUARD_SIZE as u64 + seg_id * SEG_BYTES;
  let hdr_idx = ops
    .iter()
    .position(|op| matches!(op, VolOp::WriteAt { offset, .. } if *offset == target))
    .ok_or_else(|| {
      format!("expected segment {seg_id} header write at offset {target}, ops={ops:?}")
    })?;
  let next_sb = ops[hdr_idx + 1..]
    .iter()
    .position(
      |op| matches!(op, VolOp::WriteAt { offset, .. } if *offset < SUPERBLOCK_GUARD_SIZE as u64),
    )
    .map(|rel| hdr_idx + 1 + rel);
  let end = next_sb.unwrap_or(ops.len());
  let flushed = ops[hdr_idx + 1..end]
    .iter()
    .any(|op| matches!(op, VolOp::Flush));
  assert!(
    flushed,
    "segment {seg_id} header write must be followed by flush before next superblock write; ops={:?}",
    &ops[hdr_idx..=end.min(ops.len().saturating_sub(1))]
  );
  Ok(())
}

#[test]
fn lr2_20_initial_mount_flushes_segment_header_before_superblock() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("mount-barrier"));
    let vol = FlushOrderVol::new(USABLE_SEGS);
    let _store =
      DiskObjStore::open_with_vol_and_seg(synced_cfg(dir.0.clone()), vol.clone(), SEG_BYTES)
        .await?;
    assert_seg_header_flushed_before_superblock(&vol.snapshot_ops(), 0)?;
    Ok(())
  }))
}

#[test]
fn lr2_20_segment_header_flush_error_fails_open_cleanly() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("mount-flush-err"));
    let vol = FlushOrderVol::new(USABLE_SEGS);
    vol.fail_next_seg_header_flush();
    let res =
      DiskObjStore::open_with_vol_and_seg(synced_cfg(dir.0.clone()), vol.clone(), SEG_BYTES).await;
    assert!(
      res.is_err(),
      "open must fail when segment header flush fails"
    );

    let reopened =
      DiskObjStore::open_with_vol_and_seg(synced_cfg(dir.0.clone()), vol, SEG_BYTES).await?;
    let key = ObjKey::parse("lr2_20/ok")?;
    reopened.put(&key, b"payload", PutCond::if_absent()).await?;
    assert_eq!(reopened.get(&key).await?.data, b"payload");
    Ok(())
  }))
}

#[test]
fn lr2_20_rotation_flushes_new_segment_header_before_superblock() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("rotate-barrier"));
    let vol = FlushOrderVol::new(USABLE_SEGS);
    let store =
      DiskObjStore::open_with_vol_and_seg(synced_cfg(dir.0.clone()), vol.clone(), SEG_BYTES)
        .await?;
    let chunk = vec![0x5a_u8; 20 * 1024];
    for idx in 0..4_u32 {
      vol.clear_ops();
      let key = ObjKey::parse(&format!("lr2_20/rot/{idx}"))?;
      store.put(&key, &chunk, PutCond::if_absent()).await?;
      let ops = vol.snapshot_ops();
      let seg1_off = SUPERBLOCK_GUARD_SIZE as u64 + SEG_BYTES;
      if ops
        .iter()
        .any(|op| matches!(op, VolOp::WriteAt { offset, .. } if *offset == seg1_off))
      {
        assert_seg_header_flushed_before_superblock(&ops, 1)?;
        return Ok(());
      }
    }
    Err("expected segment rotation into segment 1".into())
  }))
}
