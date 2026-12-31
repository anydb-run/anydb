//! ST1_13 active-boundary recovery, fail-closed corruption, and interrupted rotation tests.

use std::{
  cell::RefCell,
  env::temp_dir,
  error::Error,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  DiskCfg, DiskObjStore, SyncPolicy,
  seal::{SealParams, build_seal_blob},
  seg_proto::{
    SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_OFFSETS, SealMetaExt, SegmentHeader,
    select_superblock_quorum,
  },
};
use anydb_spi_obj::{
  ChecksumAlg, DeleteCond, ObjErr, ObjKey, ObjStore, PutCond, StreamClass, UnsupportedPinned,
  VolKind, VolResult, VolStore,
};
use hio::Runtime;
use zerocopy::little_endian::U64;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type SegReadLog = Rc<RefCell<Vec<(u64, usize)>>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-st1-13-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn test_cfg(root: PathBuf) -> DiskCfg {
  DiskCfg {
    root,
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

#[derive(Clone)]
struct SegReadVol {
  inner: MemVolStore,
  seg_bytes: u64,
  reads: SegReadLog,
}

impl SegReadVol {
  fn new(inner: MemVolStore, seg_bytes: u64) -> Self {
    Self {
      inner,
      seg_bytes,
      reads: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn historical_reads(&self, active_seg_id: u64) -> Vec<(u64, usize)> {
    self
      .reads
      .borrow()
      .iter()
      .copied()
      .filter(|(seg_id, _)| *seg_id < active_seg_id)
      .collect()
  }
}

impl VolStore for SegReadVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    let guard = SUPERBLOCK_GUARD_SIZE as u64;
    let end = offset.saturating_add(buf.len() as u64);
    if end > guard {
      let mut cur = offset.max(guard);
      while cur < end {
        let seg_id = (cur - guard) / self.seg_bytes;
        let seg_end = guard + (seg_id + 1) * self.seg_bytes;
        let chunk_end = end.min(seg_end);
        self
          .reads
          .borrow_mut()
          .push((seg_id, (chunk_end - cur) as usize));
        cur = chunk_end;
      }
    }
    self.inner.read_at(offset, buf).await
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

async fn seed_scaled_store(
  tag: &str,
  sealed_cnt: u32,
  seg_bytes: u64,
) -> TestResult<(CleanDir, MemVolStore, DiskCfg)> {
  let dir = CleanDir(temp_root(tag));
  let usable = u64::from(sealed_cnt) + 1;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + usable * seg_bytes, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
  for i in 0..sealed_cnt {
    let live = ObjKey::parse(&format!("st1_13/{tag}/live/{i}"))?;
    store
      .put(&live, format!("live-{i}").as_bytes(), PutCond::if_absent())
      .await?;
    let dead = ObjKey::parse(&format!("st1_13/{tag}/dead/{i}"))?;
    store.put(&dead, b"dead-orig", PutCond::if_absent()).await?;
    assert_eq!(store.seal_active_segment().await?, u64::from(i));
  }
  let dead0 = ObjKey::parse(&format!("st1_13/{tag}/dead/0"))?;
  store.put(&dead0, b"dead-new", PutCond::overwrite()).await?;
  let dead1 = ObjKey::parse(&format!("st1_13/{tag}/dead/1"))?;
  assert!(store.delete(&dead1, DeleteCond::any()).await?);
  store.checkpoint_catalog().await?;
  drop(store);
  Ok((dir, mem, cfg))
}

async fn assert_zero_historical_segment_reads(
  tag: &str,
  sealed_cnt: u32,
  seg_bytes: u64,
) -> TestResult<(u64, usize)> {
  let (dir, mem, cfg) = seed_scaled_store(tag, sealed_cnt, seg_bytes).await?;
  let vol = SegReadVol::new(mem, seg_bytes);
  let reopened = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), seg_bytes).await?;
  let active_seg_id = reopened.active_seg_id();
  assert_eq!(active_seg_id, u64::from(sealed_cnt));
  let hist = vol.historical_reads(active_seg_id);
  let hist_bytes: usize = hist.iter().map(|&(_, len)| len).sum();
  assert_eq!(
    (hist.len(), hist_bytes),
    (0, 0),
    "{tag}: cold mount read historical sealed segments {hist:?}"
  );
  let dead1 = ObjKey::parse(&format!("st1_13/{tag}/dead/1"))?;
  assert!(matches!(reopened.get(&dead1).await, Err(ObjErr::NotFound)));
  let dead0 = ObjKey::parse(&format!("st1_13/{tag}/dead/0"))?;
  assert_eq!(reopened.get(&dead0).await?.data, b"dead-new");
  let live_last = ObjKey::parse(&format!("st1_13/{tag}/live/{}", sealed_cnt - 1))?;
  assert_eq!(
    reopened.get(&live_last).await?.data,
    format!("live-{}", sealed_cnt - 1).into_bytes()
  );
  drop(reopened);
  drop(dir);
  Ok((active_seg_id, hist_bytes))
}

#[test]
fn cold_mount_reads_zero_historical_sealed_segments_scaled_2_vs_128() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    assert_eq!(
      assert_zero_historical_segment_reads("n2", 2, 16 * 1024).await?,
      (2, 0)
    );
    assert_eq!(
      assert_zero_historical_segment_reads("n128", 128, 16 * 1024).await?,
      (128, 0)
    );
    Ok(())
  }))
}

#[test]
fn corrupt_active_header_gen_and_uncheckpointed_seal_footer_fail_closed() -> TestResult {
  let seg_bytes = 64 * 1024_u64;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // Case A: active segment SegmentHeader.seg_gen disagrees with checkpointed active_boundary.
    let dir_a = CleanDir(temp_root("corrupt-active-gen"));
    let mem_a = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096)?;
    let cfg_a = test_cfg(dir_a.0.clone());
    let store_a =
      DiskObjStore::open_with_vol_and_seg(cfg_a.clone(), mem_a.clone(), seg_bytes).await?;
    let key = ObjKey::parse("st1_13/corrupt/active").unwrap();
    store_a
      .put(&key, b"active-payload", PutCond::if_absent())
      .await?;
    store_a.checkpoint_catalog().await?;
    drop(store_a);
    let base = SUPERBLOCK_GUARD_SIZE as u64;
    let mut page = vec![0_u8; 4096];
    mem_a.read_at(base, &mut page).await?;
    let mut hdr = SegmentHeader::decode(&page[..64]).unwrap();
    hdr.seg_gen = U64::new(hdr.seg_gen() + 1);
    page[..64].copy_from_slice(&hdr.to_bytes_sealed());
    mem_a.write_at(base, &page).await?;
    mem_a.flush().await?;
    let err = DiskObjStore::open_with_vol_and_seg(cfg_a, mem_a, seg_bytes)
      .await
      .err()
      .unwrap();
    assert!(matches!(err, ObjErr::Corrupt { .. }), "got {err:?}");

    // Case B: uncheckpointed sealed segment carries a corrupted SealFooter.
    let dir_b = CleanDir(temp_root("corrupt-seal-footer"));
    let mem_b = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096)?;
    let cfg_b = test_cfg(dir_b.0.clone());
    let store_b =
      DiskObjStore::open_with_vol_and_seg(cfg_b.clone(), mem_b.clone(), seg_bytes).await?;
    let key_b = ObjKey::parse("st1_13/corrupt/footer").unwrap();
    store_b
      .put(&key_b, b"footer-payload", PutCond::if_absent())
      .await?;
    assert_eq!(store_b.seal_active_segment().await?, 0);
    drop(store_b);
    let footer_blk_off = SUPERBLOCK_GUARD_SIZE as u64 + seg_bytes - 4096;
    let mut block = vec![0_u8; 4096];
    mem_b.read_at(footer_blk_off, &mut block).await?;
    block[4095] ^= 0xFF;
    mem_b.write_at(footer_blk_off, &block).await?;
    mem_b.flush().await?;
    let err = DiskObjStore::open_with_vol_and_seg(cfg_b, mem_b, seg_bytes)
      .await
      .err()
      .unwrap();
    assert!(matches!(err, ObjErr::Corrupt { .. }), "got {err:?}");
    Ok(())
  }))
}

#[test]
fn interrupted_rotation_recovers_without_enumerating_historical_segments() -> TestResult {
  let dir = CleanDir(temp_root("interrupted-rotation"));
  let seg_bytes = 64 * 1024_u64;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
    let k0 = ObjKey::parse("st1_13/rot/historical").unwrap();
    store.put(&k0, b"hist-value", PutCond::if_absent()).await?;
    assert_eq!(store.seal_active_segment().await?, 0);
    let k1 = ObjKey::parse("st1_13/rot/old-active").unwrap();
    store
      .put(&k1, b"active-value", PutCond::if_absent())
      .await?;
    store.checkpoint_catalog().await?;
    drop(store);

    // Simulate crash after sealing old active seg 1 and formatting new seg 2, before WAL/SB sync.
    let ext = SealMetaExt::default();
    let (blob, start_off) = build_seal_blob(SealParams {
      seg_id: 1,
      seg_gen: 0,
      seg_bytes,
      committed_end: 64,
      live_count: 0,
      ext: &ext,
    })
    .unwrap();
    let seg1_footer_blk = SUPERBLOCK_GUARD_SIZE as u64 + seg_bytes + seg_bytes - 4096;
    let mut blk = vec![0_u8; 4096];
    mem.read_at(seg1_footer_blk, &mut blk).await?;
    let in_blk = (start_off - (seg_bytes - 4096)) as usize;
    blk[in_blk..in_blk + blob.len()].copy_from_slice(&blob);
    mem.write_at(seg1_footer_blk, &blk).await?;

    let seg2_base = SUPERBLOCK_GUARD_SIZE as u64 + 2 * seg_bytes;
    let mut hdr = SegmentHeader::new(2, seg_bytes, 0, 0, StreamClass::Fresh, 0);
    let mut page = vec![0_u8; 4096];
    page[..64].copy_from_slice(&hdr.to_bytes_sealed());
    mem.write_at(seg2_base, &page).await?;

    let mut raw_slots = [
      vec![0_u8; 4096],
      vec![0_u8; 4096],
      vec![0_u8; 4096],
      vec![0_u8; 4096],
    ];
    for (idx, off) in SUPERBLOCK_SLOT_OFFSETS.iter().enumerate() {
      mem.read_at(*off, &mut raw_slots[idx]).await?;
    }
    let mut sb =
      select_superblock_quorum([&raw_slots[0], &raw_slots[1], &raw_slots[2], &raw_slots[3]])
        .unwrap()
        .sb;
    sb.active_seg_id.set(2);
    sb.next_seg_id.set(3);
    sb.advance_chain();
    let mut slot_buf = vec![0_u8; 4096];
    for (idx, off) in SUPERBLOCK_SLOT_OFFSETS.iter().enumerate() {
      slot_buf[..256].copy_from_slice(&sb.to_bytes_for_copy(idx as u16));
      mem.write_at(*off, &slot_buf).await?;
    }
    mem.flush().await?;

    let vol = SegReadVol::new(mem.clone(), seg_bytes);
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), seg_bytes).await?;
    assert_eq!(reopened.active_seg_id(), 2);
    let hist = vol.historical_reads(1);
    assert!(
      hist.is_empty(),
      "interrupted rotation recovery must not enumerate historical seg 0: {hist:?}"
    );
    assert_eq!(reopened.get(&k0).await?.data, b"hist-value");
    assert_eq!(reopened.get(&k1).await?.data, b"active-value");
    Ok(())
  }))
}
