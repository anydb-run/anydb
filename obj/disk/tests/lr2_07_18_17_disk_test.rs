//! Regression tests for LR2_07, LR2_18, and LR2_17 in `anydb-obj-disk`.

use core::{error::Error, fmt::Display};
use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  DiskCfg, DiskObjStore, ReclaimBudget, SyncPolicy, WitnessFile, WitnessFs, WitnessIoFuture,
  seal::{SEAL_FOOTER_LEN, SealParams, build_seal_blob},
  seg_proto::{
    SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_OFFSETS, SealFooter, SealMetaExt, SegmentHeader,
    select_superblock_quorum,
  },
  swap_witness_fs,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DeleteCond, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond,
  StreamClass, StreamGetReq, StreamPutInit, UnsupportedPinned, VolKind, VolResult, VolStore,
};
use hio::{
  Either, Runtime,
  fs::{AtomicSyncMode, write_atomic_stream_with},
  select, spawn_local, yield_now,
};
use hio_sync::Notify;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type PauseSlot = Rc<RefCell<Option<(Rc<Notify>, Rc<Notify>)>>>;

const SEG_BYTES: u64 = 64 * 1024;
const SEG0_BASE: u64 = SUPERBLOCK_GUARD_SIZE as u64;
const SEGMENT_HEADER_LEN: u64 = 64;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!(
    "anydb-lr2-07-18-17-{tag}-{}-{nanos}",
    process::id()
  ))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn buffered_cfg(root: PathBuf) -> DiskCfg {
  DiskCfg {
    root,
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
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

fn raw_if_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn io_err(err: impl Display) -> ObjErr {
  ObjErr::Backend(Box::from(err.to_string()))
}

struct HookWitnessFs {
  fail_next_writes: Cell<usize>,
  skip_before_pause: Cell<usize>,
  pause: RefCell<Option<(Rc<Notify>, Rc<Notify>)>>,
}

impl HookWitnessFs {
  fn new() -> Self {
    Self {
      fail_next_writes: Cell::new(0),
      skip_before_pause: Cell::new(0),
      pause: RefCell::new(None),
    }
  }

  fn fail_next(&self, count: usize) {
    self.fail_next_writes.set(count);
  }

  fn pause_after(&self, skip_writes: usize) -> (Rc<Notify>, Rc<Notify>) {
    let entered = Rc::new(Notify::new());
    let release = Rc::new(Notify::new());
    self.skip_before_pause.set(skip_writes);
    *self.pause.borrow_mut() = Some((Rc::clone(&entered), Rc::clone(&release)));
    (entered, release)
  }
}

impl WitnessFs for HookWitnessFs {
  fn write_and_sync<'a>(
    &'a self,
    file: &'a WitnessFile,
    bytes: Vec<u8>,
    sync_policy: SyncPolicy,
  ) -> WitnessIoFuture<'a> {
    Box::pin(async move {
      if self.fail_next_writes.get() > 0 {
        self.fail_next_writes.set(self.fail_next_writes.get() - 1);
        return Err(ObjErr::Backend("injected witness publish failure".into()));
      }
      let (res, _) = file.write_all_at(bytes, 0).await;
      res.map_err(io_err)?;
      match sync_policy {
        SyncPolicy::Buffered => {}
        SyncPolicy::SyncData => file.sync_data().await.map_err(io_err)?,
        SyncPolicy::SyncAll => file.sync_all().await.map_err(io_err)?,
      }
      if self.skip_before_pause.get() > 0 {
        self.skip_before_pause.set(self.skip_before_pause.get() - 1);
        return Ok(());
      }
      let hook = self.pause.borrow_mut().take();
      if let Some((entered, release)) = hook {
        entered.notify_one();
        release.notified().await;
      }
      Ok(())
    })
  }

  fn write_atomic<'a>(
    &'a self,
    dst_path: &'a Path,
    tmp_name: &'a str,
    bytes: Vec<u8>,
    sync_policy: SyncPolicy,
  ) -> WitnessIoFuture<'a> {
    Box::pin(async move {
      let driver = hio::current_driver();
      let sync = match sync_policy {
        SyncPolicy::Buffered => AtomicSyncMode::None,
        SyncPolicy::SyncData => AtomicSyncMode::Data,
        SyncPolicy::SyncAll => AtomicSyncMode::Full,
      };
      write_atomic_stream_with(&driver, dst_path, Some(tmp_name), sync, async move |file| {
        let (res, _) = file.write_all_at(bytes, 0).await;
        res
      })
      .await
      .map_err(io_err)
    })
  }
}

struct WitnessFsGuard(Option<Rc<dyn WitnessFs>>);

impl WitnessFsGuard {
  fn install<F: WitnessFs>(fs: Rc<F>) -> Self {
    let fs: Rc<dyn WitnessFs> = fs;
    Self(swap_witness_fs(Some(fs)))
  }
}

impl Drop for WitnessFsGuard {
  fn drop(&mut self) {
    let _ = swap_witness_fs(self.0.take());
  }
}

#[derive(Clone)]
struct HookVol {
  inner: MemVolStore,
  read_seg0_pause: PauseSlot,
}

impl HookVol {
  fn new(inner: MemVolStore) -> Self {
    Self {
      inner,
      read_seg0_pause: Rc::new(RefCell::new(None)),
    }
  }

  fn pause_next_seg0_read(&self) -> (Rc<Notify>, Rc<Notify>) {
    let entered = Rc::new(Notify::new());
    let release = Rc::new(Notify::new());
    *self.read_seg0_pause.borrow_mut() = Some((Rc::clone(&entered), Rc::clone(&release)));
    (entered, release)
  }
}

impl VolStore for HookVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    if (SEG0_BASE..SEG0_BASE + SEG_BYTES).contains(&offset) {
      let hook = self.read_seg0_pause.borrow_mut().take();
      if let Some((entered, release)) = hook {
        entered.notify_one();
        release.notified().await;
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

async fn read_sb_seq(mem: &MemVolStore) -> u64 {
  let mut raw_slots = [
    vec![0_u8; 4096],
    vec![0_u8; 4096],
    vec![0_u8; 4096],
    vec![0_u8; 4096],
  ];
  for (idx, off) in SUPERBLOCK_SLOT_OFFSETS.iter().enumerate() {
    if mem.read_at(*off, &mut raw_slots[idx]).await.is_err() {
      return 0;
    }
  }
  select_superblock_quorum([&raw_slots[0], &raw_slots[1], &raw_slots[2], &raw_slots[3]])
    .map_or(0, |q| q.sb.seq.get())
}

async fn write_seal_footer(
  mem: &MemVolStore,
  seg_id: u64,
  seg_gen: u64,
  seg_bytes: u64,
  committed_end: u64,
  live_count: u32,
) -> TestResult {
  let ext = SealMetaExt::default();
  let (blob, start_off) = build_seal_blob(SealParams {
    seg_id,
    seg_gen,
    seg_bytes,
    committed_end,
    live_count,
    ext: &ext,
  })?;
  let footer_blk = SUPERBLOCK_GUARD_SIZE as u64 + seg_id * seg_bytes + seg_bytes - 4096;
  let mut blk = vec![0_u8; 4096];
  mem.read_at(footer_blk, &mut blk).await?;
  let in_blk = (start_off - (seg_bytes - 4096)) as usize;
  blk[in_blk..in_blk + blob.len()].copy_from_slice(&blob);
  mem.write_at(footer_blk, &blk).await?;
  mem.flush().await?;
  Ok(())
}

async fn read_seal_footer(
  mem: &MemVolStore,
  seg_id: u64,
  seg_bytes: u64,
) -> TestResult<SealFooter> {
  let footer_blk = SUPERBLOCK_GUARD_SIZE as u64 + seg_id * seg_bytes + seg_bytes - 4096;
  let mut blk = vec![0_u8; 4096];
  mem.read_at(footer_blk, &mut blk).await?;
  let start = 4096 - SEAL_FOOTER_LEN;
  SealFooter::decode(&blk[start..]).map_err(|e| Box::from(format!("{e:?}")))
}

#[test]
fn lr2_07_witness_failure_invalidates_handle_without_sb_seq_split() -> TestResult {
  let dir = CleanDir(temp_root("witness-sb-split"));
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 8 * SEG_BYTES, 4096)?;
  let cfg = synced_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), SEG_BYTES).await?;
    let k0 = ObjKey::parse("lr2_07/base")?;
    store.put(&k0, b"initial", raw_if_absent()).await?;
    let seq_before = read_sb_seq(&mem).await;

    let witness = Rc::new(HookWitnessFs::new());
    let guard = WitnessFsGuard::install(Rc::clone(&witness));
    witness.fail_next(1);
    let seal_err = store.seal_active_segment().await.err();
    assert!(seal_err.is_some(), "expected witness failure during seal");
    drop(guard);

    let seq_after = read_sb_seq(&mem).await;
    assert!(seq_after > seq_before, "superblock quorum already advanced");

    // Subsequent writes must be rejected instead of proceeding with a split superblock sequence.
    let k1 = ObjKey::parse("lr2_07/after-fail")?;
    let put_err = store.put(&k1, b"blocked", raw_if_absent()).await.err();
    assert!(
      matches!(put_err, Some(ObjErr::Backend(_))),
      "expected invalidated handle error, got {put_err:?}"
    );
    Ok(())
  }))
}

#[test]
fn lr2_07_interrupted_rotation_rewrites_stale_seal_footer() -> TestResult {
  let dir = CleanDir(temp_root("stale-seal"));
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * SEG_BYTES, 4096)?;
  let cfg = buffered_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), SEG_BYTES).await?;
    let k0 = ObjKey::parse("lr2_07/rot/hist")?;
    store.put(&k0, b"hist", raw_if_absent()).await?;
    assert_eq!(store.seal_active_segment().await?, 0);

    let k1 = ObjKey::parse("lr2_07/rot/active")?;
    let payload = vec![0xAB_u8; 2048];
    store.put(&k1, &payload, raw_if_absent()).await?;
    store.checkpoint_catalog().await?;
    drop(store);

    // Write a stale seal footer whose committed_end lags behind old_boundary.commit_off.
    write_seal_footer(&mem, 1, 0, SEG_BYTES, SEGMENT_HEADER_LEN, 0).await?;

    let seg2_base = SUPERBLOCK_GUARD_SIZE as u64 + 2 * SEG_BYTES;
    let mut hdr = SegmentHeader::new(2, SEG_BYTES, 0, 0, StreamClass::Fresh, 0);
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

    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), SEG_BYTES).await?;
    let footer = read_seal_footer(&mem, 1, SEG_BYTES).await?;
    assert!(
      footer.committed_end.get() > 2048,
      "expected rewritten committed_end > 2048, got {}",
      footer.committed_end.get()
    );
    assert_eq!(footer.live_count.get(), 1);
    assert_eq!(reopened.get(&k0).await?.data, b"hist");
    assert_eq!(reopened.get(&k1).await?.data, payload);
    Ok(())
  }))
}

#[test]
fn lr2_07_nonzero_live_count_blocks_reclaim_discard() -> TestResult {
  let dir = CleanDir(temp_root("live-count-guard"));
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * SEG_BYTES, 4096)?;
  let cfg = buffered_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), SEG_BYTES).await?;
    let k0 = ObjKey::parse("lr2_07/guard/live")?;
    store.put(&k0, b"still-live", raw_if_absent()).await?;
    assert_eq!(store.seal_active_segment().await?, 0);
    store.checkpoint_catalog().await?;
    drop(store);

    // Truncate seal footer committed_end to header end so frame scan finds zero live objects
    // while seg_table still tracks live_count == 1 for segment 0.
    write_seal_footer(&mem, 0, 0, SEG_BYTES, SEGMENT_HEADER_LEN, 1).await?;

    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), SEG_BYTES).await?;
    let err = reopened
      .reclaim_segments(ReclaimBudget::one_segment())
      .await
      .err();
    assert!(
      matches!(
        err,
        Some(ObjErr::Corrupt {
          expected: 0,
          actual: 1
        })
      ),
      "expected Corrupt(0, 1), got {err:?}"
    );
    assert!(mem.discard_li().is_empty());
    Ok(())
  }))
}

#[test]
fn lr2_18_slow_stream_pin_does_not_block_puts_and_cancelled_drain_blocks_reuse() -> TestResult {
  let dir = CleanDir(temp_root("pin-nonblocking"));
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 8 * SEG_BYTES, 4096)?;
  let hook_vol = HookVol::new(mem.clone());
  let cfg = synced_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store =
      Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, hook_vol.clone(), SEG_BYTES).await?);
    let k0 = ObjKey::parse("lr2_18/stream")?;
    let payload: Vec<u8> = (0..20 * 1024)
      .map(|i| ((i * 17 + 3) & 0xff) as u8)
      .collect();
    store.put(&k0, &payload, raw_if_absent()).await?;
    assert_eq!(store.seal_active_segment().await?, 0);

    let witness = Rc::new(HookWitnessFs::new());
    let _guard = WitnessFsGuard::install(Rc::clone(&witness));
    let resume_reader = Rc::new(Notify::new());
    let collected = Rc::new(RefCell::new(Vec::new()));
    let reader = {
      let s = Rc::clone(&store);
      let key = k0.clone();
      let resume = Rc::clone(&resume_reader);
      let out = Rc::clone(&collected);
      spawn_local(async move {
        resume.notified().await;
        s.get_stream(
          StreamGetReq {
            chunk_byte: 4096,
            ..StreamGetReq::new(key)
          },
          |chunk| {
            let out = Rc::clone(&out);
            async move {
              out.borrow_mut().extend_from_slice(&chunk);
              Ok(())
            }
          },
        )
        .await
      })
    };

    // Pause witness write #1 (`SegRelocated`) before `catalog.overlay` switches off seg 0
    // so the reader pins generation 0 and stalls on `SEG0_BASE` while reclaim proceeds.
    let (commit_entered, commit_release) = witness.pause_after(0);
    let driver = async {
      commit_entered.notified().await;
      let (read_entered, read_release) = hook_vol.pause_next_seg0_read();
      resume_reader.notify_one();
      read_entered.notified().await;
      assert_eq!(store.pin_table().pin_count(0, 0), 1);

      commit_release.notify_one();
      for _ in 0..16 {
        yield_now().await;
      }
      // Lock must already be released while reclaim waits on pin drain.
      let other = ObjKey::parse("lr2_18/other")?;
      store.put(&other, b"nonblocking", raw_if_absent()).await?;
      assert_eq!(store.get(&other).await?.data, b"nonblocking");
      assert!(
        !mem
          .discard_li()
          .iter()
          .any(|&(off, len)| off == SEG0_BASE && len == SEG_BYTES),
        "seg 0 must not be discarded while reader pin is held"
      );
      Ok::<Rc<Notify>, ObjErr>(read_release)
    };

    let mut budget = ReclaimBudget::one_segment();
    budget.wait_for_pins = true;
    let race = select(Box::pin(store.reclaim_segments(budget)), Box::pin(driver)).await;
    let Either::Right(Ok(read_release)) = race else {
      return Err("expected driver branch to cancel reclaim wait_drained".into());
    };

    // Rotate across segments while seg 0 remains pinned: seg 0 must never be reused or discarded.
    for i in 0..8_u32 {
      let k = ObjKey::parse(&format!("lr2_18/rot/{i}"))?;
      store.put(&k, b"rot-data", raw_if_absent()).await?;
      let _ = store.seal_active_segment().await?;
      assert_ne!(
        store.active_seg_id(),
        0,
        "pinned old-gen seg 0 must not be reused before pin drops"
      );
      assert!(
        !mem
          .discard_li()
          .iter()
          .any(|&(off, len)| off == SEG0_BASE && len == SEG_BYTES)
      );
    }

    read_release.notify_one();
    let total = reader.await.unwrap()?;
    assert_eq!(total, payload.len() as u64);
    assert_eq!(*collected.borrow(), payload);
    assert_eq!(store.pin_table().pin_count(0, 0), 0);

    // Next rotation drains ready pending discards and discards seg 0 cleanly.
    let _ = store.seal_active_segment().await?;
    assert!(
      mem
        .discard_li()
        .iter()
        .any(|&(off, len)| off == SEG0_BASE && len == SEG_BYTES),
      "expected seg 0 to be discarded after pin dropped"
    );
    Ok(())
  }))
}

#[test]
fn lr2_17_many_small_objects_per_segment_rotates_without_spurious_volume_full() -> TestResult {
  let dir = CleanDir(temp_root("many-small"));
  let seg_bytes = 1024 * 1024_u64;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes, 4096)?;
  let cfg = buffered_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?;
    let mut small = Vec::with_capacity(1200);
    for i in 0..1200_u32 {
      let key = ObjKey::parse(&format!("s/{i:04}"))?;
      let payload = vec![(i & 0xff) as u8; 512];
      store.put(&key, &payload, raw_if_absent()).await?;
      small.push((key, payload));
    }
    assert_eq!(store.seal_active_segment().await?, 0);

    let mut big = Vec::with_capacity(6);
    for i in 0..6_u32 {
      let key = ObjKey::parse(&format!("b/{i}"))?;
      let payload = vec![0x40 + i as u8; 900 * 1024];
      store.put(&key, &payload, raw_if_absent()).await?;
      big.push((key, payload));
    }

    // Forces rotation into the final free segment and multi-pass foreground reclaim of seg 0
    // (>1024 small objects, exceeding single-pass foreground_urgent max_relocate_items).
    let trigger = ObjKey::parse("lr2_17/trigger")?;
    let trigger_val = vec![0x7E_u8; 200 * 1024];
    store.put(&trigger, &trigger_val, raw_if_absent()).await?;

    assert_eq!(store.get(&trigger).await?.data, trigger_val);
    for (k, v) in &small {
      assert_eq!(&store.get(k).await?.data, v);
    }
    for (k, v) in &big {
      assert_eq!(&store.get(k).await?.data, v);
    }
    Ok(())
  }))
}

#[test]
fn lr2_17_big_put_stream_with_one_free_segment_succeeds_or_fails_cleanly() -> TestResult {
  let dir = CleanDir(temp_root("big-stream"));
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * SEG_BYTES, 4096)?;
  let cfg = buffered_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg, mem, SEG_BYTES).await?;
    let k0 = ObjKey::parse("lr2_17/s0")?;
    let k1 = ObjKey::parse("lr2_17/s1")?;
    let k2 = ObjKey::parse("lr2_17/s2")?;
    let v0 = vec![0x11_u8; 40 * 1024];
    let v1 = vec![0x22_u8; 40 * 1024];
    let v2 = vec![0x33_u8; 40 * 1024];
    store.put(&k0, &v0, raw_if_absent()).await?;
    assert_eq!(store.seal_active_segment().await?, 0);
    store.put(&k1, &v1, raw_if_absent()).await?;
    assert_eq!(store.seal_active_segment().await?, 1);
    store.put(&k2, &v2, raw_if_absent()).await?;
    assert_eq!(store.free_seg_count(), 1);

    // Case 1: all 3 segments live, 1 free reserve segment; big put_stream must either succeed
    // or fail cleanly with Backend("volume full") without deadlock or data loss.
    let stream_key = ObjKey::parse("lr2_17/big-live")?;
    let stream_payload: Vec<u8> = (0..50 * 1024).map(|i| ((i * 13) & 0xff) as u8).collect();
    let mut sent = false;
    let live_res = store
      .put_stream(
        StreamPutInit {
          chunk_byte: 64 * 1024,
          ..StreamPutInit::new(stream_key.clone(), raw_if_absent())
        },
        || {
          let out = if sent {
            None
          } else {
            sent = true;
            Some(stream_payload.clone())
          };
          async move { Ok(out) }
        },
      )
      .await;
    match live_res {
      Ok(_) => assert_eq!(store.get(&stream_key).await?.data, stream_payload),
      Err(ObjErr::Backend(_)) => {}
      Err(other) => return Err(format!("unexpected put_stream error: {other:?}").into()),
    }
    assert_eq!(store.get(&k0).await?.data, v0);
    assert_eq!(store.get(&k1).await?.data, v1);
    assert_eq!(store.get(&k2).await?.data, v2);

    // Case 2: delete seg 0 so reclaim can free a segment; big put_stream must succeed cleanly.
    assert!(store.delete(&k0, DeleteCond::any()).await?);
    let ok_key = ObjKey::parse("lr2_17/big-reclaim")?;
    let mut sent2 = false;
    store
      .put_stream(
        StreamPutInit {
          chunk_byte: 64 * 1024,
          ..StreamPutInit::new(ok_key.clone(), raw_if_absent())
        },
        || {
          let out = if sent2 {
            None
          } else {
            sent2 = true;
            Some(stream_payload.clone())
          };
          async move { Ok(out) }
        },
      )
      .await?;
    assert_eq!(store.get(&ok_key).await?.data, stream_payload);
    assert_eq!(store.get(&k1).await?.data, v1);
    assert_eq!(store.get(&k2).await?.data, v2);
    Ok(())
  }))
}
