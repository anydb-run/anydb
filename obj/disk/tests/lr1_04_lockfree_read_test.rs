//! Regression tests for LR1_04: lock-free committed reads, generation-scoped segment pins,
//! epoch-guarded retries across reclamation/reuse, and deferred discard for in-window readers.

use core::{error::Error, fmt::Display, future::poll_fn, pin::pin, task::Poll};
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
  DiskCfg, DiskObjStore, ReclaimBudget, SegPinTable, SyncPolicy, WitnessFile, WitnessFs,
  WitnessIoFuture,
  seg_proto::{SUPERBLOCK_GUARD_SIZE, SegmentHeader},
  swap_witness_fs,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec,
  ReadPageReq, UnsupportedPinned, VolKind, VolResult, VolStore,
};
use hio::{
  Runtime,
  fs::{AtomicSyncMode, write_atomic_stream_with},
  spawn_local, yield_now,
};
use hio_sync::Notify;

type TestResult = Result<(), Box<dyn Error>>;

const SEG_BYTES: u64 = 64 * 1024;
const SEG0_BASE: u64 = SUPERBLOCK_GUARD_SIZE as u64;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-lr1-04-{tag}-{}-{nanos}", process::id()))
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

fn raw_overwrite() -> PutCond {
  PutCond::overwrite().with_codec(CodecKind::Raw)
}

fn io_err(err: impl Display) -> ObjErr {
  ObjErr::Backend(Box::from(err.to_string()))
}

async fn read_seg_header_opt(
  mem: &MemVolStore,
  seg_id: u64,
  seg_bytes: u64,
) -> Option<SegmentHeader> {
  let base = SUPERBLOCK_GUARD_SIZE as u64 + seg_id * seg_bytes;
  let mut buf = vec![0_u8; 4096];
  mem.read_at(base, &mut buf).await.ok()?;
  SegmentHeader::decode(&buf[..64]).ok()
}

type PauseSlot = Rc<RefCell<Option<(Rc<Notify>, Rc<Notify>)>>>;

#[derive(Clone)]
struct HookVol {
  inner: MemVolStore,
  flush_pause: PauseSlot,
  read_seg0_pause: PauseSlot,
}

impl HookVol {
  fn new(inner: MemVolStore) -> Self {
    Self {
      inner,
      flush_pause: Rc::new(RefCell::new(None)),
      read_seg0_pause: Rc::new(RefCell::new(None)),
    }
  }

  fn pause_next_flush(&self) -> (Rc<Notify>, Rc<Notify>) {
    let entered = Rc::new(Notify::new());
    let release = Rc::new(Notify::new());
    *self.flush_pause.borrow_mut() = Some((Rc::clone(&entered), Rc::clone(&release)));
    (entered, release)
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
    let hook = self.flush_pause.borrow_mut().take();
    if let Some((entered, release)) = hook {
      entered.notify_one();
      release.notified().await;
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

struct PauseAfterWitnessFs {
  skip_remaining: Cell<usize>,
  pause: RefCell<Option<(Rc<Notify>, Rc<Notify>)>>,
}

impl PauseAfterWitnessFs {
  fn new() -> Self {
    Self {
      skip_remaining: Cell::new(0),
      pause: RefCell::new(None),
    }
  }

  fn arm(&self, skip_writes: usize) -> (Rc<Notify>, Rc<Notify>) {
    let entered = Rc::new(Notify::new());
    let release = Rc::new(Notify::new());
    self.skip_remaining.set(skip_writes);
    *self.pause.borrow_mut() = Some((Rc::clone(&entered), Rc::clone(&release)));
    (entered, release)
  }
}

impl WitnessFs for PauseAfterWitnessFs {
  fn write_and_sync<'a>(
    &'a self,
    file: &'a WitnessFile,
    bytes: Vec<u8>,
    sync_policy: SyncPolicy,
  ) -> WitnessIoFuture<'a> {
    Box::pin(async move {
      let (res, _) = file.write_all_at(bytes, 0).await;
      res.map_err(io_err)?;
      match sync_policy {
        SyncPolicy::Buffered => {}
        SyncPolicy::SyncData => file.sync_data().await.map_err(io_err)?,
        SyncPolicy::SyncAll => file.sync_all().await.map_err(io_err)?,
      }
      if self.skip_remaining.get() > 0 {
        self.skip_remaining.set(self.skip_remaining.get() - 1);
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

#[test]
fn seg_pin_table_isolates_generations() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let table = SegPinTable::new();
    let g1 = table.pin(3, 1);
    assert_eq!(table.pin_count(3, 1), 1);
    assert_eq!(table.pin_count(3, 2), 0);

    // Waiting on a different generation resolves immediately while generation 1 stays pinned.
    table.wait_drained(3, 2).await;

    let g2 = table.pin(3, 2);
    assert_eq!(table.pin_count(3, 2), 1);

    let g1_clone = g1.clone();
    assert_eq!(table.pin_count(3, 1), 2);
    drop(g1);
    assert_eq!(table.pin_count(3, 1), 1);

    let drained = Rc::new(Cell::new(false));
    let waiter = {
      let table = table.clone();
      let drained = Rc::clone(&drained);
      spawn_local(async move {
        table.wait_drained(3, 1).await;
        drained.set(true);
      })
    };
    yield_now().await;
    assert!(!drained.get());
    drop(g1_clone);
    waiter.await.unwrap();
    assert!(drained.get());
    assert_eq!(table.pin_count(3, 1), 0);
    assert_eq!(table.pin_count(3, 2), 1);
    drop(g2);
    assert_eq!(table.pin_count(3, 2), 0);
    Ok(())
  }))
}

#[test]
fn lockfree_reads_bypass_paused_write_and_staged_overlay() -> TestResult {
  let dir = CleanDir(temp_root("bypass-staged"));
  let cap = SEG0_BASE + 8 * SEG_BYTES;
  let mem = MemVolStore::new(cap, 4096)?;
  let hook_vol = HookVol::new(mem);
  let cfg = synced_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store =
      Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, hook_vol.clone(), SEG_BYTES).await?);
    let k1 = ObjKey::parse("lr1_04/committed").unwrap();
    let k2 = ObjKey::parse("lr1_04/staged").unwrap();
    store.put(&k1, b"committed-v1", raw_if_absent()).await?;

    let (flush_entered, flush_release) = hook_vol.pause_next_flush();
    let writer = {
      let store = Rc::clone(&store);
      let k2 = k2.clone();
      spawn_local(async move { store.put(&k2, b"staged-v2", raw_if_absent()).await })
    };
    flush_entered.notified().await;

    // While `writer` holds `catalog_gate` and `k2` is in `sync_group.staged`, every read path
    // must complete without waiting and must not expose `k2`.
    assert_eq!(store.get(&k1).await?.data, b"committed-v1");
    assert_eq!(
      store.range_read(&k1, RangeSpec { off: 0, len: 9 }).await?,
      b"committed"
    );
    assert_eq!(store.head(&k1).await?.size_byte, 12);
    assert!(store.catalog_entry(&k1).await?.is_some());

    assert!(matches!(store.get(&k2).await, Err(ObjErr::NotFound)));
    assert!(store.catalog_entry(&k2).await?.is_none());

    let listed = store.list_page(&ListPageReq::prefix("lr1_04/", 16)).await?;
    let keys: Vec<&str> = listed.item_li.iter().map(|m| m.key.as_str()).collect();
    assert_eq!(keys, vec!["lr1_04/committed"]);

    let req = ListPageReq::prefix("lr1_04/", 16);
    let scanned = store.read_page(ReadPageReq::Scan(&req)).await?;
    assert_eq!(scanned.item_li.len(), 1);
    assert_eq!(scanned.item_li[0].meta.key.as_str(), "lr1_04/committed");
    assert_eq!(scanned.item_li[0].data, b"committed-v1");

    let batch = store
      .read_page(ReadPageReq::KeyList(&[k1.clone(), k2.clone()]))
      .await?;
    assert_eq!(batch.item_li.len(), 1);
    assert_eq!(batch.item_li[0].meta.key.as_str(), "lr1_04/committed");

    flush_release.notify_one();
    writer.await.unwrap()?;
    assert_eq!(store.get(&k2).await?.data, b"staged-v2");
    Ok(())
  }))
}

#[test]
fn lsm_get_suspended_across_reclaim_and_reuse_never_returns_corrupt() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    for is_delete in [false, true] {
      let tag = if is_delete {
        "lsm-del"
      } else {
        "lsm-overwrite"
      };
      let dir = CleanDir(temp_root(tag));
      let cap = SEG0_BASE + 8 * SEG_BYTES;
      let mem = MemVolStore::new(cap, 4096)?;
      let cfg = buffered_cfg(dir.0.clone());

      let key = ObjKey::parse(&format!("lr1_04/{tag}/target")).unwrap();
      let old_val = vec![0xA1_u8; 4096];
      let new_val = vec![0xB2_u8; 4096];
      let noise_val = vec![0xC3_u8; 40 * 1024];

      let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), SEG_BYTES).await?;
      store.put(&key, &old_val, raw_if_absent()).await?;
      assert_eq!(store.seal_active_segment().await?, 0);
      store.checkpoint_catalog().await?;
      drop(store);

      // Reopen with a cold block cache so `lsm.get` performs real async disk I/O.
      let store = Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), SEG_BYTES).await?);
      let paused_in_lsm = Rc::new(Notify::new());
      let resume_reader = Rc::new(Notify::new());
      let hit_pending = Rc::new(Cell::new(false));
      let reader = {
        let store = Rc::clone(&store);
        let key = key.clone();
        let paused_in_lsm = Rc::clone(&paused_in_lsm);
        let resume_reader = Rc::clone(&resume_reader);
        let hit_pending = Rc::clone(&hit_pending);
        spawn_local(async move {
          let mut get_fut = pin!(store.get(&key));
          let first = poll_fn(|cx| Poll::Ready(get_fut.as_mut().poll(cx))).await;
          if let Poll::Ready(res) = first {
            paused_in_lsm.notify_one();
            return res;
          }
          hit_pending.set(true);
          paused_in_lsm.notify_one();
          resume_reader.notified().await;
          get_fut.await
        })
      };
      paused_in_lsm.notified().await;

      // On warm OS page cache `hio_fs::read_exact_at` may complete on the first poll.
      if hit_pending.get() {
        assert_eq!(store.pin_table().pin_count(0, 0), 0);
        if is_delete {
          assert!(store.delete(&key, DeleteCond::any()).await?);
        } else {
          store.put(&key, &new_val, raw_overwrite()).await?;
        }
        let stats = store
          .reclaim_segments(ReclaimBudget {
            max_victims: 1,
            wait_for_pins: false,
            ..ReclaimBudget::one_segment()
          })
          .await?;
        assert!(stats.segments_reclaimed >= 1);
        assert!(
          mem
            .discard_li()
            .iter()
            .any(|&(off, len)| off == SEG0_BASE && len == SEG_BYTES)
        );
        // Seal segment 1 so rotation immediately reuses free segment 0 at generation 1.
        assert_eq!(store.seal_active_segment().await?, 1);
        let noise_key = ObjKey::parse(&format!("lr1_04/{tag}/noise")).unwrap();
        store.put(&noise_key, &noise_val, raw_if_absent()).await?;
        let seg0_hdr = read_seg_header_opt(&mem, 0, SEG_BYTES)
          .await
          .ok_or("segment 0 must be reused")?;
        assert!(seg0_hdr.seg_gen() >= 1);
        resume_reader.notify_one();
      }

      let got = reader.await.unwrap();
      assert!(
        !matches!(got, Err(ObjErr::Corrupt { .. })),
        "reader returned Corrupt across reclaim/reuse: {got:?}"
      );
      if hit_pending.get() {
        if is_delete {
          assert!(matches!(got, Err(ObjErr::NotFound)));
        } else {
          assert_eq!(got?.data, new_val);
        }
      } else {
        assert_eq!(got?.data, old_val);
      }
    }
    Ok(())
  }))
}

#[test]
fn reader_entering_during_commit_reclaim_window_delays_discard_and_succeeds() -> TestResult {
  let dir = CleanDir(temp_root("commit-window"));
  let cap = SEG0_BASE + 8 * SEG_BYTES;
  let mem = MemVolStore::new(cap, 4096)?;
  let hook_vol = HookVol::new(mem.clone());
  let cfg = synced_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let key = ObjKey::parse("lr1_04/window/k").unwrap();
    let payload = vec![0x5E_u8; 4096];

    let store =
      DiskObjStore::open_with_vol_and_seg(cfg.clone(), hook_vol.clone(), SEG_BYTES).await?;
    store.put(&key, &payload, raw_if_absent()).await?;
    assert_eq!(store.seal_active_segment().await?, 0);
    store.checkpoint_catalog().await?;
    drop(store);

    let witness = Rc::new(PauseAfterWitnessFs::new());
    let _witness_guard = WitnessFsGuard::install(Rc::clone(&witness));

    let store =
      Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, hook_vol.clone(), SEG_BYTES).await?);

    // Pause a reader inside `lsm.get` before it pins segment 0.
    let paused_in_lsm = Rc::new(Notify::new());
    let resume_reader = Rc::new(Notify::new());
    let hit_pending = Rc::new(Cell::new(false));
    let reader = {
      let store = Rc::clone(&store);
      let key = key.clone();
      let paused_in_lsm = Rc::clone(&paused_in_lsm);
      let resume_reader = Rc::clone(&resume_reader);
      let hit_pending = Rc::clone(&hit_pending);
      spawn_local(async move {
        let mut get_fut = pin!(store.get(&key));
        let first = poll_fn(|cx| Poll::Ready(get_fut.as_mut().poll(cx))).await;
        if let Poll::Ready(res) = first {
          paused_in_lsm.notify_one();
          return res;
        }
        hit_pending.set(true);
        paused_in_lsm.notify_one();
        resume_reader.notified().await;
        get_fut.await
      })
    };
    paused_in_lsm.notified().await;

    if !hit_pending.get() {
      // On warm OS page cache `hio_fs::read_exact_at` may complete on the first poll.
      assert_eq!(reader.await.unwrap()?.data, payload);
      return Ok(());
    }
    assert_eq!(store.pin_table().pin_count(0, 0), 0);

    // Skip witness write #1 (`SegRelocated`) and pause witness write #2 (`SegReclaimed`)
    // before `commit_reclaim_ops_locked` applies `SegReclaimed` and bumps `reclaim_epoch`.
    let (commit_entered, commit_release) = witness.arm(1);
    let reclaim = {
      let store = Rc::clone(&store);
      spawn_local(async move {
        store
          .reclaim_segments(ReclaimBudget {
            max_victims: 1,
            ..ReclaimBudget::one_segment()
          })
          .await
      })
    };
    commit_entered.notified().await;

    // Now arm the segment-0 read pause and resume the reader so it pins `(0, 0)` inside the
    // `commit_reclaim_ops_locked` await window before `reclaim_epoch` advances.
    let (read_entered, read_release) = hook_vol.pause_next_seg0_read();
    resume_reader.notify_one();
    read_entered.notified().await;
    assert_eq!(store.pin_table().pin_count(0, 0), 1);

    // Let `SegReclaimed` apply and bump `reclaim_epoch`; `finalize_reclaim_victim_locked` must
    // wait on `pin_table.wait_drained(0, 0)` instead of calling `vol.discard` early.
    commit_release.notify_one();
    for _ in 0..16 {
      yield_now().await;
    }
    assert_eq!(store.pin_table().pin_count(0, 0), 1);
    assert!(
      mem.discard_li().is_empty(),
      "segment 0 must not be discarded while old-gen reader holds pin"
    );

    read_release.notify_one();
    let got = reader.await.unwrap()?;
    assert_eq!(got.data, payload);

    let stats = reclaim.await.unwrap()?;
    assert_eq!(stats.segments_reclaimed, 1);
    assert!(
      mem
        .discard_li()
        .iter()
        .any(|&(off, len)| off == SEG0_BASE && len == SEG_BYTES)
    );
    Ok(())
  }))
}
