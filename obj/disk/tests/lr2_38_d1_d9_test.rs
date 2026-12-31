//! Regression tests for LR2_38 D1 (fatal EIO flush invalidation vs transient retry)
//! and D9 (compaction manifest `sync_dir` cancellation reload recovery).

use core::{error::Error, future::poll_fn, task::Poll};
use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs, io,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  CATALOG_DIR, DiskCfg, DiskObjStore, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE,
};
use anydb_spi_obj::{
  ChecksumAlg, ObjErr, ObjKey, ObjStore, PutCond, UnsupportedPinned, VolErr, VolKind, VolResult,
  VolStore,
};
use hio::{Runtime, spawn_local};

type TestResult = Result<(), Box<dyn Error>>;

const SEG_BYTES: u64 = 64 * 1024;
const USABLE_SEGS: u64 = 4;
const CATALOG_MAN_FILE: &str = "catalog.man";

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-lr2-38-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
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

#[derive(Clone, Copy)]
enum FlushFault {
  Transient,
  #[cfg(unix)]
  FatalEio,
}

impl FlushFault {
  fn into_err(self) -> VolErr {
    match self {
      Self::Transient => {
        #[cfg(unix)]
        {
          VolErr::Io(Box::new(io::Error::from_raw_os_error(11)))
        }
        #[cfg(not(unix))]
        {
          VolErr::Io(Box::new(io::Error::other("transient flush error")))
        }
      }
      #[cfg(unix)]
      Self::FatalEio => VolErr::Io(Box::new(io::Error::from_raw_os_error(5))),
    }
  }
}

#[derive(Clone)]
struct FaultFlushVol {
  inner: MemVolStore,
  next_flush_fault: Rc<Cell<Option<FlushFault>>>,
  flush_faults_hit: Rc<Cell<usize>>,
  seg_write_offsets: Rc<RefCell<Vec<u64>>>,
}

impl FaultFlushVol {
  fn new(usable_segs: u64) -> Result<Self, Box<dyn Error>> {
    let cap = SUPERBLOCK_GUARD_SIZE as u64 + usable_segs * SEG_BYTES;
    Ok(Self {
      inner: MemVolStore::new(cap, 4096)?,
      next_flush_fault: Rc::new(Cell::new(None)),
      flush_faults_hit: Rc::new(Cell::new(0)),
      seg_write_offsets: Rc::new(RefCell::new(Vec::new())),
    })
  }

  fn fail_next_flush(&self, fault: FlushFault) {
    self.next_flush_fault.set(Some(fault));
  }

  fn flush_faults_hit(&self) -> usize {
    self.flush_faults_hit.get()
  }

  fn clear_seg_writes(&self) {
    self.seg_write_offsets.borrow_mut().clear();
  }

  fn first_seg_write_offset(&self) -> Option<u64> {
    self.seg_write_offsets.borrow().first().copied()
  }
}

impl VolStore for FaultFlushVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.inner.read_at(offset, buf).await
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    if offset >= SUPERBLOCK_GUARD_SIZE as u64 {
      self.seg_write_offsets.borrow_mut().push(offset);
    }
    self.inner.write_at(offset, data).await
  }

  async fn flush(&self) -> VolResult<()> {
    if let Some(fault) = self.next_flush_fault.take() {
      self.flush_faults_hit.set(self.flush_faults_hit.get() + 1);
      return Err(fault.into_err());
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

fn read_manifest(cat_dir: &Path) -> Result<Vec<u8>, Box<dyn Error>> {
  Ok(fs::read(cat_dir.join(CATALOG_MAN_FILE))?)
}

#[test]
fn lr2_38_d1_transient_flush_io_rolls_back_and_retries() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("d1-transient"));
    let cfg = synced_cfg(dir.0.clone());
    let vol = FaultFlushVol::new(USABLE_SEGS)?;
    let store =
      Rc::new(DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol.clone(), SEG_BYTES).await?);

    // Move active_seg_off past page 0 so offset reuse is distinguishable from page 0 RMW.
    let k_seed = ObjKey::parse("lr2_38/d1/seed")?;
    let seed_val = vec![b's'; 4100];
    store.put(&k_seed, &seed_val, PutCond::if_absent()).await?;

    let k_fail_1 = ObjKey::parse("lr2_38/d1/fail1")?;
    let k_fail_2 = ObjKey::parse("lr2_38/d1/fail2")?;
    let k_ok = ObjKey::parse("lr2_38/d1/ok")?;
    let payload = vec![b'x'; 5000];

    vol.clear_seg_writes();
    vol.fail_next_flush(FlushFault::Transient);

    let s1 = Rc::clone(&store);
    let k1 = k_fail_1.clone();
    let p1 = payload.clone();
    let t1 = spawn_local(async move { s1.put(&k1, &p1, PutCond::if_absent()).await });

    let s2 = Rc::clone(&store);
    let k2 = k_fail_2.clone();
    let p2 = payload.clone();
    let t2 = spawn_local(async move { s2.put(&k2, &p2, PutCond::if_absent()).await });

    let r1 = t1.await?;
    let r2 = t2.await?;
    assert_eq!(
      vol.flush_faults_hit(),
      1,
      "expected single injected flush failure"
    );
    assert!(
      r1.is_err(),
      "first concurrent write must fail on flush error"
    );
    assert!(
      r2.is_err(),
      "second concurrent write must fail with batch error"
    );
    let failed_off = vol
      .first_seg_write_offset()
      .ok_or("expected segment write before failed flush")?;

    // Subsequent write must succeed because transient flush IO must not invalidate the handle.
    vol.clear_seg_writes();
    store.put(&k_ok, &payload, PutCond::if_absent()).await?;
    let retry_off = vol
      .first_seg_write_offset()
      .ok_or("expected segment write for retry commit")?;
    assert_eq!(
      retry_off, failed_off,
      "retry after transient flush IO must reuse the uncommitted segment offset"
    );
    drop(store);

    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, vol, SEG_BYTES).await?;
    assert_eq!(reopened.get(&k_seed).await?.data, seed_val);
    assert_eq!(reopened.get(&k_ok).await?.data, payload);
    assert!(matches!(
      reopened.get(&k_fail_1).await,
      Err(ObjErr::NotFound)
    ));
    assert!(matches!(
      reopened.get(&k_fail_2).await,
      Err(ObjErr::NotFound)
    ));
    Ok(())
  }))
}

#[cfg(unix)]
#[test]
fn lr2_38_d1_fatal_eio_invalidates_handle_and_rejects_writes() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("d1-fatal-eio"));
    let cfg = synced_cfg(dir.0.clone());
    let vol = FaultFlushVol::new(USABLE_SEGS)?;
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol.clone(), SEG_BYTES).await?;

    let k_seed = ObjKey::parse("lr2_38/d1/eio_seed")?;
    let k_eio = ObjKey::parse("lr2_38/d1/eio_fail")?;
    let k_after = ObjKey::parse("lr2_38/d1/eio_after")?;
    store.put(&k_seed, b"seed", PutCond::if_absent()).await?;

    vol.fail_next_flush(FlushFault::FatalEio);
    let first_err = store
      .put(&k_eio, b"boom", PutCond::if_absent())
      .await
      .err()
      .ok_or("expected fatal EIO flush failure")?;
    assert_eq!(vol.flush_faults_hit(), 1, "expected fatal EIO flush hit");
    assert!(
      !first_err.to_string().is_empty(),
      "fatal flush error should be non-empty"
    );

    let after_err = store
      .put(&k_after, b"rejected", PutCond::if_absent())
      .await
      .err()
      .ok_or("expected subsequent write to be rejected after fatal EIO")?;
    assert!(
      after_err.to_string().contains("invalidated"),
      "expected invalidated handle rejection, got: {after_err}"
    );
    assert_eq!(
      vol.flush_faults_hit(),
      1,
      "rejected write must not reach flush"
    );
    drop(store);

    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, vol, SEG_BYTES).await?;
    assert_eq!(reopened.get(&k_seed).await?.data, b"seed");
    assert!(matches!(reopened.get(&k_eio).await, Err(ObjErr::NotFound)));
    assert!(matches!(
      reopened.get(&k_after).await,
      Err(ObjErr::NotFound)
    ));
    Ok(())
  }))
}

#[test]
fn lr2_38_d9_cancel_compact_at_manifest_sync_dir_reloads_next_step() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("d9-sync-dir-cancel"));
    let cfg = synced_cfg(dir.0.clone());
    let cat_dir = dir.0.join(CATALOG_DIR);
    let store = DiskObjStore::open(cfg.clone()).await?;

    // Five checkpoints produce >= 5 L0 segments whose merged L1 output exceeds 10 * 1024 bytes,
    // so a subsequent compaction step with target_bytes=1024 immediately has L1 -> L2 work.
    for round in 0..5_u32 {
      for i in 0..150_u32 {
        let key = ObjKey::parse(&format!("lr2_38/d9/r{round}/k{i:04}"))?;
        let val = format!("val-{round}-{i:04}");
        store
          .put(&key, val.as_bytes(), PutCond::overwrite())
          .await?;
      }
      let _ = store.checkpoint_catalog().await?;
    }

    let man_before = read_manifest(&cat_dir)?;
    let mut fut = Box::pin(store.compact_catalog_step_with_target(1024));
    let mut cancelled = false;
    let _ = poll_fn(|cx| match fut.as_mut().poll(cx) {
      Poll::Pending => {
        if let Ok(cur) = read_manifest(&cat_dir)
          && cur != man_before
        {
          cancelled = true;
          return Poll::Ready(Ok(false));
        }
        Poll::Pending
      }
      Poll::Ready(res) => Poll::Ready(res),
    })
    .await?;
    drop(fut);

    assert!(
      cancelled,
      "expected compaction future to be cancelled while suspended at post-rename sync_dir"
    );
    let man_after_cancel = read_manifest(&cat_dir)?;
    assert_ne!(
      man_after_cancel, man_before,
      "manifest rename must have committed before cancellation"
    );
    assert_eq!(
      store.bg_compact_runs(),
      0,
      "cancelled compaction must not increment completed run count"
    );

    // Next step must reload the newly committed manifest_gen instead of looping on conflict.
    let compacted = store.compact_catalog_step_with_target(1024).await?;
    assert!(
      compacted,
      "expected next compaction step to reload new manifest_gen and advance"
    );
    assert_eq!(store.bg_compact_runs(), 1);
    let man_after_retry = read_manifest(&cat_dir)?;
    assert_ne!(
      man_after_retry, man_after_cancel,
      "second compaction step must advance manifest again"
    );

    let probe = ObjKey::parse("lr2_38/d9/r4/k0149")?;
    assert_eq!(store.get(&probe).await?.data, b"val-4-0149");
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(reopened.get(&probe).await?.data, b"val-4-0149");
    Ok(())
  }))
}
