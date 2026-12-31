//! Fault-injection tests for LR2_03 (WAL dirty guard) and LR2_19 (shared witness monotonicity).

use core::{error::Error, fmt::Display};
use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs::{self, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_WAL_FILE, DiskCfg, DiskObjStore, SyncPolicy, WitnessFile, WitnessFs,
  WitnessIoFuture, swap_witness_fs,
};
use anydb_spi_obj::{Checksum, ChecksumAlg, ObjErr, ObjKey, ObjStore, PutCond};
use hio::{
  Either, Runtime,
  fs::{AtomicSyncMode, write_atomic_stream_with},
  select,
};
use hio_sync::Notify;

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-lr2-03-19-{tag}-{}-{nanos}", process::id()))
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

fn io_err(err: impl Display) -> ObjErr {
  ObjErr::Backend(Box::from(err.to_string()))
}

fn wal_len(root: &Path) -> Result<u64, Box<dyn Error>> {
  Ok(fs::metadata(root.join(CATALOG_DIR).join(CATALOG_WAL_FILE))?.len())
}

fn encode_witness_wire(meta: [u64; 6]) -> [u8; 64] {
  let mut buf = [0_u8; 64];
  buf[0..4].copy_from_slice(b"CWIT");
  buf[4..6].copy_from_slice(&1_u16.to_le_bytes());
  for (i, val) in meta.iter().enumerate() {
    let start = 8 + i * 8;
    buf[start..start + 8].copy_from_slice(&val.to_le_bytes());
  }
  let crc = Checksum::crc32c(&buf[..60]).value;
  buf[60..64].copy_from_slice(&crc.to_le_bytes());
  buf
}

fn write_both_witnesses(root: &Path, meta: [u64; 6]) -> TestResult {
  let raw = encode_witness_wire(meta);
  let cat = root.join(CATALOG_DIR);
  fs::write(cat.join("catalog.wit.0"), raw)?;
  fs::write(cat.join("catalog.wit.1"), raw)?;
  Ok(())
}

struct WalHookWitnessFs {
  fail_wal_sync_cnt: Cell<usize>,
  pause_wal_sync: RefCell<Option<(Rc<Notify>, Rc<Notify>)>>,
  pause_witness_sync: RefCell<Option<(Rc<Notify>, Rc<Notify>)>>,
}

impl WalHookWitnessFs {
  fn new() -> Self {
    Self {
      fail_wal_sync_cnt: Cell::new(0),
      pause_wal_sync: RefCell::new(None),
      pause_witness_sync: RefCell::new(None),
    }
  }

  fn fail_next_wal_sync(&self, cnt: usize) {
    self.fail_wal_sync_cnt.set(cnt);
  }

  fn pause_next_wal_sync(&self, entered: Rc<Notify>, release: Rc<Notify>) {
    *self.pause_wal_sync.borrow_mut() = Some((entered, release));
  }

  fn pause_next_witness_sync(&self, entered: Rc<Notify>, release: Rc<Notify>) {
    *self.pause_witness_sync.borrow_mut() = Some((entered, release));
  }
}

impl WitnessFs for WalHookWitnessFs {
  fn write_and_sync<'a>(
    &'a self,
    file: &'a WitnessFile,
    bytes: Vec<u8>,
    sync_policy: SyncPolicy,
  ) -> WitnessIoFuture<'a> {
    Box::pin(async move {
      let (res, _) = file.write_all_at(bytes, 0).await;
      res.map_err(io_err)?;
      let pause = self.pause_witness_sync.borrow_mut().take();
      if let Some((entered, release)) = pause {
        entered.notify_one();
        release.notified().await;
      }
      match sync_policy {
        SyncPolicy::Buffered => Ok(()),
        SyncPolicy::SyncData => file.sync_data().await.map_err(io_err),
        SyncPolicy::SyncAll => file.sync_all().await.map_err(io_err),
      }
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

  fn sync_wal<'a>(&'a self, file: &'a WitnessFile, sync_policy: SyncPolicy) -> WitnessIoFuture<'a> {
    Box::pin(async move {
      let pause = self.pause_wal_sync.borrow_mut().take();
      if let Some((entered, release)) = pause {
        entered.notify_one();
        release.notified().await;
      }
      if self.fail_wal_sync_cnt.get() > 0 {
        self.fail_wal_sync_cnt.set(self.fail_wal_sync_cnt.get() - 1);
        return Err(ObjErr::Backend("injected wal sync failure".into()));
      }
      match sync_policy {
        SyncPolicy::Buffered => Ok(()),
        SyncPolicy::SyncData => file.sync_data().await.map_err(io_err),
        SyncPolicy::SyncAll => file.sync_all().await.map_err(io_err),
      }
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
fn lr2_03_wal_sync_failure_and_cancel_repair_cleanly() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("wal-sync"));
    let cfg = synced_cfg(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await?;
    let base = ObjKey::parse("lr2_03/base")?;
    let failed = ObjKey::parse("lr2_03/failed")?;
    let cancelled = ObjKey::parse("lr2_03/cancelled")?;
    let after = ObjKey::parse("lr2_03/after")?;

    store.put(&base, b"base", PutCond::if_absent()).await?;
    let base_wal_len = wal_len(&dir.0)?;

    let hook = Rc::new(WalHookWitnessFs::new());
    let guard = WitnessFsGuard::install(Rc::clone(&hook));

    // Injected WAL sync error must roll back WAL tail.
    hook.fail_next_wal_sync(1);
    assert!(
      store
        .put(&failed, b"fail-data", PutCond::if_absent())
        .await
        .is_err()
    );
    assert_eq!(wal_len(&dir.0)?, base_wal_len);

    // Cancelled WAL sync must keep tail dirty and be repaired by next write.
    let entered = Rc::new(Notify::new());
    let release = Rc::new(Notify::new());
    hook.pause_next_wal_sync(Rc::clone(&entered), release);
    let race = select(
      Box::pin(store.put(&cancelled, b"cancel-data", PutCond::if_absent())),
      entered.notified(),
    )
    .await;
    assert!(matches!(race, Either::Right(())));

    drop(guard);
    store.put(&after, b"after", PutCond::if_absent()).await?;
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(reopened.get(&base).await?.data, b"base");
    assert_eq!(reopened.get(&after).await?.data, b"after");
    assert!(reopened.catalog_entry(&failed).await?.is_none());
    assert!(reopened.catalog_entry(&cancelled).await?.is_none());
    Ok(())
  }))
}

#[test]
fn lr2_03_repeated_cancel_in_commit_staged_resets_inflight_and_recovers() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("wal-inflight-reset"));
    let cfg = synced_cfg(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await?;
    let base = ObjKey::parse("lr2_03/inf/base")?;
    let after = ObjKey::parse("lr2_03/inf/after")?;
    store.put(&base, b"base", PutCond::if_absent()).await?;

    let hook = Rc::new(WalHookWitnessFs::new());
    let guard = WitnessFsGuard::install(Rc::clone(&hook));
    for idx in 0..3_u32 {
      let cancel_key = ObjKey::parse(&format!("lr2_03/inf/c{idx}"))?;
      let entered = Rc::new(Notify::new());
      let release = Rc::new(Notify::new());
      hook.pause_next_wal_sync(Rc::clone(&entered), release);
      let race = select(
        Box::pin(store.put(&cancel_key, b"dropped", PutCond::if_absent())),
        entered.notified(),
      )
      .await;
      assert!(matches!(race, Either::Right(())));
    }
    drop(guard);

    store.put(&after, b"ok", PutCond::if_absent()).await?;
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(reopened.get(&base).await?.data, b"base");
    assert_eq!(reopened.get(&after).await?.data, b"ok");
    for idx in 0..3_u32 {
      let cancel_key = ObjKey::parse(&format!("lr2_03/inf/c{idx}"))?;
      assert!(reopened.catalog_entry(&cancel_key).await?.is_none());
    }
    Ok(())
  }))
}

#[test]
fn lr2_19_same_seq_cancel_allowed_but_strict_regression_refused() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("strict-regress"));
    let cfg = synced_cfg(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone())
      .await?
      .with_shared_catalog(false);
    let base = ObjKey::parse("lr2_19/base")?;
    let cancel = ObjKey::parse("lr2_19/cancel")?;
    let after = ObjKey::parse("lr2_19/after")?;
    let blocked = ObjKey::parse("lr2_19/blocked")?;

    store.put(&base, b"base", PutCond::if_absent()).await?;
    let hook = Rc::new(WalHookWitnessFs::new());
    let guard = WitnessFsGuard::install(Rc::clone(&hook));

    // Same-seq overwrite on single handle after cancel must succeed.
    let entered = Rc::new(Notify::new());
    let release = Rc::new(Notify::new());
    hook.pause_next_witness_sync(Rc::clone(&entered), release);
    let race = select(
      Box::pin(store.put(&cancel, b"c1", PutCond::if_absent())),
      entered.notified(),
    )
    .await;
    assert!(matches!(race, Either::Right(())));
    store.put(&after, b"after", PutCond::if_absent()).await?;

    // Now cancel again so witness_uncertain = true, then bump on-disk witness seq far ahead.
    let entered2 = Rc::new(Notify::new());
    let release2 = Rc::new(Notify::new());
    hook.pause_next_witness_sync(Rc::clone(&entered2), release2);
    let race2 = select(
      Box::pin(store.put(&blocked, b"c2", PutCond::if_absent())),
      entered2.notified(),
    )
    .await;
    assert!(matches!(race2, Either::Right(())));
    drop(guard);

    let disk_wal_len = wal_len(&dir.0)?;
    write_both_witnesses(&dir.0, [100, 1, 0, 0, 0, disk_wal_len])?;

    assert!(
      store
        .put(
          &ObjKey::parse("lr2_19/denied")?,
          b"no",
          PutCond::if_absent()
        )
        .await
        .is_err(),
      "strictly regressive rollback (rollback_seq < disk_seq) must be refused"
    );
    Ok(())
  }))
}

#[test]
fn lr2_19_shared_handle_stale_tail_and_monotonic_replay() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("shared-mono"));
    let cfg = synced_cfg(dir.0.clone());
    let h1 = DiskObjStore::open(cfg.clone()).await?;
    let h2 = DiskObjStore::open(cfg.clone()).await?;
    assert!(h2.is_catalog_shared());

    let k1 = ObjKey::parse("lr2_19/s1")?;
    let k2 = ObjKey::parse("lr2_19/s2")?;
    let k3 = ObjKey::parse("lr2_19/s3")?;
    let k4 = ObjKey::parse("lr2_19/s4")?;

    h1.put(&k1, b"v1", PutCond::if_absent()).await?;
    let _ = h2.head(&k1).await?;

    // Advance peer witness sequence across multiple commits before stale tail appears.
    h1.put(&k2, b"v2", PutCond::if_absent()).await?;
    h1.put(&k3, b"v3", PutCond::if_absent()).await?;
    let good_wal_len = wal_len(&dir.0)?;

    // Append trailing un-witnessed bytes to simulate a cancelled append tail.
    {
      let mut f = OpenOptions::new()
        .append(true)
        .open(dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE))?;
      f.write_all(&[0xde, 0xad, 0xbe, 0xef, 0x01, 0x02, 0x03, 0x04])?;
      f.sync_all()?;
    }

    // Peer refresh must truncate stale tail above w_seq.max(local_witness_seq) and replay cleanly.
    assert_eq!(h2.get(&k2).await?.data, b"v2");
    assert_eq!(h2.get(&k3).await?.data, b"v3");
    assert_eq!(wal_len(&dir.0)?, good_wal_len);

    // Subsequent write on h2 must advance monotonically without clobbering h1's witness slot.
    h2.put(&k4, b"v4", PutCond::if_absent()).await?;
    assert_eq!(h1.get(&k4).await?.data, b"v4");
    drop(h1);
    drop(h2);

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(reopened.get(&k1).await?.data, b"v1");
    assert_eq!(reopened.get(&k4).await?.data, b"v4");
    Ok(())
  }))
}
