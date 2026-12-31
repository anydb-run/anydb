//! Fault-injection tests for LR2_05: checkpoint guard, staged hooks, and partial failures.

use core::{error::Error, fmt::Display};
use std::{
  cell::RefCell,
  env::temp_dir,
  fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_WAL_FILE, DiskCfg, DiskObjStore, SyncPolicy, WitnessFile, WitnessFs,
  WitnessIoFuture, swap_witness_fs,
};
use anydb_spi_obj::{ChecksumAlg, ObjErr, ObjKey, ObjStore, PutCond};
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
  temp_dir().join(format!("anydb-lr2-05-{tag}-{}-{nanos}", process::id()))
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

type PauseStage = (&'static str, Rc<Notify>, Rc<Notify>);

struct CkptHookWitnessFs {
  fail_stage: RefCell<Option<&'static str>>,
  pause_stage: RefCell<Option<PauseStage>>,
}

impl CkptHookWitnessFs {
  fn new() -> Self {
    Self {
      fail_stage: RefCell::new(None),
      pause_stage: RefCell::new(None),
    }
  }

  fn fail_next_stage(&self, stage: &'static str) {
    *self.fail_stage.borrow_mut() = Some(stage);
  }

  fn pause_next_stage(&self, stage: &'static str, entered: Rc<Notify>, release: Rc<Notify>) {
    *self.pause_stage.borrow_mut() = Some((stage, entered, release));
  }
}

impl WitnessFs for CkptHookWitnessFs {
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

  fn on_checkpoint_stage<'a>(&'a self, stage: &'static str) -> WitnessIoFuture<'a> {
    Box::pin(async move {
      let pause = {
        let mut slot = self.pause_stage.borrow_mut();
        if slot.as_ref().is_some_and(|(s, ..)| *s == stage) {
          slot.take()
        } else {
          None
        }
      };
      if let Some((_, entered, release)) = pause {
        entered.notify_one();
        release.notified().await;
      }
      let should_fail = {
        let mut slot = self.fail_stage.borrow_mut();
        if *slot == Some(stage) {
          *slot = None;
          true
        } else {
          false
        }
      };
      if should_fail {
        return Err(ObjErr::Backend(
          format!("injected checkpoint failure at {stage}").into(),
        ));
      }
      Ok(())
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
fn lr2_05_fail_before_seg_log_keeps_handle_writable() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("before-seg-log"));
    let cfg = synced_cfg(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k1 = ObjKey::parse("lr2_05/pre1")?;
    let k2 = ObjKey::parse("lr2_05/pre2")?;
    store.put(&k1, b"v1", PutCond::if_absent()).await?;

    let hook = Rc::new(CkptHookWitnessFs::new());
    let guard = WitnessFsGuard::install(Rc::clone(&hook));
    hook.fail_next_stage("before_seg_log");
    assert!(store.checkpoint_catalog().await.is_err());
    drop(guard);

    store.put(&k2, b"v2", PutCond::if_absent()).await?;
    store.checkpoint_catalog().await?;
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(reopened.get(&k1).await?.data, b"v1");
    assert_eq!(reopened.get(&k2).await?.data, b"v2");
    Ok(())
  }))
}

#[test]
fn lr2_05_fail_before_wal_commit_invalidates_handle_and_recovers() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("fail-before-wal"));
    let cfg = synced_cfg(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k1 = ObjKey::parse("lr2_05/fw1")?;
    let k2 = ObjKey::parse("lr2_05/fw2")?;
    store.put(&k1, b"v1", PutCond::if_absent()).await?;

    let hook = Rc::new(CkptHookWitnessFs::new());
    let guard = WitnessFsGuard::install(Rc::clone(&hook));
    hook.fail_next_stage("before_wal_commit");
    assert!(store.checkpoint_catalog().await.is_err());
    drop(guard);

    assert!(
      store.put(&k2, b"v2", PutCond::if_absent()).await.is_err(),
      "handle must be invalidated after post-manifest checkpoint failure"
    );
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(reopened.get(&k1).await?.data, b"v1");
    assert_eq!(wal_len(&dir.0)?, 0);
    reopened.put(&k2, b"v2", PutCond::if_absent()).await?;
    assert_eq!(reopened.get(&k2).await?.data, b"v2");
    Ok(())
  }))
}

#[test]
fn lr2_05_cancel_before_wal_commit_invalidates_handle_and_recovers() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("cancel-before-wal"));
    let cfg = synced_cfg(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k1 = ObjKey::parse("lr2_05/cw1")?;
    let k2 = ObjKey::parse("lr2_05/cw2")?;
    store.put(&k1, b"v1", PutCond::if_absent()).await?;

    let hook = Rc::new(CkptHookWitnessFs::new());
    let guard = WitnessFsGuard::install(Rc::clone(&hook));
    let entered = Rc::new(Notify::new());
    let release = Rc::new(Notify::new());
    hook.pause_next_stage("before_wal_commit", Rc::clone(&entered), release);
    let race = select(Box::pin(store.checkpoint_catalog()), entered.notified()).await;
    assert!(matches!(race, Either::Right(())));
    drop(guard);

    assert!(
      store.put(&k2, b"v2", PutCond::if_absent()).await.is_err(),
      "handle must be invalidated after post-manifest checkpoint cancellation"
    );
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(reopened.get(&k1).await?.data, b"v1");
    assert_eq!(wal_len(&dir.0)?, 0);
    reopened.put(&k2, b"v2", PutCond::if_absent()).await?;
    assert_eq!(reopened.get(&k2).await?.data, b"v2");
    Ok(())
  }))
}

#[test]
fn lr2_05_fail_after_wal_commit_invalidates_handle_and_recovers() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("fail-after-wal"));
    let cfg = synced_cfg(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k1 = ObjKey::parse("lr2_05/aw1")?;
    let k2 = ObjKey::parse("lr2_05/aw2")?;
    store.put(&k1, b"v1", PutCond::if_absent()).await?;

    let hook = Rc::new(CkptHookWitnessFs::new());
    let guard = WitnessFsGuard::install(Rc::clone(&hook));
    hook.fail_next_stage("after_wal_commit");
    assert!(store.checkpoint_catalog().await.is_err());
    drop(guard);

    assert!(
      store.put(&k2, b"v2", PutCond::if_absent()).await.is_err(),
      "handle must be invalidated when after_wal_commit fails before disarm"
    );
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(reopened.get(&k1).await?.data, b"v1");
    assert_eq!(wal_len(&dir.0)?, 0);
    reopened.put(&k2, b"v2", PutCond::if_absent()).await?;
    assert_eq!(reopened.get(&k2).await?.data, b"v2");
    Ok(())
  }))
}
