//! Regression tests for LR1_01: an uncertain catalog witness must never be truncated past.
//!
//! Faults are injected by a substitute witness filesystem while the WAL frames and the new
//! witness bytes already reached the page cache, so the leader never observes the flush
//! completing and the in-memory witness sequence never advances.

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
  temp_dir().join(format!("anydb-lr1-01-{tag}-{}-{nanos}", process::id()))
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

fn wal_len(root: &Path) -> Result<u64, Box<dyn Error>> {
  Ok(fs::metadata(root.join(CATALOG_DIR).join(CATALOG_WAL_FILE))?.len())
}

fn io_err(err: impl Display) -> ObjErr {
  ObjErr::Backend(Box::from(err.to_string()))
}

/// Substitute witness filesystem that wraps the real slot file and injects flush outcomes.
struct FaultWitnessFs {
  fail_sync_cnt: Cell<usize>,
  pause: RefCell<Option<(Rc<Notify>, Rc<Notify>)>>,
}

impl FaultWitnessFs {
  fn new() -> Self {
    Self {
      fail_sync_cnt: Cell::new(0),
      pause: RefCell::new(None),
    }
  }

  fn fail_next(&self, cnt: usize) {
    self.fail_sync_cnt.set(cnt);
  }

  fn pause_next(&self, entered: Rc<Notify>, release: Rc<Notify>) {
    *self.pause.borrow_mut() = Some((entered, release));
  }
}

impl WitnessFs for FaultWitnessFs {
  fn write_and_sync<'a>(
    &'a self,
    file: &'a WitnessFile,
    bytes: Vec<u8>,
    sync_policy: SyncPolicy,
  ) -> WitnessIoFuture<'a> {
    Box::pin(async move {
      let (res, _) = file.write_all_at(bytes, 0).await;
      res.map_err(io_err)?;
      let pause = self.pause.borrow_mut().take();
      if let Some((entered, release)) = pause {
        entered.notify_one();
        release.notified().await;
      }
      if self.fail_sync_cnt.get() > 0 {
        self.fail_sync_cnt.set(self.fail_sync_cnt.get() - 1);
        return Err(ObjErr::Backend(Box::from("injected witness flush error")));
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

/// Cancels a real put future while it waits inside the witness flush window.
async fn cancel_put_in_witness_flush(
  store: &DiskObjStore,
  fake: &FaultWitnessFs,
  key: &ObjKey,
) -> Result<(), Box<dyn Error>> {
  let entered = Rc::new(Notify::new());
  let release = Rc::new(Notify::new());
  fake.pause_next(Rc::clone(&entered), release);
  let race = select(
    Box::pin(store.put(key, b"cancelled-payload", PutCond::if_absent())),
    entered.notified(),
  )
  .await;
  assert!(
    matches!(race, Either::Right(())),
    "put must pause inside the witness flush window"
  );
  Ok(())
}

#[test]
fn lr1_01_cancelled_witness_flush_reconciles_and_remounts() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("cancel"));
    let cfg = synced_cfg(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await?;
    let base_key = ObjKey::parse("lr1_01/cancel/base")?;
    store.put(&base_key, b"base", PutCond::if_absent()).await?;

    let fake = Rc::new(FaultWitnessFs::new());
    let fs_guard = WitnessFsGuard::install(fake.clone());
    let cancelled_key = ObjKey::parse("lr1_01/cancel/cancelled")?;
    cancel_put_in_witness_flush(&store, &fake, &cancelled_key).await?;

    // The next batch repairs the tail: rollback witness first, then truncate.
    let after_key = ObjKey::parse("lr1_01/cancel/after")?;
    store
      .put(&after_key, b"after-payload", PutCond::if_absent())
      .await?;
    drop(fs_guard);
    assert!(
      store.catalog_entry(&cancelled_key).await?.is_none(),
      "the cancelled batch must be entirely invisible"
    );
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(reopened.get(&base_key).await?.data, b"base");
    assert_eq!(reopened.get(&after_key).await?.data, b"after-payload");
    assert!(
      reopened.catalog_entry(&cancelled_key).await?.is_none(),
      "the cancelled batch must stay invisible after remount"
    );
    Ok(())
  }))
}

#[test]
fn lr1_01_witness_flush_error_reconciles_and_remounts() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("flush-err"));
    let cfg = synced_cfg(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await?;
    let base_key = ObjKey::parse("lr1_01/flush-err/base")?;
    store.put(&base_key, b"base", PutCond::if_absent()).await?;

    let fake = Rc::new(FaultWitnessFs::new());
    let fs_guard = WitnessFsGuard::install(fake.clone());
    fake.fail_next(1);
    let failed_key = ObjKey::parse("lr1_01/flush-err/failed")?;
    assert!(
      store
        .put(&failed_key, b"failed-payload", PutCond::if_absent())
        .await
        .is_err(),
      "the put must report the injected witness flush error"
    );

    // The rollback witness republish succeeds, so the handle stays writable.
    let after_key = ObjKey::parse("lr1_01/flush-err/after")?;
    store
      .put(&after_key, b"after-payload", PutCond::if_absent())
      .await?;
    drop(fs_guard);
    assert!(
      store.catalog_entry(&failed_key).await?.is_none(),
      "the failed batch must be entirely invisible"
    );
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(reopened.get(&base_key).await?.data, b"base");
    assert_eq!(reopened.get(&after_key).await?.data, b"after-payload");
    assert!(
      reopened.catalog_entry(&failed_key).await?.is_none(),
      "the failed batch must stay invisible after remount"
    );
    Ok(())
  }))
}

#[test]
fn lr1_01_shared_handle_refresh_never_reports_corrupt() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("shared"));
    let cfg = synced_cfg(dir.0.clone());
    let first = DiskObjStore::open(cfg.clone()).await?;
    let base_key = ObjKey::parse("lr1_01/shared/base")?;
    first.put(&base_key, b"base", PutCond::if_absent()).await?;
    let second = DiskObjStore::open(cfg).await?;
    assert!(second.is_catalog_shared());

    let fake = Rc::new(FaultWitnessFs::new());
    let fs_guard = WitnessFsGuard::install(fake.clone());
    let cancelled_key = ObjKey::parse("lr1_01/shared/cancelled")?;
    cancel_put_in_witness_flush(&first, &fake, &cancelled_key).await?;

    // A peer refresh inside the uncertain window must still read the catalog.
    let _ = second.head(&base_key).await?;

    let after_key = ObjKey::parse("lr1_01/shared/after")?;
    first
      .put(&after_key, b"after-payload", PutCond::if_absent())
      .await?;
    drop(fs_guard);

    // A peer refresh after the rollback witness landed and the WAL shrank must stay clean.
    let _ = second.head(&base_key).await?;
    let after = second.get(&after_key).await?;
    assert_eq!(after.data, b"after-payload");
    assert_eq!(second.get(&base_key).await?.data, b"base");
    assert!(
      second.catalog_entry(&cancelled_key).await.is_ok(),
      "peer refresh must never report the cancelled batch as corrupt"
    );
    Ok(())
  }))
}

#[test]
fn lr1_01_failed_rollback_witness_invalidates_handle_without_truncating() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("invalid"));
    let cfg = synced_cfg(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await?;
    let base_key = ObjKey::parse("lr1_01/invalid/base")?;
    store.put(&base_key, b"base", PutCond::if_absent()).await?;

    let fake = Rc::new(FaultWitnessFs::new());
    let fs_guard = WitnessFsGuard::install(fake.clone());
    fake.fail_next(2);
    let failed_key = ObjKey::parse("lr1_01/invalid/failed")?;
    assert!(
      store
        .put(&failed_key, b"failed-payload", PutCond::if_absent())
        .await
        .is_err(),
      "the put must fail when both the witness and rollback flush fail"
    );
    let failed_wal_len = wal_len(&dir.0)?;
    let after_key = ObjKey::parse("lr1_01/invalid/after")?;
    assert!(
      store
        .put(&after_key, b"after-payload", PutCond::if_absent())
        .await
        .is_err(),
      "an invalidated handle must refuse further writes"
    );
    assert_eq!(
      wal_len(&dir.0)?,
      failed_wal_len,
      "a failed reconcile must not truncate the WAL"
    );
    drop(fs_guard);
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(reopened.get(&base_key).await?.data, b"base");
    assert!(
      reopened.catalog_entry(&failed_key).await?.is_none(),
      "the failed batch must stay invisible after remount"
    );
    assert!(
      reopened.catalog_entry(&after_key).await?.is_none(),
      "the rejected batch must stay invisible after remount"
    );
    Ok(())
  }))
}
