//! Regression tests for LR1_02: cancelling a sync-group leader must hand leadership to a
//! waiting follower instead of failing unrelated writes in the same batch.

use core::{
  error::Error,
  fmt::Display,
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  DiskCfg, DiskObjStore, SyncPolicy, WitnessFile, WitnessFs, WitnessIoFuture,
  seg_proto::SUPERBLOCK_GUARD_SIZE, swap_witness_fs,
};
use anydb_spi_obj::{
  ChecksumAlg, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, UnsupportedPinned, VolKind,
  VolResult, VolStore,
};
use hio::{
  JoinHandle, Runtime,
  fs::{AtomicSyncMode, write_atomic_stream_with},
  spawn_local,
  time::timeout,
  yield_now,
};
use hio_sync::Notify;

type TestResult = Result<(), Box<dyn Error>>;

const SYNC_GROUP_BATCH: usize = 64;
const SEG_BYTES: u64 = 4 * 1024 * 1024;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-lr1-02-{tag}-{}-{nanos}", process::id()))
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

fn key(slot: usize) -> Result<ObjKey, Box<dyn Error>> {
  Ok(ObjKey::parse(&format!("lr1_02/{slot:02}"))?)
}

fn payload(slot: usize) -> Vec<u8> {
  format!("lr1_02-payload-{slot:02}").into_bytes()
}

async fn yield_rounds(rounds: usize) {
  for _ in 0..rounds {
    yield_now().await;
  }
}

/// Records the currently polled task slot so pause hooks identify the real sync-group leader.
struct TrackSlotFuture<F> {
  slot: usize,
  active: Rc<Cell<Option<usize>>>,
  inner: F,
}

impl<F> TrackSlotFuture<F> {
  fn new(slot: usize, active: Rc<Cell<Option<usize>>>, inner: F) -> Self {
    Self {
      slot,
      active,
      inner,
    }
  }
}

impl<F: Future> Future for TrackSlotFuture<F> {
  type Output = F::Output;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: `TrackSlotFuture` never moves `inner` after pinning.
    let this = unsafe { self.get_unchecked_mut() };
    let prev = this.active.replace(Some(this.slot));
    // SAFETY: `inner` is structurally pinned alongside `self`.
    let res = unsafe { Pin::new_unchecked(&mut this.inner) }.poll(cx);
    this.active.set(prev);
    res
  }
}

/// MemVolStore wrapper that pauses the first payload write so a leader can be cancelled
/// before it enters `commit_staged_locked`.
#[derive(Clone)]
struct PausingVol {
  inner: MemVolStore,
  armed: Rc<Cell<bool>>,
  paused: Rc<Cell<bool>>,
  active_slot: Rc<Cell<Option<usize>>>,
  paused_slot: Rc<Cell<Option<usize>>>,
  entered: Rc<Notify>,
  release: Rc<Notify>,
}

impl PausingVol {
  fn new(inner: MemVolStore, active_slot: Rc<Cell<Option<usize>>>) -> Self {
    Self {
      inner,
      armed: Rc::new(Cell::new(false)),
      paused: Rc::new(Cell::new(false)),
      active_slot,
      paused_slot: Rc::new(Cell::new(None)),
      entered: Rc::new(Notify::new()),
      release: Rc::new(Notify::new()),
    }
  }

  fn arm(&self) -> (Rc<Notify>, Rc<Notify>) {
    self.armed.set(true);
    (Rc::clone(&self.entered), Rc::clone(&self.release))
  }

  fn paused_slot(&self) -> Option<usize> {
    self.paused_slot.get()
  }
}

impl VolStore for PausingVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.inner.read_at(offset, buf).await
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    if self.armed.get() && !self.paused.replace(true) {
      self.paused_slot.set(self.active_slot.get());
      self.entered.notify_one();
      self.release.notified().await;
    }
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

fn io_err(err: impl Display) -> ObjErr {
  ObjErr::Backend(Box::from(err.to_string()))
}

/// Substitute witness filesystem that pauses the witness flush window.
struct PauseWitnessFs {
  pause: RefCell<Option<(Rc<Notify>, Rc<Notify>)>>,
  active_slot: Rc<Cell<Option<usize>>>,
  paused_slot: Rc<Cell<Option<usize>>>,
}

impl PauseWitnessFs {
  fn new(active_slot: Rc<Cell<Option<usize>>>) -> Self {
    Self {
      pause: RefCell::new(None),
      active_slot,
      paused_slot: Rc::new(Cell::new(None)),
    }
  }

  fn pause_next(&self, entered: Rc<Notify>, release: Rc<Notify>) {
    *self.pause.borrow_mut() = Some((entered, release));
  }

  fn paused_slot(&self) -> Option<usize> {
    self.paused_slot.get()
  }
}

impl WitnessFs for PauseWitnessFs {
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
        self.paused_slot.set(self.active_slot.get());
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

async fn collect_results(
  handles: Vec<(usize, JoinHandle<ObjResult<ObjMeta>>)>,
) -> Result<Vec<(usize, ObjResult<ObjMeta>)>, Box<dyn Error>> {
  let mut results = Vec::with_capacity(handles.len());
  for (slot, handle) in handles {
    results.push((slot, handle.await?));
  }
  Ok(results)
}

#[test]
fn lr1_02_leader_cancel_before_commit_keeps_other_writes() -> TestResult {
  let dir = CleanDir(temp_root("leader-cancel"));
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 6 * SEG_BYTES, 4096)?;
  let active_slot = Rc::new(Cell::new(None));
  let vol = PausingVol::new(mem, Rc::clone(&active_slot));
  let cfg = synced_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async move {
    let store = Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), SEG_BYTES).await?);
    let (entered, _release) = vol.arm();
    let mut handles = Vec::with_capacity(SYNC_GROUP_BATCH);
    for slot in 0..SYNC_GROUP_BATCH {
      let store = Rc::clone(&store);
      let key = key(slot)?;
      let data = payload(slot);
      let active_slot = Rc::clone(&active_slot);
      handles.push((
        slot,
        spawn_local(TrackSlotFuture::new(slot, active_slot, async move {
          store.put(&key, &data, PutCond::if_absent()).await
        })),
      ));
    }
    timeout(Duration::from_secs(10), entered.notified()).await?;

    // Cancel whichever task actually became the sync-group leader before commit.
    let leader_slot = vol
      .paused_slot()
      .ok_or("paused write must record leader slot")?;
    let leader_pos = handles
      .iter()
      .position(|(slot, _)| *slot == leader_slot)
      .ok_or("leader slot must exist in handle list")?;
    let (_, leader) = handles.remove(leader_pos);
    leader.abort();
    yield_rounds(16).await;

    let results = timeout(Duration::from_secs(10), collect_results(handles)).await??;
    for (slot, res) in &results {
      assert!(
        res.is_ok(),
        "follower write {slot} must succeed after the leader is cancelled, got {res:?}"
      );
    }
    for (slot, _) in results {
      let got = store.get(&key(slot)?).await?;
      assert_eq!(got.data, payload(slot));
    }
    Ok(())
  }))
}

#[test]
fn lr1_02_leader_cancel_in_wal_flush_reports_undetermined_and_restart_agrees() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async move {
    let dir = CleanDir(temp_root("wal-cancel"));
    let cfg = synced_cfg(dir.0.clone());
    let store = Rc::new(DiskObjStore::open(cfg.clone()).await?);
    let seed_key = ObjKey::parse("lr1_02/wal/seed")?;
    store
      .put(&seed_key, b"seed-payload", PutCond::if_absent())
      .await?;

    let active_slot = Rc::new(Cell::new(None));
    let fake = Rc::new(PauseWitnessFs::new(Rc::clone(&active_slot)));
    let fs_guard = WitnessFsGuard::install(fake.clone());
    let entered = Rc::new(Notify::new());
    let release = Rc::new(Notify::new());
    fake.pause_next(Rc::clone(&entered), release);

    let mut handles = Vec::with_capacity(SYNC_GROUP_BATCH);
    for slot in 0..SYNC_GROUP_BATCH {
      let store = Rc::clone(&store);
      let key = key(slot)?;
      let data = payload(slot);
      let active_slot = Rc::clone(&active_slot);
      handles.push((
        slot,
        spawn_local(TrackSlotFuture::new(slot, active_slot, async move {
          store.put(&key, &data, PutCond::if_absent()).await
        })),
      ));
    }
    timeout(Duration::from_secs(10), entered.notified()).await?;

    let leader_slot = fake
      .paused_slot()
      .ok_or("paused witness flush must record leader slot")?;
    let leader_pos = handles
      .iter()
      .position(|(slot, _)| *slot == leader_slot)
      .ok_or("leader slot must exist in handle list")?;
    let (_, leader) = handles.remove(leader_pos);
    leader.abort();
    yield_rounds(16).await;
    let results = timeout(Duration::from_secs(10), collect_results(handles)).await??;
    drop(fs_guard);
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(reopened.get(&seed_key).await?.data, b"seed-payload");
    for (slot, res) in results {
      let key = key(slot)?;
      match res {
        Ok(_) => assert_eq!(
          reopened.get(&key).await?.data,
          payload(slot),
          "a successful write must survive restart"
        ),
        Err(ObjErr::Cancelled) => match reopened.get(&key).await {
          Ok(got) => assert_eq!(
            got.data,
            payload(slot),
            "an undetermined write that survived restart must match its payload"
          ),
          Err(ObjErr::NotFound) => {}
          Err(err) => return Err(err.into()),
        },
        Err(err) => return Err(format!("unexpected cancelled batch result: {err}").into()),
      }
    }
    Ok(())
  }))
}

#[test]
fn lr1_02_cancelled_follower_is_dequeued_without_blocking_batch() -> TestResult {
  let dir = CleanDir(temp_root("follower-dequeue"));
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 6 * SEG_BYTES, 4096)?;
  let active_slot = Rc::new(Cell::new(None));
  let vol = PausingVol::new(mem, active_slot);
  let cfg = synced_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async move {
    let store = Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), SEG_BYTES).await?);
    let (entered, release) = vol.arm();

    let leader_store = Rc::clone(&store);
    let leader_key = key(100)?;
    let leader_data = payload(100);
    let leader = spawn_local(async move {
      leader_store
        .put(&leader_key, &leader_data, PutCond::if_absent())
        .await
    });
    timeout(Duration::from_secs(10), entered.notified()).await?;

    let mut followers = Vec::new();
    for slot in 0..4 {
      let store = Rc::clone(&store);
      let key = key(slot)?;
      let data = payload(slot);
      followers.push((
        slot,
        spawn_local(async move { store.put(&key, &data, PutCond::if_absent()).await }),
      ));
    }
    yield_rounds(32).await;

    let (_, cancelled) = followers.remove(0);
    cancelled.abort();
    yield_rounds(16).await;

    release.notify_one();
    let leader_res = timeout(Duration::from_secs(10), leader).await??;
    leader_res?;
    let results = timeout(Duration::from_secs(10), collect_results(followers)).await??;
    for (slot, res) in results {
      assert!(
        res.is_ok(),
        "remaining follower write {slot} must succeed, got {res:?}"
      );
    }
    assert_eq!(store.get(&key(100)?).await?.data, payload(100));
    for slot in 1..4 {
      assert_eq!(store.get(&key(slot)?).await?.data, payload(slot));
    }
    assert!(
      matches!(store.get(&key(0)?).await, Err(ObjErr::NotFound)),
      "a cancelled queued follower must be dequeued and never written"
    );
    let after_key = key(200)?;
    store
      .put(&after_key, b"after-dequeue", PutCond::if_absent())
      .await?;
    assert_eq!(store.get(&after_key).await?.data, b"after-dequeue");
    Ok(())
  }))
}
