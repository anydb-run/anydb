//! Regression tests for `DiskObjStore::delete` with `DeleteMatch::IfVersion(0)`:
//! read-only fence probes must bypass the write queue, WAL tail repair, and volume flushes
//! in both `Buffered` and `SyncGroup` modes while preserving stale-epoch enforcement and
//! shared-catalog fence visibility.

use core::{
  error::Error,
  pin::Pin,
  task::{Context, Poll},
};
use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs,
  future::Future,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DeleteCond, ObjErr, ObjKey, ObjStore, PutCond, UnsupportedPinned,
  VolKind, VolResult, VolStore,
};
use anydb_spi_type::Epoch;
use hio::{Runtime, spawn_local, time::timeout, yield_now};
use hio_sync::Notify;

type TestResult = Result<(), Box<dyn Error>>;

const SEG_BYTES: u64 = 64 * 1024;
const SEG0_BASE: u64 = SUPERBLOCK_GUARD_SIZE as u64;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!(
    "anydb-if-ver0-probe-{tag}-{}-{nanos}",
    process::id()
  ))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn make_cfg(root: PathBuf, sync_policy: SyncPolicy) -> DiskCfg {
  DiskCfg {
    root,
    block_byte: 4096,
    sync_policy,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

type PauseSlot = Rc<RefCell<Option<(Rc<Notify>, Rc<Notify>)>>>;

#[derive(Clone)]
struct FlushPauseVol {
  inner: MemVolStore,
  flush_cnt: Rc<Cell<u64>>,
  flush_pause: PauseSlot,
}

impl FlushPauseVol {
  fn new(inner: MemVolStore) -> Self {
    Self {
      inner,
      flush_cnt: Rc::new(Cell::new(0)),
      flush_pause: Rc::new(RefCell::new(None)),
    }
  }

  fn pause_next_flush(&self) -> (Rc<Notify>, Rc<Notify>) {
    let entered = Rc::new(Notify::new());
    let release = Rc::new(Notify::new());
    *self.flush_pause.borrow_mut() = Some((Rc::clone(&entered), Rc::clone(&release)));
    (entered, release)
  }
}

impl VolStore for FlushPauseVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.inner.read_at(offset, buf).await
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    self.inner.write_at(offset, data).await
  }

  async fn flush(&self) -> VolResult<()> {
    self.flush_cnt.set(self.flush_cnt.get().saturating_add(1));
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

/// Polls `fut` once immediately to verify a fast-path future completes without yielding.
struct PollOnceFuture<F>(F);

impl<F: Future + Unpin> Future for PollOnceFuture<F> {
  type Output = Option<F::Output>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    match Pin::new(&mut self.0).poll(cx) {
      Poll::Ready(out) => Poll::Ready(Some(out)),
      Poll::Pending => Poll::Ready(None),
    }
  }
}

#[test]
fn buffered_and_sync_group_if_version0_checks_fence_without_mutating_state() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    for (tag, policy) in [
      ("buffered", SyncPolicy::Buffered),
      ("sync-data", SyncPolicy::SyncData),
    ] {
      let dir = CleanDir(temp_root(tag));
      let cap = SEG0_BASE + 8 * SEG_BYTES;
      let mem = MemVolStore::new(cap, 4096)?;
      let cfg = make_cfg(dir.0.clone(), policy);
      let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), SEG_BYTES).await?;

      let k_live = ObjKey::parse("probe/live")?;
      let k_absent = ObjKey::parse("probe/absent")?;
      let meta = store
        .put(
          &k_live,
          b"live-payload",
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await?;
      assert_eq!(meta.version, 1);

      // Unfenced probe and epoch-0 probe on an unfenced scope both return Ok(false).
      assert!(!store.delete(&k_live, DeleteCond::if_version(0)).await?);
      assert!(
        !store
          .delete(
            &k_live,
            DeleteCond::if_version(0).with_fence("scope-a", Epoch(0)),
          )
          .await?
      );

      assert_eq!(store.fence_epoch("scope-a", Epoch(5)).await?, Epoch(5));
      let stats_before = store.lock_and_probe_stats();
      let witness_before = store.witness_publish_count();

      // Stale probes strictly reject with StaleEpoch on both live and absent keys.
      for key in [&k_live, &k_absent] {
        for stale_epoch in [Epoch(0), Epoch(4)] {
          let probe = Box::pin(store.delete(
            key,
            DeleteCond::if_version(0).with_fence("scope-a", stale_epoch),
          ));
          let res = PollOnceFuture(probe)
            .await
            .ok_or("single-handle IfVersion(0) probe must resolve in one poll")?;
          assert!(matches!(
            res,
            Err(ObjErr::StaleEpoch { expected, actual })
              if expected == Epoch(5) && actual == stale_epoch
          ));
        }
      }

      // Valid and higher-epoch probes return Ok(false) and must not advance fence_cache.
      assert!(
        !store
          .delete(
            &k_live,
            DeleteCond::if_version(0).with_fence("scope-a", Epoch(5)),
          )
          .await?
      );
      assert!(
        !store
          .delete(
            &k_live,
            DeleteCond::if_version(0).with_fence("scope-a", Epoch(9)),
          )
          .await?
      );
      assert!(
        !store
          .delete(
            &k_live,
            DeleteCond::if_version(0).with_fence("scope-a", Epoch(5)),
          )
          .await?
      );

      assert_eq!(store.lock_and_probe_stats(), stats_before);
      assert_eq!(store.witness_publish_count(), witness_before);

      let got = store.get(&k_live).await?;
      assert_eq!(got.data, b"live-payload");
      assert_eq!(got.meta.version, 1);

      // Reopened handle preserves the persisted fence and rejects stale probes.
      drop(store);
      let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem, SEG_BYTES).await?;
      let reopened_stale = reopened
        .delete(
          &k_live,
          DeleteCond::if_version(0).with_fence("scope-a", Epoch(4)),
        )
        .await;
      assert!(matches!(
        reopened_stale,
        Err(ObjErr::StaleEpoch { expected, actual })
          if expected == Epoch(5) && actual == Epoch(4)
      ));
      assert!(
        !reopened
          .delete(
            &k_live,
            DeleteCond::if_version(0).with_fence("scope-a", Epoch(5)),
          )
          .await?
      );

      // Real versioned delete still removes the live object cleanly.
      assert!(
        reopened
          .delete(
            &k_live,
            DeleteCond::if_version(1).with_fence("scope-a", Epoch(5)),
          )
          .await?
      );
      assert!(matches!(reopened.get(&k_live).await, Err(ObjErr::NotFound)));
    }
    Ok(())
  }))
}

#[test]
fn sync_group_if_version0_bypasses_paused_write_queue_and_reads_staged_fence() -> TestResult {
  let dir = CleanDir(temp_root("sync-bypass"));
  let cap = SEG0_BASE + 8 * SEG_BYTES;
  let mem = MemVolStore::new(cap, 4096)?;
  let hook_vol = FlushPauseVol::new(mem);
  let cfg = make_cfg(dir.0.clone(), SyncPolicy::SyncData);
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store =
      Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, hook_vol.clone(), SEG_BYTES).await?);
    let k1 = ObjKey::parse("sync/committed")?;
    let k2 = ObjKey::parse("sync/staged")?;
    let k3 = ObjKey::parse("sync/queued")?;

    store
      .put(
        &k1,
        b"committed-v1",
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    assert_eq!(store.fence_epoch("scope-live", Epoch(3)).await?, Epoch(3));

    let flush_before = hook_vol.flush_cnt.get();
    let witness_before = store.witness_publish_count();
    let stats_before = store.lock_and_probe_stats();

    let (flush_entered, flush_release) = hook_vol.pause_next_flush();
    let staged_fence_task = {
      let store = Rc::clone(&store);
      spawn_local(async move { store.fence_epoch("scope-staged", Epoch(8)).await })
    };
    let paused_put_task = {
      let store = Rc::clone(&store);
      let k2 = k2.clone();
      spawn_local(async move {
        store
          .put(
            &k2,
            b"staged-v1",
            PutCond::if_absent().with_codec(CodecKind::Raw),
          )
          .await
      })
    };

    flush_entered.notified().await;

    // Enqueue a follower write while the active sync-group batch is paused in `flush()`.
    let queued_done = Rc::new(Cell::new(false));
    let queued_put_task = {
      let store = Rc::clone(&store);
      let k3 = k3.clone();
      let queued_done = Rc::clone(&queued_done);
      spawn_local(async move {
        let res = store
          .put(
            &k3,
            b"queued-v1",
            PutCond::if_absent().with_codec(CodecKind::Raw),
          )
          .await;
        queued_done.set(true);
        res
      })
    };
    yield_now().await;
    assert!(!queued_done.get());
    let stats_before_probes = store.lock_and_probe_stats();
    assert_eq!(stats_before_probes, (stats_before.0 + 1, stats_before.1));

    // Fast-path probes must resolve immediately without blocking on the paused SyncGroup.
    let stale_live = timeout(
      Duration::from_millis(200),
      store.delete(
        &k1,
        DeleteCond::if_version(0).with_fence("scope-live", Epoch(2)),
      ),
    )
    .await?;
    assert!(matches!(
      stale_live,
      Err(ObjErr::StaleEpoch { expected, actual })
        if expected == Epoch(3) && actual == Epoch(2)
    ));

    let valid_live = timeout(
      Duration::from_millis(200),
      store.delete(
        &k1,
        DeleteCond::if_version(0).with_fence("scope-live", Epoch(3)),
      ),
    )
    .await??;
    assert!(!valid_live);

    let stale_staged = timeout(
      Duration::from_millis(200),
      store.delete(
        &k1,
        DeleteCond::if_version(0).with_fence("scope-staged", Epoch(7)),
      ),
    )
    .await?;
    assert!(matches!(
      stale_staged,
      Err(ObjErr::StaleEpoch { expected, actual })
        if expected == Epoch(8) && actual == Epoch(7)
    ));

    let valid_staged = timeout(
      Duration::from_millis(200),
      store.delete(
        &k1,
        DeleteCond::if_version(0).with_fence("scope-staged", Epoch(8)),
      ),
    )
    .await??;
    assert!(!valid_staged);

    // No extra flushes, witness publishes, or flock/stat probes were issued by the probes.
    assert_eq!(hook_vol.flush_cnt.get(), flush_before + 1);
    assert_eq!(store.witness_publish_count(), witness_before);
    assert_eq!(store.lock_and_probe_stats(), stats_before_probes);
    assert!(!queued_done.get());

    flush_release.notify_one();
    assert_eq!(staged_fence_task.await??, Epoch(8));
    paused_put_task.await??;
    queued_put_task.await??;
    assert!(queued_done.get());

    assert_eq!(store.get(&k1).await?.data, b"committed-v1");
    assert_eq!(store.get(&k2).await?.data, b"staged-v1");
    assert_eq!(store.get(&k3).await?.data, b"queued-v1");
    Ok(())
  }))
}

#[test]
fn shared_catalog_if_version0_observes_persisted_fence_updates() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    for (tag, policy) in [
      ("shared-buffered", SyncPolicy::Buffered),
      ("shared-sync", SyncPolicy::SyncData),
    ] {
      let dir = CleanDir(temp_root(tag));
      let cfg = make_cfg(dir.0.clone(), policy);
      let s1 = DiskObjStore::open(cfg.clone()).await?;
      let s2 = DiskObjStore::open(cfg).await?;

      let key = ObjKey::parse("shared/obj")?;
      s1.put(
        &key,
        b"shared-payload",
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;

      // Fence committed via `s2` in WAL must be observed by `s1`'s `IfVersion(0)` probe.
      assert_eq!(s2.fence_epoch("shared-scope", Epoch(5)).await?, Epoch(5));
      let err_wal = s1
        .delete(
          &key,
          DeleteCond::if_version(0).with_fence("shared-scope", Epoch(4)),
        )
        .await;
      assert!(matches!(
        err_wal,
        Err(ObjErr::StaleEpoch { expected, actual })
          if expected == Epoch(5) && actual == Epoch(4)
      ));
      assert!(
        !s1
          .delete(
            &key,
            DeleteCond::if_version(0).with_fence("shared-scope", Epoch(5)),
          )
          .await?
      );

      // Fence checkpointed into `catalog.idx` via `s2` must also be observed by `s1`.
      assert_eq!(s2.fence_epoch("shared-scope", Epoch(9)).await?, Epoch(9));
      s2.checkpoint_catalog().await?;
      let err_idx = s1
        .delete(
          &key,
          DeleteCond::if_version(0).with_fence("shared-scope", Epoch(8)),
        )
        .await;
      assert!(matches!(
        err_idx,
        Err(ObjErr::StaleEpoch { expected, actual })
          if expected == Epoch(9) && actual == Epoch(8)
      ));
      assert!(
        !s1
          .delete(
            &key,
            DeleteCond::if_version(0).with_fence("shared-scope", Epoch(9)),
          )
          .await?
      );

      assert_eq!(s1.get(&key).await?.data, b"shared-payload");
      assert_eq!(s2.get(&key).await?.data, b"shared-payload");
    }
    Ok(())
  }))
}
