//! Single-core background range compaction task and deterministic step driver for `DiskObjStore`.

use std::{
  cell::{Cell, RefCell},
  io::{Error as StdIoError, ErrorKind},
  rc::{Rc, Weak},
};

use anydb_spi_obj::{ObjErr, ObjResult, VolStore};
use hio_exec::{try_spawn_local, yield_now};
use hio_fs::{IoClass, IoOpKind, remove_file, rename, sync_dir};
use hio_sync::Notify;
use ihash::HashSet;

use crate::{
  catalog::{
    ApplyCompactionReq, CATALOG_DIR, CatalogIndex, CatalogLsm, CheckpointMeta, ChunkedCompactJob,
    L1_TARGET_BYTES, LsmSegment, TempFilesGuard, compact_segments_chunked, plan_compaction,
  },
  cfg::SyncPolicy,
  store::DiskObjStore,
};

struct InFlightGuard<'a>(&'a Cell<bool>);

impl Drop for InFlightGuard<'_> {
  fn drop(&mut self) {
    self.0.set(false);
  }
}

struct PinGuard<'a> {
  state: &'a BgCompactState,
  gens: Rc<RefCell<Vec<u64>>>,
}

impl PinGuard<'_> {
  fn release_all(&self) {
    let drained: Vec<u64> = self.gens.borrow_mut().drain(..).collect();
    self.state.unpin_all(&drained);
  }
}

impl Drop for PinGuard<'_> {
  fn drop(&mut self) {
    self.release_all();
  }
}

struct ManifestCommitGuard<'a> {
  manifest_stale: &'a Cell<bool>,
  committed: &'a Cell<bool>,
  finished: &'a Cell<bool>,
}

impl Drop for ManifestCommitGuard<'_> {
  fn drop(&mut self) {
    if self.committed.get() && !self.finished.get() {
      self.manifest_stale.set(true);
    }
  }
}

/// Shared single-core control block between `DiskObjStore` and its background catalog compactor.
pub(crate) struct BgCompactState {
  notify: Notify,
  done_notify: Notify,
  stopped: Cell<bool>,
  running: Cell<bool>,
  runs: Cell<u64>,
  err_cnt: Cell<u64>,
  last_err: RefCell<Option<String>>,
  in_flight: Cell<bool>,
  pinned_gens: RefCell<HashSet<u64>>,
  next_seg_gen: Cell<u64>,
}

impl BgCompactState {
  #[inline]
  pub(crate) fn new() -> Self {
    Self {
      notify: Notify::new(),
      done_notify: Notify::new(),
      stopped: Cell::new(false),
      running: Cell::new(false),
      runs: Cell::new(0),
      err_cnt: Cell::new(0),
      last_err: RefCell::new(None),
      in_flight: Cell::new(false),
      pinned_gens: RefCell::new(HashSet::default()),
      next_seg_gen: Cell::new(1),
    }
  }

  #[inline]
  pub(crate) fn stop(&self) {
    self.stopped.set(true);
    self.notify.notify_one();
  }

  #[inline]
  pub(crate) fn next_seg_gen(&self) -> u64 {
    self.next_seg_gen.get()
  }

  #[inline]
  pub(crate) fn sync_next_seg_gen(&self, min_next: u64) {
    self.next_seg_gen.set(self.next_seg_gen.get().max(min_next));
  }

  #[inline]
  pub(crate) fn pin(&self, seg_gen: u64) {
    self.pinned_gens.borrow_mut().insert(seg_gen);
  }

  #[inline]
  pub(crate) fn unpin_all(&self, gens: &[u64]) {
    let mut set = self.pinned_gens.borrow_mut();
    for g in gens {
      set.remove(g);
    }
  }

  #[inline]
  pub(crate) fn is_pinned(&self, seg_gen: u64) -> bool {
    self.pinned_gens.borrow().contains(&seg_gen)
  }

  pub(crate) fn reserve_seg_gen(&self, lsm: &mut CatalogLsm) -> u64 {
    let seg_gen = self.next_seg_gen.get().max(lsm.next_seg_gen()).max(1);
    let next = seg_gen.saturating_add(1);
    self.next_seg_gen.set(next);
    lsm.sync_min_next_seg_gen(next);
    self.pin(seg_gen);
    seg_gen
  }
}

struct RunningGuard<'a>(&'a BgCompactState);

impl Drop for RunningGuard<'_> {
  fn drop(&mut self) {
    self.0.running.set(false);
    self.0.done_notify.notify_waiter_li();
  }
}

async fn bg_compact_loop<V: VolStore + 'static>(
  weak: Weak<DiskObjStore<V>>,
  state: Rc<BgCompactState>,
) {
  let _running_guard = RunningGuard(&state);
  loop {
    state.notify.notified().await;
    if state.stopped.get() || weak.strong_count() == 0 {
      break;
    }
    loop {
      if state.stopped.get() {
        break;
      }
      let Some(store) = weak.upgrade() else {
        break;
      };
      if !store.manifest_stale.get() && !store.catalog.borrow().lsm.needs_compaction() {
        break;
      }
      let res = {
        let _permit = store
          .io_sched
          .acquire(
            IoClass::BACKGROUND,
            IoOpKind::Write,
            L1_TARGET_BYTES as usize,
          )
          .await;
        store
          .compact_catalog_step_inner(L1_TARGET_BYTES, Some(&state.stopped))
          .await
      };
      let keep_going = match res {
        Ok(true) => {
          *state.last_err.borrow_mut() = None;
          !state.stopped.get() && store.catalog.borrow().lsm.needs_compaction()
        }
        Ok(false) => false,
        Err(err) => {
          state.err_cnt.set(state.err_cnt.get().saturating_add(1));
          *state.last_err.borrow_mut() = Some(err.to_string());
          false
        }
      };
      drop(store);
      if !keep_going {
        break;
      }
      yield_now().await;
    }
    if state.stopped.get() || weak.strong_count() == 0 {
      break;
    }
  }
}

fn map_compact_io(err: impl Into<StdIoError>) -> ObjErr {
  let io = err.into();
  if io.kind() == ErrorKind::NotFound {
    ObjErr::NotFound
  } else {
    ObjErr::Io(Box::new(io))
  }
}

impl<V: VolStore + 'static> DiskObjStore<V> {
  /// Enables the single-core background catalog LSM compactor on the current `hio` runtime.
  ///
  /// Returns `true` when the background task is running (newly started or already active), and
  /// `false` when stopped or when no `hio` executor is entered on this thread.
  pub fn enable_bg_compactor(self: &Rc<Self>) -> bool {
    if self.bg_compact.running.get() {
      return true;
    }
    if self.bg_compact.stopped.get() {
      return false;
    }
    self.bg_compact.running.set(true);
    let state = Rc::clone(&self.bg_compact);
    let weak = Rc::downgrade(self);
    if try_spawn_local(bg_compact_loop(weak, state)).is_err() {
      self.bg_compact.running.set(false);
      return false;
    }
    self.maybe_notify_bg_compact();
    true
  }
}

impl<V: VolStore> DiskObjStore<V> {
  /// Signals the background catalog compactor task (if enabled) to exit cleanly.
  pub fn stop_bg_compactor(&self) {
    self.bg_compact.stop();
  }

  /// Signals the background catalog compactor task to exit and waits until it finishes.
  pub async fn stop_bg_compactor_wait(&self) {
    self.bg_compact.stop();
    while self.bg_compact.running.get() {
      self.bg_compact.done_notify.notified().await;
    }
  }

  /// Returns how many catalog compaction steps completed and switched the manifest.
  #[must_use]
  pub fn bg_compact_runs(&self) -> u64 {
    self.bg_compact.runs.get()
  }

  /// Returns how many background catalog compaction attempts failed.
  #[must_use]
  pub fn bg_compact_err_count(&self) -> u64 {
    self.bg_compact.err_cnt.get()
  }

  /// Returns the most recent background catalog compaction error message, if any.
  #[must_use]
  pub fn bg_compact_last_err(&self) -> Option<String> {
    self.bg_compact.last_err.borrow().clone()
  }

  /// Wakes the background catalog compactor when compaction work is queued.
  pub(crate) fn maybe_notify_bg_compact(&self) {
    if !self.bg_compact.running.get() || self.bg_compact.stopped.get() {
      return;
    }
    if self.catalog.borrow().lsm.needs_compaction() {
      self.bg_compact.notify.notify_one();
    }
  }

  /// Runs one bounded three-phase catalog compaction step (`L0 -> L1` or `Lk -> Lk+1`).
  ///
  /// Returns `Ok(true)` if the manifest switched to newly compacted segments, or `Ok(false)` if
  /// no compaction was needed, another step is already in flight, or a concurrent manifest update
  /// conflicted during commit.
  pub async fn compact_catalog_step(&self) -> ObjResult<bool> {
    self.compact_catalog_step_with_target(L1_TARGET_BYTES).await
  }

  /// Runs one bounded compaction step using an explicit target segment size for chunk splitting.
  pub async fn compact_catalog_step_with_target(&self, target_bytes: u64) -> ObjResult<bool> {
    self.compact_catalog_step_inner(target_bytes, None).await
  }

  async fn compact_catalog_step_inner(
    &self,
    target_bytes: u64,
    abort_flag: Option<&Cell<bool>>,
  ) -> ObjResult<bool> {
    if self.bg_compact.in_flight.get() {
      return Ok(false);
    }
    self.bg_compact.in_flight.set(true);
    let _in_flight = InFlightGuard(&self.bg_compact.in_flight);
    let pinned_list = Rc::new(RefCell::new(Vec::new()));
    let pin_guard = PinGuard {
      state: &self.bg_compact,
      gens: Rc::clone(&pinned_list),
    };
    let catalog_dir = self.cfg.root.join(CATALOG_DIR);

    // Phase 1 (locked): plan inputs, pin input and initial output generation, release locks.
    let guard = self.acquire_catalog_lock().await?;
    if self.needs_catalog_refresh() {
      let _ = self.reload_catalog_state_only().await?;
    }
    let planned = {
      let mut state = self.catalog.borrow_mut();
      self.bg_compact.sync_next_seg_gen(state.lsm.next_seg_gen());
      let segments = state.lsm.segments_newest_first();
      if let Some(plan) = plan_compaction(&segments, target_bytes) {
        let mut pinned = pinned_list.borrow_mut();
        for g in &plan.input_gens {
          self.bg_compact.pin(*g);
          pinned.push(*g);
        }
        let first_out_gen = self.bg_compact.reserve_seg_gen(&mut state.lsm);
        pinned.push(first_out_gen);
        let fences = state.lsm.fences().to_vec();
        let meta = CheckpointMeta {
          checkpoint_lsn: state.lsm.checkpoint_lsn(),
          max_version: state.lsm.max_version(),
          idx_gen: first_out_gen,
        };
        Some((plan, first_out_gen, fences, meta))
      } else {
        None
      }
    };
    drop(guard);

    let Some((plan, first_out_gen, fences, meta)) = planned else {
      return Ok(false);
    };

    // Phase 2 (unlocked): chunked yielding multi-way merge to unique staged temp files.
    let mut staged_guard = TempFilesGuard::new();
    let mut pending_first = Some(first_out_gen);
    let staged_outputs = compact_segments_chunked(
      ChunkedCompactJob {
        catalog_dir: &catalog_dir,
        inputs: plan.inputs,
        target_level: plan.target_level,
        target_bytes: plan.target_bytes,
        drop_tombstones: plan.drop_tombstones,
        fences: &fences,
        meta,
        sync_policy: self.cfg.sync_policy,
        abort_flag,
      },
      &mut staged_guard,
      || {
        if let Some(first) = pending_first.take() {
          return first;
        }
        let seg_gen = self
          .bg_compact
          .reserve_seg_gen(&mut self.catalog.borrow_mut().lsm);
        pinned_list.borrow_mut().push(seg_gen);
        seg_gen
      },
    )
    .await?;

    if abort_flag.is_some_and(Cell::get) {
      staged_guard.cleanup_async().await;
      return Ok(false);
    }

    // Phase 3 (locked): verify generation, publish staged files, switch manifest, release pins, unlink old.
    let guard = self.acquire_catalog_lock().await?;
    let disk_gen = CatalogLsm::peek_gen(&catalog_dir).await?;
    let (synced_gen, cur_lsm) = {
      let state = self.catalog.borrow();
      (state.synced_gen, state.lsm.clone())
    };
    let conflict = disk_gen != synced_gen
      || !plan
        .input_gens
        .iter()
        .all(|seg_gen| cur_lsm.contains_seg_gen(*seg_gen))
      || staged_outputs
        .iter()
        .any(|seg| cur_lsm.contains_seg_gen(seg.seg_gen));
    if conflict {
      drop(guard);
      staged_guard.cleanup_async().await;
      return Ok(false);
    }

    let driver = crate::current_driver_obj()?;
    let mut published_guard = TempFilesGuard::new();
    let committed = published_guard.committed_flag();
    let mut outputs = Vec::with_capacity(staged_outputs.len());
    let mut renamed_any = false;
    for staged in staged_outputs {
      if let Err(err) = rename(&*driver, &staged.staged_path, &staged.final_path).await {
        published_guard.cleanup_async().await;
        drop(guard);
        staged_guard.cleanup_async().await;
        return Err(map_compact_io(err));
      }
      renamed_any = true;
      staged_guard.remove(&staged.staged_path);
      published_guard.push(staged.final_path.clone());
      let idx = match CatalogIndex::open(staged.final_path).await {
        Ok(idx) => idx,
        Err(err) => {
          published_guard.cleanup_async().await;
          drop(guard);
          staged_guard.cleanup_async().await;
          return Err(err);
        }
      };
      outputs.push(LsmSegment {
        level: staged.level,
        seg_gen: staged.seg_gen,
        min_key: staged.min_key,
        max_key: staged.max_key,
        tombstone_cnt: staged.tombstone_cnt,
        idx: Rc::new(idx),
      });
    }
    if self.cfg.sync_policy != SyncPolicy::Buffered
      && renamed_any
      && let Err(err) = sync_dir(&*driver, &catalog_dir).await
    {
      published_guard.cleanup_async().await;
      drop(guard);
      return Err(map_compact_io(err));
    }

    let manifest_finished = Cell::new(false);
    let manifest_guard = ManifestCommitGuard {
      manifest_stale: &self.manifest_stale,
      committed: &committed,
      finished: &manifest_finished,
    };
    let applied = match cur_lsm
      .apply_compaction_result(ApplyCompactionReq {
        catalog_dir: &catalog_dir,
        input_gens: &plan.input_gens,
        outputs,
        next_seg_gen: self.bg_compact.next_seg_gen(),
        sync_policy: self.cfg.sync_policy,
        committed: &committed,
      })
      .await
    {
      Ok(res) => res,
      Err(err) => {
        published_guard.cleanup_async().await;
        drop(manifest_guard);
        drop(guard);
        return Err(err);
      }
    };
    let Some((new_lsm, obsolete)) = applied else {
      published_guard.cleanup_async().await;
      drop(manifest_guard);
      drop(guard);
      return Ok(false);
    };
    published_guard.disarm();

    {
      let mut state = self.catalog.borrow_mut();
      state.synced_gen = new_lsm.manifest_gen();
      state.lsm = new_lsm;
    }
    manifest_finished.set(true);
    drop(manifest_guard);
    self.bump_reclaim_epoch();
    pin_guard.release_all();
    self
      .bg_compact
      .runs
      .set(self.bg_compact.runs.get().saturating_add(1));

    // Manifest is already switched and committed; obsolete segment cleanup and dir sync are best-effort.
    let mut unlinked = false;
    for (seg_gen, old_path) in obsolete {
      if self.bg_compact.is_pinned(seg_gen) {
        continue;
      }
      match remove_file(&*driver, &old_path).await {
        Ok(()) => unlinked = true,
        Err(err) if StdIoError::from(err).kind() == ErrorKind::NotFound => {}
        Err(_) => {}
      }
    }
    if self.cfg.sync_policy != SyncPolicy::Buffered && unlinked {
      let _ = sync_dir(&*driver, &catalog_dir).await;
    }
    drop(guard);
    Ok(true)
  }
}
