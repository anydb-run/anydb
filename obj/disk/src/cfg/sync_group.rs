//! Sync-group leader coalescing, cancellation handoff, and staged WAL commit.

use core::{
  cell::Cell,
  future::poll_fn,
  iter::once,
  task::{Poll, Waker},
};
use std::{cell::RefCell, mem::take, rc::Rc};

use anydb_spi_obj::{Checksum, DeleteCond, ObjErr, ObjKey, ObjMeta, ObjResult, PutCond, VolStore};
use anydb_spi_type::Epoch;
use hio_exec::{try_now_ns, yield_now};

use super::{
  SyncPolicy,
  staged::{StagedBatch, decode_staged_put},
};
use crate::{
  catalog::{CommitOp, CommitRecord, DeltaOp, encode_wal_frame},
  catalog_sync::{WalAppendGuard, apply_wal_record_with_prev},
  store::{AUTO_CHECKPOINT_OVERLAY_ENTRIES, AUTO_CHECKPOINT_WAL_BYTES, DiskObjStore},
};

enum BatchReqKind {
  Put {
    key: ObjKey,
    data: Vec<u8>,
    cond: PutCond,
    checksum: Checksum,
  },
  Delete {
    key: ObjKey,
    cond: DeleteCond,
  },
  Fence {
    scope: String,
    epoch: Epoch,
  },
}

impl BatchReqKind {
  const fn tag(&self) -> u8 {
    match self {
      Self::Put { .. } => 0,
      Self::Delete { .. } => 1,
      Self::Fence { .. } => 2,
    }
  }
}

pub(crate) enum BatchOutcome {
  Put(ObjResult<ObjMeta>),
  Delete(ObjResult<bool>),
  Fence(ObjResult<Epoch>),
}

struct BatchReq {
  tag: u8,
  kind: RefCell<Option<BatchReqKind>>,
  done: RefCell<Option<BatchOutcome>>,
  waker: RefCell<Option<Waker>>,
  /// Set when the subscribing caller future is dropped while the request is still pending.
  cancelled: Cell<bool>,
  /// Set once a mid-batch commit durably applied this request's staged work.
  committed: Cell<bool>,
}

impl BatchReq {
  fn finish(&self, outcome: BatchOutcome) {
    *self.done.borrow_mut() = Some(outcome);
    if let Some(waker) = self.waker.borrow_mut().take() {
      waker.wake();
    }
  }
}

/// Leader-follower coalescing state for concurrent durable WAL mutations.
#[derive(Default)]
pub(crate) struct SyncGroup {
  queue: RefCell<Vec<Rc<BatchReq>>>,
  leader: Cell<bool>,
  pub(crate) defer_wal_sync: Cell<bool>,
  pub(crate) need_checkpoint: Cell<bool>,
  pub(crate) staged: RefCell<StagedBatch>,
  pub(crate) wal_tail_dirty: Cell<bool>,
  /// Incremented after every successful staged commit so batches can detect mid-batch commits.
  pub(crate) commit_gen: Cell<u64>,
  /// True while a staged commit is inside the durable WAL write window.
  pub(crate) wal_commit_inflight: Cell<bool>,
  /// Preserves in-flight cancellation status for `BatchGuard::drop` after `WalAppendGuard` clears `wal_commit_inflight`.
  pub(crate) wal_commit_aborted: Cell<bool>,
  /// Set when a witness reconcile or WAL rollback fails; blocks every further write.
  pub(crate) handle_invalid: Cell<bool>,
  batch_err: RefCell<Option<String>>,
}

impl SyncGroup {
  pub(crate) fn batch_err_set(&self, msg: String) {
    *self.batch_err.borrow_mut() = Some(msg);
  }

  fn clear_batch_flags(&self) {
    self.defer_wal_sync.set(false);
    self.need_checkpoint.set(false);
  }
}

struct LeaderGuard<'a>(&'a SyncGroup);

impl Drop for LeaderGuard<'_> {
  fn drop(&mut self) {
    self.0.leader.set(false);
    // Hand leadership to the waiting followers instead of failing their requests.
    wake_queued(&self.0.queue);
  }
}

/// Wakes every queued follower so one of them can take over as leader.
fn wake_queued(queue: &RefCell<Vec<Rc<BatchReq>>>) {
  let wakers: Vec<Waker> = queue
    .borrow()
    .iter()
    .filter_map(|req| req.waker.borrow_mut().take())
    .collect();
  for waker in wakers {
    waker.wake();
  }
}

/// Marks the caller as cancelled and removes a still-queued request to avoid dangling entries.
struct FollowerGuard<'a> {
  group: &'a SyncGroup,
  req: Rc<BatchReq>,
  active: Cell<bool>,
}

impl FollowerGuard<'_> {
  fn disarm(&self) {
    self.active.set(false);
  }
}

impl Drop for FollowerGuard<'_> {
  fn drop(&mut self) {
    if !self.active.get() {
      return;
    }
    self.req.cancelled.set(true);
    let removed = {
      let mut queue = self.group.queue.borrow_mut();
      let pos = queue.iter().position(|req| Rc::ptr_eq(req, &self.req));
      pos.map(|pos| queue.remove(pos))
    };
    let _ = self.req.kind.borrow_mut().take();
    if removed.is_some() {
      wake_queued(&self.group.queue);
    }
  }
}

/// Keeps the request payload alive while a batch step is in flight and returns it on cancellation.
struct KindLease {
  req: Rc<BatchReq>,
  kind: Option<BatchReqKind>,
}

impl KindLease {
  fn take(req: &Rc<BatchReq>) -> Option<Self> {
    let kind = req.kind.borrow_mut().take()?;
    Some(Self {
      req: Rc::clone(req),
      kind: Some(kind),
    })
  }

  fn kind(&self) -> Option<&BatchReqKind> {
    self.kind.as_ref()
  }
}

impl Drop for KindLease {
  fn drop(&mut self) {
    let Some(kind) = self.kind.take() else {
      return;
    };
    if self.req.done.borrow().is_none() && !self.req.cancelled.get() {
      *self.req.kind.borrow_mut() = Some(kind);
    }
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BatchPhase {
  /// The batch has not started its commit stage yet.
  PreCommit,
  /// The commit stage entered the WAL write window; results are undetermined.
  Committing,
  /// The commit stage finished; request outcomes are final.
  Committed,
}

struct BatchGuard<'a, V: VolStore> {
  store: &'a DiskObjStore<V>,
  in_flight: RefCell<Vec<Rc<BatchReq>>>,
  processed: RefCell<Vec<(Rc<BatchReq>, BatchOutcome, u64)>>,
  phase: Cell<BatchPhase>,
  active: Cell<bool>,
}

/// Records an aborted commit for an enclosing `BatchGuard` after `WalAppendGuard` clears
/// `wal_commit_inflight` during future cancellation.
struct CommitAbortNote<'a> {
  flag: &'a Cell<bool>,
  armed: Cell<bool>,
}

impl<'a> CommitAbortNote<'a> {
  fn arm(flag: &'a Cell<bool>) -> Self {
    Self {
      flag,
      armed: Cell::new(true),
    }
  }

  fn disarm(&self) {
    self.armed.set(false);
  }
}

impl Drop for CommitAbortNote<'_> {
  fn drop(&mut self) {
    if self.armed.get() {
      self.flag.set(true);
    }
  }
}

impl<'a, V: VolStore> BatchGuard<'a, V> {
  fn new(store: &'a DiskObjStore<V>, batch: &[Rc<BatchReq>]) -> Self {
    store.sync_group.wal_commit_aborted.set(false);
    Self {
      store,
      in_flight: RefCell::new(batch.to_vec()),
      processed: RefCell::new(Vec::with_capacity(batch.len())),
      phase: Cell::new(BatchPhase::PreCommit),
      active: Cell::new(true),
    }
  }

  fn push_processed(&self, req: Rc<BatchReq>, outcome: BatchOutcome, stage_gen: u64) {
    self.processed.borrow_mut().push((req, outcome, stage_gen));
  }

  fn set_phase(&self, phase: BatchPhase) {
    self.phase.set(phase);
  }

  fn disarm(&self) {
    self.active.set(false);
  }

  fn finish(&self, group_err: Option<&str>) {
    self.active.set(false);
    self.in_flight.borrow_mut().clear();
    let processed: Vec<_> = take(&mut *self.processed.borrow_mut())
      .into_iter()
      .map(|(req, outcome, _)| (req, outcome))
      .collect();
    finish_processed(processed, group_err);
  }

  fn mark_committed(&self) {
    for (req, ..) in self.processed.borrow().iter() {
      req.committed.set(true);
    }
  }

  fn cleanup_aborted(&self, mark_tail_dirty: bool) {
    let group = &self.store.sync_group;
    group.clear_batch_flags();
    group.batch_err.borrow_mut().take();
    group.wal_commit_inflight.set(false);
    group.wal_commit_aborted.set(false);
    if mark_tail_dirty || group.handle_invalid.get() {
      group.wal_tail_dirty.set(true);
    }
    self.store.reset_staged_locked();
    if let Some(tp) = self.store.tail_page.borrow_mut().as_mut() {
      tp.invalidate();
    }
    if let Ok(mut writer) = self.store.wal_writer.try_lock() {
      writer.reset();
    }
  }
}

impl<V: VolStore> Drop for BatchGuard<'_, V> {
  fn drop(&mut self) {
    if !self.active.get() {
      return;
    }
    let phase = self.phase.get();
    let in_flight = take(&mut *self.in_flight.borrow_mut());
    let processed = take(&mut *self.processed.borrow_mut());
    let committing = self.store.sync_group.wal_commit_inflight.get()
      || self.store.sync_group.wal_commit_aborted.get();
    self.cleanup_aborted(phase != BatchPhase::Committed);
    match phase {
      BatchPhase::PreCommit => {
        let cur_gen = self.store.sync_group.commit_gen.get();
        let mut done = Vec::new();
        let mut undetermined = Vec::new();
        for (req, outcome, stage_gen) in processed {
          if req.done.borrow().is_some() {
            continue;
          }
          if req.committed.get() || stage_gen < cur_gen {
            done.push((req, outcome));
          } else if committing && stage_gen == cur_gen {
            undetermined.push(req);
          }
        }
        finish_processed(done, None);
        fail_pending_reqs(undetermined.into_iter(), "", true);
        requeue_aborted(&self.store.sync_group, in_flight);
      }
      BatchPhase::Committing => {
        let cur_gen = self.store.sync_group.commit_gen.get();
        let done: Vec<_> = processed
          .into_iter()
          .filter(|(req, _, stage_gen)| req.committed.get() || *stage_gen < cur_gen)
          .map(|(req, outcome, _)| (req, outcome))
          .collect();
        finish_processed(done, None);
        fail_pending_reqs(in_flight.into_iter(), "", true);
      }
      BatchPhase::Committed => {
        let done: Vec<_> = processed
          .into_iter()
          .map(|(req, outcome, _)| (req, outcome))
          .collect();
        finish_processed(done, None);
      }
    }
  }
}

/// Returns unfinished requests whose staged work was rolled back to the queue.
fn requeue_aborted(group: &SyncGroup, reqs: Vec<Rc<BatchReq>>) {
  let requeued: Vec<Rc<BatchReq>> = reqs
    .into_iter()
    .filter(|req| {
      req.done.borrow().is_none() && !req.cancelled.get() && req.kind.borrow().is_some()
    })
    .collect();
  if requeued.is_empty() {
    return;
  }
  group.queue.borrow_mut().splice(0..0, requeued);
}

fn finish_processed(processed: Vec<(Rc<BatchReq>, BatchOutcome)>, group_err: Option<&str>) {
  for (req, outcome) in processed {
    if req.done.borrow().is_some() {
      continue;
    }
    let _ = req.kind.borrow_mut().take();
    let err = if req.committed.get() { None } else { group_err };
    req.finish(match err {
      Some(msg) => outcome_into_error(outcome, msg),
      None => outcome,
    });
  }
}

fn error_outcome_for_tag(tag: u8, err: ObjErr) -> BatchOutcome {
  match tag {
    0 => BatchOutcome::Put(Err(err)),
    1 => BatchOutcome::Delete(Err(err)),
    _ => BatchOutcome::Fence(Err(err)),
  }
}

fn outcome_into_error(outcome: BatchOutcome, msg: &str) -> BatchOutcome {
  let err = || ObjErr::Backend(msg.to_owned().into());
  match outcome {
    BatchOutcome::Put(_) => BatchOutcome::Put(Err(err())),
    BatchOutcome::Delete(_) => BatchOutcome::Delete(Err(err())),
    BatchOutcome::Fence(_) => BatchOutcome::Fence(Err(err())),
  }
}

fn fail_pending_reqs(reqs: impl Iterator<Item = Rc<BatchReq>>, msg: &str, cancelled: bool) {
  for req in reqs {
    if req.done.borrow().is_none() {
      let _ = req.kind.borrow_mut().take();
      let err = if cancelled {
        ObjErr::Cancelled
      } else {
        ObjErr::Backend(msg.to_owned().into())
      };
      req.finish(error_outcome_for_tag(req.tag, err));
    }
  }
}

impl<V: VolStore> DiskObjStore<V> {
  pub(crate) async fn put_sync_group(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    checksum: Checksum,
  ) -> ObjResult<ObjMeta> {
    let kind = BatchReqKind::Put {
      key: key.clone(),
      data: data.to_vec(),
      cond,
      checksum,
    };
    let BatchOutcome::Put(res) = self.submit_sync_group(kind).await else {
      return Err(ObjErr::Backend("unexpected sync group outcome".into()));
    };
    res
  }

  pub(crate) async fn delete_sync_group(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let kind = BatchReqKind::Delete {
      key: key.clone(),
      cond,
    };
    let BatchOutcome::Delete(res) = self.submit_sync_group(kind).await else {
      return Err(ObjErr::Backend("unexpected sync group outcome".into()));
    };
    res
  }

  pub(crate) async fn fence_sync_group(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let kind = BatchReqKind::Fence {
      scope: scope.to_owned(),
      epoch,
    };
    let BatchOutcome::Fence(res) = self.submit_sync_group(kind).await else {
      return Err(ObjErr::Backend("unexpected sync group outcome".into()));
    };
    res
  }

  async fn submit_sync_group(&self, kind: BatchReqKind) -> BatchOutcome {
    yield_now().await;
    let tag = kind.tag();
    let req = Rc::new(BatchReq {
      tag,
      kind: RefCell::new(Some(kind)),
      done: RefCell::new(None),
      waker: RefCell::new(None),
      cancelled: Cell::new(false),
      committed: Cell::new(false),
    });
    self.sync_group.queue.borrow_mut().push(Rc::clone(&req));
    let follower = FollowerGuard {
      group: &self.sync_group,
      req: Rc::clone(&req),
      active: Cell::new(true),
    };
    loop {
      if let Some(out) = req.done.borrow_mut().take() {
        follower.disarm();
        return out;
      }
      if self.sync_group.leader.get() {
        if let Some(out) = poll_fn(|cx| {
          if let Some(out) = req.done.borrow_mut().take() {
            Poll::Ready(Some(out))
          } else if !self.sync_group.leader.get() {
            Poll::Ready(None)
          } else {
            *req.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
          }
        })
        .await
        {
          follower.disarm();
          return out;
        }
        continue;
      }
      self.sync_group.leader.set(true);
      let guard = LeaderGuard(&self.sync_group);
      yield_now().await;
      loop {
        let batch: Vec<Rc<BatchReq>> = take(&mut *self.sync_group.queue.borrow_mut());
        if batch.is_empty() {
          break;
        }
        self.process_sync_batch(batch).await;
      }
      drop(guard);
    }
  }

  pub(crate) fn stage_record_locked(&self, rec: CommitRecord, update_fence: bool) -> ObjResult<()> {
    let frame = encode_wal_frame(&rec)?;
    let mut staged = self.sync_group.staged.borrow_mut();
    staged.next_lsn = staged.next_lsn.max(rec.lsn);
    if let Some((scope, epoch)) = &rec.fence {
      let cache = self.fence_cache.borrow();
      staged.stage_fence_epoch(&cache, scope, *epoch);
    }
    match &rec.op {
      CommitOp::Publish { .. } | CommitOp::SegRelocated { .. } => {
        if let Some((key, entry)) = decode_staged_put(rec.lsn, &rec.op)? {
          staged.stage_put(key, entry);
        }
      }
      CommitOp::Tombstone { key, epoch } => {
        staged.active_seg_entries.insert(key.clone(), None);
        staged.overlay.insert(
          key.clone(),
          DeltaOp::Tombstone {
            lsn: rec.lsn,
            epoch: Epoch(*epoch),
          },
        );
      }
      CommitOp::EpochFence { scope, epoch } => {
        let cache = self.fence_cache.borrow();
        staged.stage_fence_epoch(&cache, scope, *epoch);
      }
      CommitOp::SuperblockSync { .. }
      | CommitOp::SegOpened { .. }
      | CommitOp::SegSealed { .. }
      | CommitOp::SegReclaimed { .. } => {}
    }
    staged.wal_buf.extend_from_slice(&frame);
    staged.wal_len = staged.wal_len.saturating_add(frame.len() as u64);
    staged.records.push((rec, update_fence));
    Ok(())
  }

  pub(crate) async fn commit_staged_locked(&self) -> ObjResult<()> {
    self.ensure_writable()?;
    if !self.sync_group.staged.borrow().active {
      return Ok(());
    }
    if self.sync_group.staged.borrow().records.is_empty() {
      self.reset_staged_locked();
      return Ok(());
    }
    let (has_vol_writes, base_wal_len, wal_buf, wal_len, commit_lsn, active_seg_off) = {
      let mut staged = self.sync_group.staged.borrow_mut();
      (
        staged.has_vol_writes,
        staged.base_wal_len,
        take(&mut staged.wal_buf),
        staged.wal_len,
        staged.next_lsn,
        staged.active_seg_off,
      )
    };
    let prev_lsm_map = {
      let key_li: Vec<String> = {
        let staged = self.sync_group.staged.borrow();
        staged
          .records
          .iter()
          .filter_map(|(rec, _)| match &rec.op {
            CommitOp::Publish { key, .. } | CommitOp::Tombstone { key, .. } => Some(key.clone()),
            _ => None,
          })
          .collect()
      };
      self
        .prefetch_prev_lsm_entries(key_li.iter().map(String::as_str))
        .await?
    };
    let policy = self.cfg.sync_policy;
    let start_ns = try_now_ns().ok();
    let abort_note = CommitAbortNote::arm(&self.sync_group.wal_commit_aborted);
    let commit_guard = WalAppendGuard::arm(
      &self.sync_group.wal_tail_dirty,
      &self.sync_group.wal_commit_inflight,
    );
    let commit_res: ObjResult<()> = async {
      if has_vol_writes {
        self
          .vol
          .flush()
          .await
          .map_err(|err| self.handle_vol_flush_err(err))?;
      }
      if policy == SyncPolicy::Buffered {
        self
          .wal_writer
          .lock()
          .await
          .append_bytes_and_sync(base_wal_len, wal_buf, policy)
          .await?;
      } else {
        let mut writer = self.wal_writer.lock().await;
        let witness_meta = {
          let s = self.catalog.borrow();
          [
            s.witness_seq.saturating_add(1),
            commit_lsn,
            s.lsm.checkpoint_lsn(),
            s.lsm.manifest_gen(),
            s.wal_gen,
            wal_len,
          ]
        };
        writer
          .append_and_publish_witness(base_wal_len, wal_buf, witness_meta, policy)
          .await?;
        drop(writer);
        self.record_witness_publish(witness_meta[0], witness_meta[4], start_ns);
      }
      Ok(())
    }
    .await;
    if let Err(err) = commit_res {
      self.sync_group.wal_commit_inflight.set(false);
      self.reset_staged_locked();
      if let Some(tp) = self.tail_page.borrow_mut().as_mut() {
        tp.invalidate();
      }
      // A rollback failure is reported with the commit error; handle_invalid is set only on fatal flush EIO or rollback failure.
      let out = Err(self.rollback_or_err(base_wal_len, err).await);
      abort_note.disarm();
      return out;
    }
    commit_guard.disarm();
    abort_note.disarm();
    let records = {
      let mut staged = self.sync_group.staged.borrow_mut();
      take(&mut staged.records)
    };
    let mut apply_res: ObjResult<()> = Ok(());
    let mut applied_any = false;
    let mut need_cp = false;
    {
      let mut state = self.catalog.borrow_mut();
      for (rec, update_fence) in records {
        let mut cache = update_fence.then(|| self.fence_cache.borrow_mut());
        let prev_entry = match &rec.op {
          CommitOp::Publish { key, .. } | CommitOp::Tombstone { key, .. } => {
            prev_lsm_map.get(key).copied().flatten()
          }
          _ => None,
        };
        match apply_wal_record_with_prev(&mut state, rec, cache.as_deref_mut(), prev_entry) {
          Ok(()) => applied_any = true,
          Err(err) => {
            apply_res = Err(err);
            break;
          }
        }
      }
      if apply_res.is_ok() {
        state.synced_wal_len = wal_len;
        need_cp = state.overlay.len() >= AUTO_CHECKPOINT_OVERLAY_ENTRIES
          || state.synced_wal_len >= AUTO_CHECKPOINT_WAL_BYTES;
      }
    }
    self.vol_meta.borrow_mut().active_seg_off = active_seg_off;
    self.reset_staged_locked();
    if applied_any {
      self.invalidate_catalog_page_cache();
    }
    if apply_res.is_ok() {
      self
        .sync_group
        .commit_gen
        .set(self.sync_group.commit_gen.get().saturating_add(1));
    }
    if need_cp {
      self.sync_group.need_checkpoint.set(true);
    }
    apply_res
  }

  async fn process_sync_batch(&self, batch: Vec<Rc<BatchReq>>) {
    let guard = BatchGuard::new(self, &batch);
    let prep = match self.acquire_write_lock_and_refresh().await {
      Ok(g) => self.repair_wal_tail_locked().await.map(|()| g),
      Err(err) => Err(err),
    };
    let _guard = match prep {
      Ok(g) => g,
      Err(err) => {
        let msg = err.to_string();
        guard.disarm();
        fail_pending_reqs(batch.into_iter(), &msg, false);
        return;
      }
    };
    self.sync_group.defer_wal_sync.set(true);
    self.sync_group.need_checkpoint.set(false);
    self.sync_group.batch_err.borrow_mut().take();
    self.seed_staged_locked();
    let mut group_err: Option<String> = None;
    let mut committed_gen = self.sync_group.commit_gen.get();
    let mut iter = batch.into_iter();
    while let Some(req) = iter.next() {
      if let Some(msg) = self.sync_group.batch_err.borrow_mut().take() {
        fail_pending_reqs(once(req).chain(iter), &msg, false);
        group_err = Some(msg);
        break;
      }
      let Some(lease) = KindLease::take(&req) else {
        fail_pending_reqs(once(req), "", true);
        continue;
      };
      let Some(kind) = lease.kind() else {
        fail_pending_reqs(once(req), "", true);
        continue;
      };
      let outcome = match kind {
        BatchReqKind::Put {
          key,
          data,
          cond,
          checksum,
        } => {
          let res = match self.check_put_cond_locked(key, cond).await {
            Ok(cur_fence) => {
              self
                .put_inner_locked(key, data, cond, *checksum, cur_fence)
                .await
            }
            Err(err) => Err(err),
          };
          BatchOutcome::Put(res)
        }
        BatchReqKind::Delete { key, cond } => {
          BatchOutcome::Delete(self.delete_locked(key, cond).await)
        }
        BatchReqKind::Fence { scope, epoch } => {
          BatchOutcome::Fence(self.fence_epoch_locked(scope, *epoch).await)
        }
      };
      drop(lease);
      let cur_gen = self.sync_group.commit_gen.get();
      if cur_gen != committed_gen {
        committed_gen = cur_gen;
        guard.mark_committed();
      }
      guard.push_processed(req, outcome, cur_gen);
      if let Some(msg) = self.sync_group.batch_err.borrow_mut().take() {
        fail_pending_reqs(iter, &msg, false);
        group_err = Some(msg);
        break;
      }
    }
    if group_err.is_none() {
      guard.set_phase(BatchPhase::Committing);
      if let Err(err) = self.commit_staged_locked().await {
        group_err = Some(err.to_string());
      }
      guard.set_phase(BatchPhase::Committed);
    }
    if group_err.is_none()
      && self.sync_group.need_checkpoint.get()
      && let Err(err) = self.checkpoint_catalog_locked().await
    {
      group_err = Some(err.to_string());
    }
    self.sync_group.clear_batch_flags();
    self.sync_group.batch_err.borrow_mut().take();
    guard.finish(group_err.as_deref());
  }
}
