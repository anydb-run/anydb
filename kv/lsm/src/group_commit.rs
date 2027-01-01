//! Shared LSM engine state, I/O guards, wait helpers, and background WAL flusher.

use core::{
  cell::{Cell, RefCell},
  mem,
  pin::pin,
};
use std::{
  collections::{BTreeMap, VecDeque},
  rc::Rc,
};

use anydb_kv_format::{EntryKind, SstMeta, WAL_OP_DELETE, WalOp, WalRecord};
use anydb_spi_obj::{ObjKey, ObjStore};
use hio_exec::{JoinHandle, try_spawn_local, yield_now};
use hio_sync::{Mutex, Notify};
use ihash::HashSet;

pub use crate::group::CommitTsGuard;
pub(crate) use crate::group_leader::{run_group_commit_leader, submit_sync_write};
use crate::{
  config::{LsmCfg, TierStatSnapshot},
  error::LsmResult,
  group::{CommitTsMap, SyncWaiter, validate_wal_frame_cap},
  level_view::{LevelView, ManifestHead},
  persist::{
    WalSegLimits, build_wal_segments_with_frozen, record_wal_span, trim_pending_up_to,
    upload_wal_segments,
  },
  replay::{MemTable, apply_wal_to_mem, new_memtable},
  sst_stream::{new_l0_sst_builder, validate_entry_sst_budget},
  wal_read::SharedWalSegCache,
};

pub(crate) type BgWalSpawnFn<O, C> = fn(&Rc<Inner<O, C>>);

pub(crate) struct ImmLayer {
  pub(crate) max_seq: u64,
  pub(crate) table: Rc<MemTable>,
}

#[derive(Clone)]
pub(crate) struct InFlightFlush {
  pub(crate) gen_ids: Vec<u64>,
  pub(crate) layer_cnt: usize,
  pub(crate) flushed_seq: u64,
  pub(crate) sst_metas: Vec<SstMeta>,
}

pub(crate) struct LsmState {
  pub(crate) active: MemTable,
  pub(crate) active_byte: usize,
  pub(crate) active_max_seq: u64,
  pub(crate) imm_li: Vec<ImmLayer>,
  pub(crate) pending_wal: VecDeque<(WalRecord, usize)>,
  pub(crate) pending_wal_bytes: usize,
  pub(crate) frozen_wal_segs: VecDeque<(u64, u64)>,
  pub(crate) pending_flush_seq: Option<u64>,
  pub(crate) sync_queue: VecDeque<SyncWaiter>,
  pub(crate) queued_sync_bytes: usize,
  pub(crate) next_waiter_id: u64,
  pub(crate) in_flight_wal_bytes: usize,
  pub(crate) wal_io_busy: bool,
  pub(crate) sync_wal_io_busy: bool,
  pub(crate) flush_busy: bool,
  pub(crate) leader_active: bool,
  pub(crate) bg_wal_active: bool,
  pub(crate) force_flush_now: bool,
  pub(crate) closed: bool,
  pub(crate) next_seq: u64,
  pub(crate) durable_wal_seq: u64,
  pub(crate) manifest_head: ManifestHead,
  pub(crate) level_view: Rc<LevelView>,
  pub(crate) live_sst_ids: HashSet<u64>,
  pub(crate) manifest_ckpt_ver: Option<u64>,
  pub(crate) manifest_edits_since_ckpt: u64,
  pub(crate) manifest_pub_ver: Option<u64>,
  pub(crate) in_flight_flush: Option<InFlightFlush>,
  pub(crate) bg_wal_handle: Option<JoinHandle<()>>,
  pub(crate) wal_seg_cache: SharedWalSegCache,
  pub(crate) wal_write_gen: u64,
  pub(crate) sealed_wal_index: BTreeMap<u64, ObjKey>,
  pub(crate) sealed_wal_snapshot: Option<Rc<[(u64, ObjKey)]>>,
  pub(crate) sealed_wal_seeded: bool,
  pub(crate) wal_spans: BTreeMap<u64, u64>,
}

pub(crate) struct Inner<O, C> {
  pub(crate) cfg: LsmCfg,
  pub(crate) wal_obj_max_bytes: usize,
  pub(crate) obj: O,
  pub(crate) cache: C,
  pub(crate) wal_gate: Mutex<()>,
  pub(crate) flush_gate: Mutex<()>,
  pub(crate) in_flight_commits: Rc<RefCell<CommitTsMap>>,
  pub(crate) tier_stats: RefCell<TierStatSnapshot>,
  pub(crate) wal_io_notify: Notify,
  pub(crate) bp_notify: Rc<Notify>,
  pub(crate) leader_notify: Notify,
  pub(crate) bg_wal_spawn: Cell<Option<BgWalSpawnFn<O, C>>>,
  pub(crate) state: RefCell<LsmState>,
}

impl<O, C> Inner<O, C> {
  /// Effective per-segment WAL byte threshold bounded by group config, `MAX_SMALL_OBJ_BYTE`,
  /// and backend `max_stream_obj_bytes`.
  #[inline]
  pub(crate) fn effective_wal_group_bytes(&self) -> usize {
    self.cfg.wal_group_max_bytes.min(self.wal_obj_max_bytes)
  }

  /// Both threshold and explicit flushes must retain the shard's key order on rotation.
  pub(crate) fn freeze_active(&self, st: &mut LsmState) {
    let active = mem::replace(&mut st.active, new_memtable(self.cfg.filter_key_domain));
    st.active_byte = 0;
    st.imm_li.push(ImmLayer {
      max_seq: mem::take(&mut st.active_max_seq),
      table: Rc::new(active),
    });
  }

  pub(crate) fn apply_visible(
    &self,
    st: &mut LsmState,
    op_li: &[WalOp],
    seq: u64,
  ) -> LsmResult<()> {
    let mut active_byte = st.active_byte;
    apply_wal_to_mem(&mut st.active, &mut active_byte, op_li)?;
    st.active_byte = active_byte;
    st.active_max_seq = seq;
    if st.active_byte >= self.cfg.memtable_max_byte {
      self.freeze_active(st);
    }
    Ok(())
  }

  pub(crate) fn trim_pending(&self, st: &mut LsmState, up_to_seq: u64) {
    let removed = trim_pending_up_to(&mut st.pending_wal, up_to_seq);
    st.pending_wal_bytes = st.pending_wal_bytes.saturating_sub(removed);
    while st
      .frozen_wal_segs
      .front()
      .is_some_and(|&(_, last_seq)| last_seq <= up_to_seq)
    {
      st.frozen_wal_segs.pop_front();
    }
  }
}

pub(crate) struct WalIoGuard<O, C> {
  inner: Rc<Inner<O, C>>,
  active: bool,
}

impl<O, C> WalIoGuard<O, C> {
  pub(crate) fn enter(inner: &Rc<Inner<O, C>>, in_flight_bytes: usize) -> Self {
    let mut st = inner.state.borrow_mut();
    st.wal_io_busy = true;
    st.in_flight_wal_bytes = in_flight_bytes;
    Self {
      inner: Rc::clone(inner),
      active: true,
    }
  }

  pub(crate) fn finish(mut self) {
    self.release();
  }

  fn release(&mut self) {
    if !self.active {
      return;
    }
    self.active = false;
    {
      let mut st = self.inner.state.borrow_mut();
      st.wal_io_busy = false;
      st.in_flight_wal_bytes = 0;
    }
    self.inner.wal_io_notify.notify_waiter_li();
    self.inner.bp_notify.notify_waiter_li();
  }
}

impl<O, C> Drop for WalIoGuard<O, C> {
  fn drop(&mut self) {
    self.release();
  }
}

pub(crate) struct FlushBusyGuard<O, C> {
  inner: Rc<Inner<O, C>>,
}

impl<O, C> FlushBusyGuard<O, C> {
  pub(crate) fn enter(inner: &Rc<Inner<O, C>>) -> Self {
    inner.state.borrow_mut().flush_busy = true;
    Self {
      inner: Rc::clone(inner),
    }
  }
}

impl<O, C> Drop for FlushBusyGuard<O, C> {
  fn drop(&mut self) {
    self.inner.state.borrow_mut().flush_busy = false;
    self.inner.bp_notify.notify_waiter_li();
  }
}

pub(crate) async fn wait_wal_io_idle<O, C>(inner: &Rc<Inner<O, C>>) {
  loop {
    let mut notified = pin!(inner.wal_io_notify.notified());
    notified.as_mut().enable();
    {
      // The leader can yield to coalesce writes before any WAL I/O starts.
      let st = inner.state.borrow();
      if !st.leader_active && !st.wal_io_busy {
        return;
      }
    }
    notified.await;
  }
}

pub(crate) async fn wait_sync_wal_io_idle<O, C>(inner: &Rc<Inner<O, C>>) {
  loop {
    let mut notified = pin!(inner.wal_io_notify.notified());
    notified.as_mut().enable();
    if !inner.state.borrow().sync_wal_io_busy {
      return;
    }
    notified.await;
  }
}

pub(crate) async fn wait_bp_signal<O, C>(inner: &Rc<Inner<O, C>>) {
  inner.bp_notify.notified().await;
}

pub(crate) async fn flush_wal_inner<O: ObjStore, C>(
  inner: &Rc<Inner<O, C>>,
) -> LsmResult<Option<u64>> {
  inner.state.borrow_mut().force_flush_now = true;
  inner.leader_notify.notify_waiter_li();
  let _wal_guard = inner.wal_gate.lock().await;
  let (segments, pending_bytes) = {
    let mut st = inner.state.borrow_mut();
    st.force_flush_now = false;
    if st.pending_wal.is_empty() {
      return Ok(None);
    }
    let split_at = st
      .in_flight_flush
      .as_ref()
      .map(|f| f.flushed_seq)
      .or(st.pending_flush_seq);
    let (segments, new_frozen) = build_wal_segments_with_frozen(
      &st.pending_wal,
      &st.frozen_wal_segs,
      0,
      &[],
      WalSegLimits {
        group_max_bytes: inner.effective_wal_group_bytes(),
        obj_max_bytes: inner.wal_obj_max_bytes,
        split_at,
      },
    )?;
    st.frozen_wal_segs.extend(new_frozen);
    (segments, st.pending_wal_bytes)
  };
  let io_guard = WalIoGuard::enter(inner, pending_bytes);
  let mut final_seq = None;
  upload_wal_segments(
    &inner.obj,
    &inner.cfg,
    segments,
    |first_seq, _| {
      let mut st = inner.state.borrow_mut();
      invalidate_wal_cache(&mut st, inner.cfg.shard_id, first_seq);
    },
    |first_seq, last_seq, key| {
      let mut st = inner.state.borrow_mut();
      record_uploaded_wal_seg(&mut st, inner.cfg.shard_id, first_seq, last_seq, key);
      inner.trim_pending(&mut st, last_seq);
      st.durable_wal_seq = st.durable_wal_seq.max(last_seq);
      final_seq = Some(last_seq);
    },
  )
  .await?;
  io_guard.finish();
  Ok(final_seq)
}

#[inline]
pub(crate) fn invalidate_wal_cache(st: &mut LsmState, shard_id: u64, first_seq: u64) {
  st.wal_seg_cache.remove(shard_id, first_seq);
  st.wal_write_gen = st.wal_write_gen.saturating_add(1);
}

#[inline]
pub(crate) fn record_uploaded_wal_seg(
  st: &mut LsmState,
  shard_id: u64,
  first_seq: u64,
  last_seq: u64,
  key: ObjKey,
) {
  invalidate_wal_cache(st, shard_id, first_seq);
  record_wal_span(&mut st.wal_spans, first_seq, last_seq);
  if st.sealed_wal_seeded {
    st.sealed_wal_index.insert(first_seq, key);
    st.sealed_wal_snapshot = None;
  }
}

struct BgWalGuard<O, C> {
  inner: Rc<Inner<O, C>>,
}

impl<O, C> Drop for BgWalGuard<O, C> {
  fn drop(&mut self) {
    let mut st = self.inner.state.borrow_mut();
    st.bg_wal_active = false;
    st.bg_wal_handle = None;
  }
}

async fn run_bg_wal_flusher<O: ObjStore, C>(inner: Rc<Inner<O, C>>) {
  let _guard = BgWalGuard {
    inner: Rc::clone(&inner),
  };
  loop {
    let should_flush = {
      let st = inner.state.borrow();
      !st.pending_wal.is_empty()
        && (st.closed
          || st.force_flush_now
          || st.pending_wal_bytes >= inner.cfg.wal_group_max_bytes)
    };
    if !should_flush {
      break;
    }
    if flush_wal_inner(&inner).await.is_err() {
      break;
    }
    yield_now().await;
  }
}

pub(crate) fn spawn_bg_wal_flusher<O: ObjStore + 'static, C: 'static>(inner: &Rc<Inner<O, C>>) {
  {
    let mut st = inner.state.borrow_mut();
    if st.bg_wal_active || st.closed {
      return;
    }
    st.bg_wal_active = true;
  }
  let inner_bg = Rc::clone(inner);
  match try_spawn_local(async move {
    run_bg_wal_flusher(inner_bg).await;
  }) {
    Ok(handle) => {
      let mut st = inner.state.borrow_mut();
      if st.bg_wal_active && !handle.is_finished() {
        st.bg_wal_handle = Some(handle);
      }
    }
    Err(_) => {
      inner.state.borrow_mut().bg_wal_active = false;
    }
  }
}

/// Validates a write batch against the engine's effective WAL object ceiling and L0 SST budget.
pub(crate) fn validate_engine_write<O, C>(
  inner: &Inner<O, C>,
  op_li: &[WalOp],
  approx_bytes: usize,
) -> LsmResult<()> {
  validate_wal_frame_cap(op_li, approx_bytes, inner.wal_obj_max_bytes)?;
  if !op_li.is_empty() {
    let empty_builder = new_l0_sst_builder(&inner.cfg)?;
    for op in op_li {
      let kind = if op.kind == WAL_OP_DELETE {
        EntryKind::Delete
      } else {
        EntryKind::Put
      };
      validate_entry_sst_budget(
        &empty_builder,
        inner.cfg.sst_max_bytes,
        op.key.len(),
        kind,
        op.val.len(),
      )?;
    }
  }
  Ok(())
}
