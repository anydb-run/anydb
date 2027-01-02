//! Per-core lockless `Placement::Pack` micro-batch group commit and pack metadata lifecycle.

use core::{
  cell::RefCell,
  future::poll_fn,
  task::{Poll, Waker},
  time::Duration,
};
use std::collections::VecDeque;

mod ref_ops;

use anydb_obj_s3::{BlobRef, PackCatalogRecord, key::pack_catalog_key};
use anydb_spi_kv::{CdcSource, KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{
  DeleteCond, MAX_SMALL_OBJ_BYTE, ObjErr, ObjStore, ObjStreamStore, PackWriteItem, PackedNeedleRef,
  PutCond,
};
use hio::{select, time::sleep};
use ihash::{HashMap, HashMapExt, HashSet};

pub(crate) use crate::pack_ingest::{
  PackPutReq, PutIngestOutcome, into_stream_outcome, pack_put_target,
};
use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  keys::pack_obj_key,
  meta::{FenceSet, S3Store},
  pack_ops::retired_pack_intent_key,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
  writer_lifecycle::WriterLifecycleTracker,
};

fn internal(msg: &'static str) -> S3Error {
  S3Error::new(S3ErrCode::InternalError, msg)
}

/// Default immutable pack volume sealing target (3.5 MiB).
pub(crate) const DEFAULT_PACK_TARGET_BYTES: usize = 3_670_016;
/// Default group-commit coalescing window in milliseconds (2 ms).
pub(crate) const DEFAULT_PACK_COALESCE_MS: u64 = 2;
/// Default maximum pending needles buffered in the per-core pack queue.
pub(crate) const DEFAULT_PACK_MAX_QUEUE_ITEMS: usize = 4096;
/// Default maximum buffered bytes in the per-core pack queue (32 MiB).
pub(crate) const DEFAULT_PACK_MAX_QUEUE_BYTES: usize = 32 * 1024 * 1024;
/// Hard ceiling on sealed pack volume wire bytes including headers (4 MiB).
const PACK_BATCH_MAX_BYTE: usize = MAX_SMALL_OBJ_BYTE;
/// Volume header overhead accounted per sealed pack volume.
const PACK_VOLUME_HDR_BYTE: usize = 16;
/// Per-needle header and index allowance used for batch size estimation.
const PACK_NEEDLE_OVERHEAD_BYTE: usize = 64;

/// Configurable micro-batch packing knobs of one per-core store.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PackBatchCfg {
  /// Estimated sealed volume size that triggers an immediate leader seal.
  pub(crate) target_pack_bytes: usize,
  /// Upper bound on leader coalescing delay before sealing a partial batch.
  pub(crate) coalesce_wait: Duration,
  /// Maximum queued needle waiters before rejecting new submissions with `503`.
  pub(crate) max_queue_items: usize,
  /// Maximum buffered wire bytes before rejecting new submissions with `503`.
  pub(crate) max_queue_bytes: usize,
  /// Explicit non-default coalescing window configured by caller/tests.
  pub(crate) explicit_coalesce: bool,
}

impl Default for PackBatchCfg {
  fn default() -> Self {
    Self {
      target_pack_bytes: DEFAULT_PACK_TARGET_BYTES,
      coalesce_wait: Duration::from_millis(DEFAULT_PACK_COALESCE_MS),
      max_queue_items: DEFAULT_PACK_MAX_QUEUE_ITEMS,
      max_queue_bytes: DEFAULT_PACK_MAX_QUEUE_BYTES,
      explicit_coalesce: false,
    }
  }
}

/// Outcome of one needle submission to the per-core pack micro-batch writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PackSubmitResult {
  /// Needle was sealed inside `pack_id` at `offset` carrying `len` payload bytes.
  Packed {
    pack_id: u64,
    offset: u64,
    len: u32,
    /// Total sealed pack volume size in bytes.
    pack_total_bytes: u64,
  },
  /// Backend rejected packed writes; the caller falls back using the original bytes.
  Unsupported(Vec<u8>),
}

struct PendingNeedle {
  id: u64,
  blob_id: u64,
  data: Vec<u8>,
  prev: Option<u64>,
  next: Option<u64>,
}

/// Per-core pack micro-batch state owned through a `RefCell` (single-core `!Send`).
#[derive(Default)]
pub(crate) struct PackBatchState {
  cfg: PackBatchCfg,
  next_id: u64,
  estimated_bytes: usize,
  queue_head: Option<u64>,
  queue_tail: Option<u64>,
  pending_payloads: HashMap<u64, PendingNeedle>,
  /// Waiter identifiers of submissions still awaiting their result.
  active: HashSet<u64>,
  results: HashMap<u64, S3Result<PackSubmitResult>>,
  wakers: HashMap<u64, Waker>,
  leader: bool,
  full_waker: Option<Waker>,
  /// Orphaned needles from dropped waiters awaiting KV release with optional durable marker.
  aborted_releases: VecDeque<(u64, u64, Option<Vec<u8>>)>,
  /// Durable marker keys currently represented in `aborted_releases`.
  aborted_release_keys: HashSet<Vec<u8>>,
  recovered_releases: bool,
  /// Resume cursor of the next persisted aborted-release scan page.
  release_scan_cursor: Option<Vec<u8>>,
  release_persist_seq: u64,
  /// Active in-flight read leases keyed by `pack_id`.
  pub(crate) read_leases: HashMap<u64, usize>,
  /// Local in-flight compaction claims keyed by `old_pack_id` with unique guard tokens.
  active_compacts: HashMap<u64, u64>,
  /// Monotonic token source for local compaction claim guards.
  next_compact_token: u64,
}

thread_local! {
  static PACK_WRITERS: RefCell<WriterLifecycleTracker> =
    RefCell::new(WriterLifecycleTracker::default());
}

pub(crate) fn pack_register_writer(writer_id: u64) {
  PACK_WRITERS.with(|cell| cell.borrow_mut().register(writer_id));
}

pub(crate) fn pack_unregister_writer(writer_id: u64) {
  PACK_WRITERS.with(|cell| cell.borrow_mut().unregister(writer_id));
}

pub(crate) fn pack_writer_known_dropped(writer_id: u64) -> bool {
  PACK_WRITERS.with(|cell| cell.borrow().is_known_dropped(writer_id))
}

impl PackBatchState {
  /// Queues one aborted release, skipping duplicate durable marker keys.
  fn push_aborted_release(&mut self, pack_id: u64, len: u64, key: Option<Vec<u8>>) -> bool {
    if let Some(marker) = key.as_ref()
      && !self.aborted_release_keys.insert(marker.clone())
    {
      return false;
    }
    self.aborted_releases.push_back((pack_id, len, key));
    true
  }

  /// Pops the oldest aborted release and releases its marker key reservation.
  fn pop_aborted_release(&mut self) -> Option<(u64, u64, Option<Vec<u8>>)> {
    let item = self.aborted_releases.pop_front()?;
    if let Some(marker) = item.2.as_deref() {
      self.aborted_release_keys.remove(marker);
    }
    Some(item)
  }

  /// Reserves a local compaction guard token unless `old_pack_id` is already active.
  pub(crate) fn begin_compact_claim(&mut self, old_pack_id: u64) -> Option<u64> {
    if self.active_compacts.contains_key(&old_pack_id) {
      return None;
    }
    self.next_compact_token = self.next_compact_token.wrapping_add(1).max(1);
    let token = self.next_compact_token;
    self.active_compacts.insert(old_pack_id, token);
    Some(token)
  }

  /// Returns whether another local guard currently owns compaction of `old_pack_id`.
  pub(crate) fn compact_claim_conflict(&self, old_pack_id: u64, token: u64) -> bool {
    self
      .active_compacts
      .get(&old_pack_id)
      .is_some_and(|cur| *cur != token)
  }

  /// Releases a local compaction guard token when it still matches the stored owner.
  pub(crate) fn end_compact_claim(&mut self, old_pack_id: u64, token: u64) {
    if self.active_compacts.get(&old_pack_id) == Some(&token) {
      self.active_compacts.remove(&old_pack_id);
    }
  }

  /// Queues one needle within backpressure bounds, returning its id and full-batch waker.
  fn enqueue(&mut self, blob_id: u64, data: Vec<u8>) -> S3Result<(u64, Option<Waker>)> {
    let wire_len = data.len().saturating_add(PACK_NEEDLE_OVERHEAD_BYTE);
    let max_items = self.cfg.max_queue_items.max(1);
    let max_bytes = self.cfg.max_queue_bytes.max(1);
    if self.pending_payloads.len() >= max_items
      || self.estimated_bytes.saturating_add(wire_len) > max_bytes
    {
      return Err(S3Error::new(
        S3ErrCode::ServiceUnavailable,
        "pack micro-batch backpressure limit exceeded",
      ));
    }
    self.next_id = self.next_id.wrapping_add(1).max(1);
    let id = self.next_id;
    self.estimated_bytes = self.estimated_bytes.saturating_add(wire_len);
    let prev = self.queue_tail;
    if let Some(tail) = prev.and_then(|t| self.pending_payloads.get_mut(&t)) {
      tail.next = Some(id);
    } else if prev.is_none() {
      self.queue_head = Some(id);
    }
    self.queue_tail = Some(id);
    let node = PendingNeedle {
      id,
      blob_id,
      data,
      prev,
      next: None,
    };
    self.pending_payloads.insert(id, node);
    self.active.insert(id);
    let target = self.cfg.target_pack_bytes.min(PACK_BATCH_MAX_BYTE);
    let wake = if self.estimated_bytes >= target {
      self.full_waker.take()
    } else {
      None
    };
    Ok((id, wake))
  }

  /// Removes one pending needle from the FIFO queue in O(1).
  fn unlink_pending(&mut self, id: u64) -> Option<PendingNeedle> {
    let node = self.pending_payloads.remove(&id)?;
    let (prev, next) = (node.prev, node.next);
    if let Some(p) = prev.and_then(|p| self.pending_payloads.get_mut(&p)) {
      p.next = next;
    } else if prev.is_none() {
      self.queue_head = next;
    }
    if let Some(n) = next.and_then(|n| self.pending_payloads.get_mut(&n)) {
      n.prev = prev;
    } else if next.is_none() {
      self.queue_tail = prev;
    }
    Some(node)
  }

  /// Removes active queued needles chunked so the sealed volume fits within `PACK_BATCH_MAX_BYTE`.
  fn drain_chunk(&mut self) -> Vec<PendingNeedle> {
    let mut items = Vec::new();
    let mut total = PACK_VOLUME_HDR_BYTE;
    while let Some(front_id) = self.queue_head {
      let Some(front) = self.pending_payloads.get(&front_id) else {
        break;
      };
      let item_wire = front.data.len().saturating_add(PACK_NEEDLE_OVERHEAD_BYTE);
      if !items.is_empty() && total.saturating_add(item_wire) > PACK_BATCH_MAX_BYTE {
        break;
      }
      let Some(item) = self.unlink_pending(front_id) else {
        break;
      };
      self.estimated_bytes = self.estimated_bytes.saturating_sub(item_wire);
      total = total.saturating_add(item_wire);
      items.push(item);
    }
    items
  }

  /// Stores one waiter result and returns the waker; orphaned packed needles are queued for release.
  fn complete(&mut self, id: u64, res: S3Result<PackSubmitResult>) -> Option<Waker> {
    if !self.active.remove(&id) {
      if let Ok(PackSubmitResult::Packed { pack_id, len, .. }) = res {
        self.push_aborted_release(pack_id, u64::from(len), None);
      }
      return None;
    }
    self.results.insert(id, res);
    self.wakers.remove(&id)
  }

  /// Removes every registered waiter waker so the caller can wake them outside the borrow.
  fn take_waiters(&mut self) -> Vec<Waker> {
    self.wakers.drain().map(|(_, waker)| waker).collect()
  }
}

/// Removes one waiter registration in O(1) when its submission future is dropped.
struct WaiterGuard<'a> {
  state: &'a RefCell<PackBatchState>,
  id: u64,
}

impl Drop for WaiterGuard<'_> {
  fn drop(&mut self) {
    let mut st = self.state.borrow_mut();
    st.wakers.remove(&self.id);
    st.active.remove(&self.id);
    if let Some(Ok(PackSubmitResult::Packed { pack_id, len, .. })) = st.results.remove(&self.id) {
      st.push_aborted_release(pack_id, u64::from(len), None);
    }
    if let Some(item) = st.unlink_pending(self.id) {
      let wire = item.data.len().saturating_add(PACK_NEEDLE_OVERHEAD_BYTE);
      st.estimated_bytes = st.estimated_bytes.saturating_sub(wire);
    }
  }
}

/// Releases leadership, fails undelivered drained waiters, and wakes queued waiters on drop.
struct LeaderGuard<'a> {
  state: &'a RefCell<PackBatchState>,
  in_flight: Vec<u64>,
}

impl Drop for LeaderGuard<'_> {
  fn drop(&mut self) {
    let wake_li = {
      let mut st = self.state.borrow_mut();
      st.leader = false;
      st.full_waker = None;
      let mut wake = st.take_waiters();
      if !self.in_flight.is_empty() {
        let err = S3Error::new(S3ErrCode::ServiceUnavailable, "pack batch leader cancelled");
        for id in self.in_flight.drain(..) {
          if let Some(waker) = st.complete(id, Err(err.clone())) {
            wake.push(waker);
          }
        }
      }
      wake
    };
    for waker in wake_li {
      waker.wake();
    }
  }
}

/// Arguments for writing packed needle back-reference and object-reference rows in a txn.
pub(crate) struct PackRefWrite<'a> {
  pub(crate) bucket_id: u64,
  pub(crate) key: &'a str,
  pub(crate) hlc_ms: u64,
  pub(crate) hlc_logical: u32,
  pub(crate) version_seq: u64,
  pub(crate) bref: &'a BlobRef,
}

/// Ensures pending waiter wakers are still woken if a flush awaits and is cancelled.
struct WakeOnDrop(Vec<Waker>);

impl WakeOnDrop {
  fn wake_all(&mut self) {
    for waker in self.0.drain(..) {
      waker.wake();
    }
  }
}

impl Drop for WakeOnDrop {
  fn drop(&mut self) {
    self.wake_all();
  }
}

/// Restores an in-flight orphan release entry if the release task future is dropped.
struct AbortRestoreGuard<'a> {
  state: &'a RefCell<PackBatchState>,
  item: Option<(u64, u64, Option<Vec<u8>>)>,
}

impl Drop for AbortRestoreGuard<'_> {
  fn drop(&mut self) {
    if let Some(item) = self.item.take() {
      self
        .state
        .borrow_mut()
        .push_aborted_release(item.0, item.1, item.2);
    }
  }
}

impl<B, O, S, L> S3Store<B, O, S, L>
where
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
{
  /// Reconfigures the per-core pack micro-batch target size and coalescing window.
  pub fn set_pack_batch_cfg(&self, target_pack_bytes: usize, coalesce_ms: u64) {
    let mut st = self.pack_acc.borrow_mut();
    st.cfg.target_pack_bytes = target_pack_bytes.max(1);
    st.cfg.coalesce_wait = Duration::from_millis(coalesce_ms);
    st.cfg.explicit_coalesce = coalesce_ms > DEFAULT_PACK_COALESCE_MS;
  }

  /// Reconfigures the queue item and byte backpressure limits for the per-core pack batcher.
  pub fn set_pack_backpressure_cfg(&self, max_queue_items: usize, max_queue_bytes: usize) {
    let mut st = self.pack_acc.borrow_mut();
    st.cfg.max_queue_items = max_queue_items.max(1);
    st.cfg.max_queue_bytes = max_queue_bytes.max(1);
  }

  /// Submits one needle to the per-core micro-batch group-commit writer.
  pub async fn submit_packed_needle(
    &self,
    blob_id: u64,
    data: Vec<u8>,
  ) -> S3Result<PackSubmitResult> {
    let (id, wake) = self.pack_acc.borrow_mut().enqueue(blob_id, data)?;
    if let Some(waker) = wake {
      waker.wake();
    }
    let _waiter = WaiterGuard {
      state: &self.pack_acc,
      id,
    };
    loop {
      if let Some(res) = self.pack_acc.borrow_mut().results.remove(&id) {
        return res;
      }
      let become_leader = {
        let mut st = self.pack_acc.borrow_mut();
        let free = !st.leader;
        st.leader = true;
        free
      };
      if become_leader {
        let mut leader = LeaderGuard {
          state: &self.pack_acc,
          in_flight: Vec::new(),
        };
        self.run_pack_leader(&mut leader.in_flight).await;
        continue;
      }
      let out = poll_fn(|cx| {
        let mut st = self.pack_acc.borrow_mut();
        if let Some(res) = st.results.remove(&id) {
          return Poll::Ready(Some(res));
        }
        if !st.leader {
          // Leadership is free while our needle is queued: retry leadership.
          return Poll::Ready(None);
        }
        st.wakers.insert(id, cx.waker().clone());
        Poll::Pending
      })
      .await;
      if let Some(res) = out {
        return res;
      }
    }
  }

  async fn run_pack_leader(&self, in_flight: &mut Vec<u64>) {
    self.flush_aborted_pack_releases().await;
    loop {
      let (wait, seal_immediately) = {
        let st = self.pack_acc.borrow();
        if st.queue_head.is_none() {
          return;
        }
        let target = st.cfg.target_pack_bytes.min(PACK_BATCH_MAX_BYTE);
        // Seal solo needles immediately at default 2ms window when no concurrent batch/seal is active.
        let solo = st.pending_payloads.len() <= 1
          && st.active.len() <= 1
          && in_flight.is_empty()
          && !st.cfg.explicit_coalesce;
        (st.cfg.coalesce_wait, solo || st.estimated_bytes >= target)
      };
      if !wait.is_zero() && !seal_immediately {
        let full = poll_fn(|cx| {
          let mut st = self.pack_acc.borrow_mut();
          let target = st.cfg.target_pack_bytes.min(PACK_BATCH_MAX_BYTE);
          if st.estimated_bytes >= target {
            return Poll::Ready(());
          }
          st.full_waker = Some(cx.waker().clone());
          Poll::Pending
        });
        let _ = select(sleep(wait), full).await;
        self.pack_acc.borrow_mut().full_waker = None;
      }
      let items = self.pack_acc.borrow_mut().drain_chunk();
      if items.is_empty() {
        self.flush_aborted_pack_releases().await;
        return;
      }
      *in_flight = items.iter().map(|item| item.id).collect();
      self.seal_pack_chunk(items, in_flight).await;
    }
  }

  async fn seal_pack_chunk(&self, items: Vec<PendingNeedle>, in_flight: &mut Vec<u64>) {
    let pack_id = match self.alloc_blob_id().await {
      Ok(id) => id,
      Err(err) => {
        self.fail_pack_chunk(items, in_flight, err);
        return;
      }
    };
    let pack_key = match pack_obj_key(pack_id) {
      Ok(key) => key,
      Err(err) => {
        self.fail_pack_chunk(items, in_flight, err);
        return;
      }
    };
    if let Err(err) = self.defer_retired_pack_gc(pack_id).await {
      self.fail_pack_chunk(items, in_flight, err);
      return;
    }
    let write_li: Vec<PackWriteItem<'_>> = items
      .iter()
      .map(|item| PackWriteItem {
        blob_id: item.blob_id,
        data: item.data.as_slice(),
      })
      .collect();
    let seal_res = self
      .obj
      .put_packed_batch(&pack_key, pack_id, &write_li, PutCond::if_absent())
      .await;
    drop(write_li);
    let seal = match seal_res {
      Ok(seal) => seal,
      Err(ObjErr::Protocol(_)) => {
        if let Err(del_err) = self
          .delete_cleanup_key(&retired_pack_intent_key(pack_id))
          .await
        {
          log::warn!(
            "s3 failed clearing pre-armed retired pack intent {pack_id}: {}",
            del_err.message()
          );
        }
        let done = items
          .into_iter()
          .map(|item| (item.id, Ok(PackSubmitResult::Unsupported(item.data))));
        let mut wake = WakeOnDrop(self.deliver_pack_results(in_flight, done));
        wake.wake_all();
        return;
      }
      Err(err) => {
        self.fail_pack_chunk(items, in_flight, S3Error::from(err));
        return;
      }
    };
    let cat = PackCatalogRecord {
      bucket_id: 0,
      pack_id: seal.pack_id,
      total_byte: seal.meta.size_byte,
      live_byte: seal.live_bytes,
      sealed: true,
    };
    if let Err((err, undetermined)) = self.write_pack_catalog_row(seal.pack_id, &cat).await {
      if !undetermined {
        match self.obj.delete(&pack_key, DeleteCond::any()).await {
          Ok(_) | Err(ObjErr::NotFound) => {
            if let Err(del_err) = self
              .delete_cleanup_key(&retired_pack_intent_key(seal.pack_id))
              .await
            {
              log::warn!(
                "s3 failed clearing rolled-back pack intent {}: {}",
                seal.pack_id,
                del_err.message()
              );
            }
          }
          Err(del_err) => {
            log::warn!(
              "s3 failed rolling back uncommitted pack volume {}: {del_err}",
              seal.pack_id
            );
          }
        }
      }
      self.fail_pack_chunk(items, in_flight, err);
      return;
    }
    let total_byte = seal.meta.size_byte;
    let mut needles: HashMap<u64, PackedNeedleRef> = HashMap::with_capacity(seal.needles.len());
    for needle in seal.needles {
      needles.insert(needle.blob_id, needle);
    }
    let done = items.into_iter().map(|item| {
      let res = match needles.get(&item.blob_id) {
        Some(needle) => Ok(PackSubmitResult::Packed {
          pack_id: needle.pack_id,
          offset: needle.offset,
          len: needle.len,
          pack_total_bytes: total_byte,
        }),
        None => Err(internal("packed batch seal omitted a needle locator")),
      };
      (item.id, res)
    });
    let mut wake = WakeOnDrop(self.deliver_pack_results(in_flight, done));
    self.flush_aborted_pack_releases().await;
    wake.wake_all();
  }

  fn fail_pack_chunk(&self, items: Vec<PendingNeedle>, in_flight: &mut Vec<u64>, err: S3Error) {
    let done = items.into_iter().map(|item| (item.id, Err(err.clone())));
    let mut wake = WakeOnDrop(self.deliver_pack_results(in_flight, done));
    wake.wake_all();
  }

  /// Publishes batch results and clears `in_flight`, returning waiter wakers for deferred wake.
  fn deliver_pack_results(
    &self,
    in_flight: &mut Vec<u64>,
    done: impl IntoIterator<Item = (u64, S3Result<PackSubmitResult>)>,
  ) -> Vec<Waker> {
    let mut wake_li = Vec::new();
    {
      let mut st = self.pack_acc.borrow_mut();
      in_flight.clear();
      for (id, res) in done {
        if let Some(waker) = st.complete(id, res) {
          wake_li.push(waker);
        }
      }
    }
    wake_li
  }

  async fn write_pack_catalog_row(
    &self,
    pack_id: u64,
    rec: &PackCatalogRecord,
  ) -> Result<(), (S3Error, bool)> {
    let kv = self.plane.store();
    let key = pack_catalog_key(pack_id);
    let intent_key = retired_pack_intent_key(pack_id);
    let mut fence_li = FenceSet::new();
    if let Err(err) = fence_li.push(kv, &key) {
      return Err((err, false));
    }
    if let Err(err) = fence_li.push(kv, &intent_key) {
      return Err((err, false));
    }
    let items = [
      WriteItem {
        key,
        op: WriteOp::Put(icode::encode(rec)),
        cond: WriteCond::IfAbsent,
      },
      WriteItem {
        key: intent_key,
        op: WriteOp::Delete,
        cond: WriteCond::None,
      },
    ];
    match kv.write_batch(fence_li.as_slice(), &items, None).await {
      Ok(_) => Ok(()),
      Err(err) => {
        let undetermined = err == KvErr::Undetermined;
        Err((err.into(), undetermined))
      }
    }
  }
}
