//! Drop guard and bounded local queue for unpublished or obsolete EC shard extents (`LR2_26`).

use core::{cell::RefCell, time::Duration};
use std::{collections::VecDeque, rc::Rc};

use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::{PoolId, SetId};
use hio_exec::{select, sleep, try_spawn_local, yield_now};
use hio_sync::Notify;

use crate::{
  catalog::{GcHandoffKind, PersistedGcHandoff},
  cluster::PoolCluster,
  error::PoolResult,
  hedged::TailCancelToken,
};

const MAX_DROP_GC_QUEUE: usize = 4096;
const DROP_GC_FLUSH_BATCH: usize = 64;
const DROP_GC_RETRY_DELAY: Duration = Duration::from_millis(250);

#[inline]
const fn handoff_rank(kind: GcHandoffKind) -> u8 {
  match kind {
    GcHandoffKind::Unpublished => 1,
    GcHandoffKind::UnpublishedInflight => 2,
    GcHandoffKind::Obsolete => 3,
  }
}

fn merge_handoff(dst: &mut PersistedGcHandoff, src: &PersistedGcHandoff) {
  dst.chunk_cnt = dst.chunk_cnt.max(src.chunk_cnt);
  if handoff_rank(src.kind) > handoff_rank(dst.kind) {
    dst.kind = src.kind;
  }
}

fn same_extent(a: &PersistedGcHandoff, b: &PersistedGcHandoff) -> bool {
  a.version == b.version && a.pool_id == b.pool_id && a.set_id == b.set_id && a.key == b.key
}

/// Bounded local queue buffering GC handoffs produced from cancelled future `Drop` impls.
///
/// Held behind its own `Rc<RefCell<_>>` so `Drop` never borrows `ClusterState` and never
/// requires `B`/`M` to be `'static`.
pub(crate) struct DropGcQueue {
  items: VecDeque<PersistedGcHandoff>,
  overflow_cnt: u64,
  notify: Rc<Notify>,
  flusher_spawned: bool,
}

impl DropGcQueue {
  pub(crate) fn new() -> Self {
    Self {
      items: VecDeque::new(),
      overflow_cnt: 0,
      notify: Rc::new(Notify::new()),
      flusher_spawned: false,
    }
  }

  pub(crate) fn len(&self) -> usize {
    self.items.len()
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.items.is_empty()
  }

  pub(crate) const fn overflow_cnt(&self) -> u64 {
    self.overflow_cnt
  }

  pub(crate) fn notify_one(&self) {
    self.notify.notify_one();
  }

  pub(crate) fn notify_handle(&self) -> Rc<Notify> {
    Rc::clone(&self.notify)
  }

  pub(crate) fn push(&mut self, handoff: PersistedGcHandoff) {
    if handoff.chunk_cnt == 0 {
      return;
    }
    if let Some(existing) = self.items.iter_mut().find(|e| same_extent(e, &handoff)) {
      merge_handoff(existing, &handoff);
      self.notify.notify_one();
      return;
    }
    if self.items.len() >= MAX_DROP_GC_QUEUE {
      self.overflow_cnt = self.overflow_cnt.saturating_add(1);
      self.notify.notify_one();
      return;
    }
    self.items.push_back(handoff);
    self.notify.notify_one();
  }

  fn pop_front(&mut self) -> Option<PersistedGcHandoff> {
    self.items.pop_front()
  }

  fn take_matching(&mut self, key: &str, version: u64) -> Option<PersistedGcHandoff> {
    let pos = self
      .items
      .iter()
      .position(|item| item.key == key && item.version == version)?;
    self.items.remove(pos)
  }

  /// Restores an in-flight handoff at the front without dropping it on retry or cancel.
  fn requeue_front(&mut self, handoff: PersistedGcHandoff) {
    if handoff.chunk_cnt == 0 {
      return;
    }
    if let Some(existing) = self.items.iter_mut().find(|e| same_extent(e, &handoff)) {
      merge_handoff(existing, &handoff);
      return;
    }
    self.items.push_front(handoff);
  }
}

/// Restores a popped handoff if `flush_drop_gc_queue` fails or is cancelled mid-await.
struct FlushGuard {
  queue: Rc<RefCell<DropGcQueue>>,
  item: Option<PersistedGcHandoff>,
}

impl Drop for FlushGuard {
  fn drop(&mut self) {
    if let Some(item) = self.item.take() {
      self.queue.borrow_mut().requeue_front(item);
    }
  }
}

/// RAII guard that enqueues orphaned EC extents into [`DropGcQueue`] when dropped while armed.
pub(crate) struct UnpublishedExtentGuard {
  queue: Rc<RefCell<DropGcQueue>>,
  key: ObjKey,
  pool_id: u32,
  set_id: u32,
  version: u64,
  chunk_cnt: u32,
  kind: GcHandoffKind,
  armed: bool,
  tail_cancel: Option<Rc<TailCancelToken>>,
}

impl UnpublishedExtentGuard {
  pub(crate) fn new_unpublished(
    queue: Rc<RefCell<DropGcQueue>>,
    key: ObjKey,
    pool_id: PoolId,
    set_id: SetId,
    version: u64,
  ) -> Self {
    Self {
      queue,
      key,
      pool_id: pool_id.0,
      set_id: set_id.0,
      version,
      chunk_cnt: 0,
      kind: GcHandoffKind::UnpublishedInflight,
      armed: true,
      tail_cancel: None,
    }
  }

  pub(crate) fn noop(queue: Rc<RefCell<DropGcQueue>>, key: ObjKey) -> Self {
    Self {
      queue,
      key,
      pool_id: 0,
      set_id: 0,
      version: 0,
      chunk_cnt: 0,
      kind: GcHandoffKind::Unpublished,
      armed: false,
      tail_cancel: None,
    }
  }

  pub(crate) fn attach_tail_cancel(&mut self, token: Rc<TailCancelToken>) {
    self.tail_cancel = Some(token);
  }

  pub(crate) fn cancel_tail(&self) {
    if let Some(ref token) = self.tail_cancel {
      token.cancel();
    }
  }

  pub(crate) const fn key(&self) -> &ObjKey {
    &self.key
  }

  pub(crate) fn record_chunk(&mut self, attempted: u32) {
    self.chunk_cnt = self.chunk_cnt.max(attempted);
  }

  pub(crate) fn upgrade_to_obsolete(&mut self) {
    self.kind = GcHandoffKind::Obsolete;
  }

  pub(crate) fn set_kind(&mut self, kind: GcHandoffKind) {
    if handoff_rank(kind) > handoff_rank(self.kind) {
      self.kind = kind;
    }
  }

  pub(crate) fn disarm(&mut self) {
    self.armed = false;
    if let Some(ref token) = self.tail_cancel
      && !token.is_cancelled()
    {
      token.mark_committed();
    }
  }

  pub(crate) fn to_handoff(&self, kind: GcHandoffKind) -> PersistedGcHandoff {
    let effective_kind = if handoff_rank(self.kind) == handoff_rank(GcHandoffKind::Obsolete) {
      GcHandoffKind::Obsolete
    } else {
      kind
    };
    PersistedGcHandoff {
      kind: effective_kind,
      pool_id: self.pool_id,
      set_id: self.set_id,
      version: self.version,
      chunk_cnt: self.chunk_cnt,
      key: self.key.as_str().to_owned(),
    }
  }
}

impl Drop for UnpublishedExtentGuard {
  fn drop(&mut self) {
    if self.armed {
      self.cancel_tail();
      if self.chunk_cnt > 0 {
        let handoff = PersistedGcHandoff {
          kind: self.kind,
          pool_id: self.pool_id,
          set_id: self.set_id,
          version: self.version,
          chunk_cnt: self.chunk_cnt,
          key: self.key.as_str().to_owned(),
        };
        self.queue.borrow_mut().push(handoff);
      }
    }
  }
}

impl<B, M> PoolCluster<B, M> {
  pub(crate) fn new_unpublished_guard(
    &self,
    key: &ObjKey,
    pool_id: PoolId,
    set_id: SetId,
    version: u64,
  ) -> UnpublishedExtentGuard {
    let queue = Rc::clone(&self.state.borrow().drop_gc_queue);
    UnpublishedExtentGuard::new_unpublished(queue, key.clone(), pool_id, set_id, version)
  }

  pub(crate) fn new_noop_gc_guard(&self, key: &ObjKey) -> UnpublishedExtentGuard {
    let queue = Rc::clone(&self.state.borrow().drop_gc_queue);
    UnpublishedExtentGuard::noop(queue, key.clone())
  }

  /// Returns the number of dropped-future GC handoffs buffered in the local queue.
  #[must_use]
  pub fn pending_drop_gc_cnt(&self) -> usize {
    self.state.borrow().drop_gc_queue.borrow().len()
  }

  /// Returns total dropped-future GC handoffs discarded because the local queue was full.
  #[must_use]
  pub fn drop_gc_overflow_cnt(&self) -> u64 {
    self.state.borrow().drop_gc_queue.borrow().overflow_cnt()
  }

  /// Spawns a lazy local background task that flushes `drop_gc_queue` when notified.
  ///
  /// Holds only a `Weak` reference to `ClusterState`, so the task exits cleanly once the
  /// cluster is dropped.
  pub fn spawn_drop_gc_flusher(&self) -> bool
  where
    B: ObjStore + Clone + 'static,
    M: ObjStore + Clone + 'static,
  {
    let (queue, notify) = {
      let st = self.state.borrow();
      let mut q = st.drop_gc_queue.borrow_mut();
      if q.flusher_spawned {
        return true;
      }
      q.flusher_spawned = true;
      (Rc::clone(&st.drop_gc_queue), q.notify_handle())
    };
    let weak = Rc::downgrade(&self.state);
    let queue_on_err = Rc::clone(&queue);
    let spawned = try_spawn_local(async move {
      loop {
        if weak.strong_count() == 0 {
          break;
        }
        let has_pending = !queue.borrow().is_empty();
        if has_pending {
          let Some(state) = weak.upgrade() else {
            break;
          };
          let cluster = PoolCluster { state };
          let flush_res = cluster.flush_drop_gc_queue(DROP_GC_FLUSH_BATCH).await;
          drop(cluster);
          match flush_res {
            Ok(_) if !queue.borrow().is_empty() => {
              yield_now().await;
              continue;
            }
            Ok(_) => {}
            Err(_) => {
              if weak.strong_count() == 0 {
                break;
              }
              let _ = select(notify.notified(), sleep(DROP_GC_RETRY_DELAY)).await;
              continue;
            }
          }
        }
        if weak.strong_count() == 0 {
          break;
        }
        notify.notified().await;
      }
    });
    if spawned.is_err() {
      queue_on_err.borrow_mut().flusher_spawned = false;
      return false;
    }
    true
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Flushes up to `limit` buffered drop-guard GC handoffs to `meta_store`.
  ///
  /// Tries `sys/pool/gc/` first and falls back to `sys/pool/handoff/`; an item is requeued at
  /// the front only when both writes fail or this future is cancelled mid-await.
  pub async fn flush_drop_gc_queue(&self, limit: usize) -> PoolResult<usize> {
    if limit == 0 {
      return Ok(0);
    }
    let (queue, key_locks) = {
      let st = self.state.borrow();
      (Rc::clone(&st.drop_gc_queue), st.key_locks.clone())
    };
    let mut flushed = 0_usize;
    while flushed < limit {
      let Some(handoff) = queue.borrow_mut().pop_front() else {
        break;
      };
      if handoff.chunk_cnt == 0 {
        continue;
      }
      let Ok(logical_key) = ObjKey::parse(&handoff.key) else {
        continue;
      };
      let mut guard = FlushGuard {
        queue: Rc::clone(&queue),
        item: Some(handoff),
      };
      let key_slot = key_locks.slot(Rc::<str>::from(logical_key.as_str()));
      let (_key_guard, _) = key_slot.lock().await;
      let Some(ref req_handoff) = guard.item else {
        continue;
      };
      // Avoid `enqueue_or_persist_gc_handoff`, which returns `Err` even when handoff succeeded.
      let res = match self
        .enqueue_gc_intent(req_handoff.as_gc_req(&logical_key))
        .await
      {
        Ok(()) => Ok(()),
        Err(enqueue_err) => match self.persist_gc_handoff(&logical_key, req_handoff).await {
          Ok(()) => Ok(()),
          Err(_) => Err(enqueue_err),
        },
      };
      res?;
      guard.item = None;
      flushed += 1;
    }
    Ok(flushed)
  }

  /// Promotes a specific `(key, version)` entry from `drop_gc_queue` to `sys/pool/gc/` (falling
  /// back to `sys/pool/handoff/`), restoring it into the queue on failure or cancel.
  pub(crate) async fn flush_drop_gc_entry(&self, key: &ObjKey, version: u64) -> PoolResult<()> {
    let (queue, key_locks) = {
      let st = self.state.borrow();
      (Rc::clone(&st.drop_gc_queue), st.key_locks.clone())
    };
    let Some(handoff) = queue.borrow_mut().take_matching(key.as_str(), version) else {
      return Ok(());
    };
    if handoff.chunk_cnt == 0 {
      return Ok(());
    }
    let mut guard = FlushGuard {
      queue,
      item: Some(handoff),
    };
    let key_slot = key_locks.slot(Rc::<str>::from(key.as_str()));
    let (_key_guard, _) = key_slot.lock().await;
    let Some(ref req_handoff) = guard.item else {
      return Ok(());
    };
    if let Err(enqueue_err) = self.enqueue_gc_intent(req_handoff.as_gc_req(key)).await {
      self
        .persist_gc_handoff(key, req_handoff)
        .await
        .map_err(|_| enqueue_err)?;
    }
    guard.item = None;
    Ok(())
  }
}
