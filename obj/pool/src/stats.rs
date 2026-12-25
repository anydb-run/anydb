//! Persistent storage telemetry checkpointing, offline paged reconciliation, and per-key metadata gates.

use std::{
  cell::RefCell,
  collections::BTreeMap,
  future::poll_fn,
  rc::Rc,
  task::{Poll, Waker},
  time::Duration,
};

use anydb_spi_obj::{CodecKind, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use hio_exec::sleep;
use ihash::HashMap;

use crate::{
  catalog::{EntryKind, OBJ_ENTRY_PREFIX, PersistedAuxStats, PersistedObjEntry, stats_aux_key},
  cluster::{ClusterState, PoolCluster},
  error::{PoolErr, PoolResult},
  hedged::join_all_concurrent,
  types::{PoolStorageStats, entry_storage_metrics},
};

const RECONCILE_META_BATCH: usize = 32;
const STATS_FLUSH_BATCH_OPS: u32 = 64;
const RESTART_VER_STRIDE: u64 = 1_000_000;
const VER_EPOCH_KEY: &str = "sys/pool/ver/epoch";

#[derive(Default)]
struct KeyGate {
  held: bool,
  next_ticket: u64,
  waiters: BTreeMap<u64, Option<Waker>>,
}

type KeyLockMap = Rc<RefCell<HashMap<Box<str>, KeyGate>>>;

/// Single-core per-key async FIFO lock serializing metadata CAS + tombstone cleanup on the same key.
#[derive(Clone, Default)]
pub(crate) struct KeyLock {
  map: KeyLockMap,
}

pub(crate) struct KeyLockGuard {
  key: Box<str>,
  map: KeyLockMap,
}

struct WaitTicketDrop {
  key: Box<str>,
  map: KeyLockMap,
  ticket: Option<u64>,
}

impl Drop for WaitTicketDrop {
  fn drop(&mut self) {
    let Some(ticket) = self.ticket.take() else {
      return;
    };
    let wake = {
      let mut map = self.map.borrow_mut();
      let Some(gate) = map.get_mut(self.key.as_ref()) else {
        return;
      };
      gate.waiters.remove(&ticket);
      if !gate.held {
        if let Some((_, w_opt)) = gate.waiters.iter_mut().next() {
          w_opt.take()
        } else {
          map.remove(self.key.as_ref());
          None
        }
      } else {
        None
      }
    };
    if let Some(waker) = wake {
      waker.wake();
    }
  }
}

#[derive(Clone, Copy)]
pub(crate) struct EntryMetrics {
  pub(crate) orig_len: u64,
  pub(crate) stored: u64,
  pub(crate) phys: u64,
  pub(crate) pack_needle_bytes: Option<u64>,
}

impl EntryMetrics {
  pub(crate) fn from_entry(entry: &PersistedObjEntry) -> Self {
    let inline_len = entry.inline_data.as_deref().map(<[u8]>::len);
    let (stored, phys) = entry_storage_metrics(entry.loc.profile, &entry.chunks, inline_len);
    Self {
      orig_len: entry.loc.orig_len,
      stored,
      phys,
      pack_needle_bytes: entry.pack_needle_bytes,
    }
  }
}

impl Drop for KeyLockGuard {
  fn drop(&mut self) {
    let wake = {
      let mut map = self.map.borrow_mut();
      let Some(gate) = map.get_mut(self.key.as_ref()) else {
        return;
      };
      gate.held = false;
      if let Some((_, w_opt)) = gate.waiters.iter_mut().next() {
        w_opt.take()
      } else {
        map.remove(self.key.as_ref());
        None
      }
    };
    if let Some(waker) = wake {
      waker.wake();
    }
  }
}

impl KeyLock {
  pub(crate) async fn acquire(&self, key: &str) -> KeyLockGuard {
    let owned_key: Box<str> = key.into();
    let mut ticket_drop = WaitTicketDrop {
      key: owned_key.clone(),
      map: Rc::clone(&self.map),
      ticket: None,
    };
    poll_fn(|cx| {
      let mut map = ticket_drop.map.borrow_mut();
      let gate = map.entry(owned_key.clone()).or_default();
      match ticket_drop.ticket {
        None => {
          if !gate.held && gate.waiters.is_empty() {
            gate.held = true;
            return Poll::Ready(KeyLockGuard {
              key: owned_key.clone(),
              map: Rc::clone(&ticket_drop.map),
            });
          }
          let ticket = gate.next_ticket;
          gate.next_ticket = ticket.saturating_add(1);
          gate.waiters.insert(ticket, Some(cx.waker().clone()));
          ticket_drop.ticket = Some(ticket);
          Poll::Pending
        }
        Some(ticket) => {
          let is_head = gate
            .waiters
            .first_key_value()
            .is_some_and(|(&head, _)| head == ticket);
          if !gate.held && is_head {
            gate.waiters.remove(&ticket);
            gate.held = true;
            ticket_drop.ticket = None;
            return Poll::Ready(KeyLockGuard {
              key: owned_key.clone(),
              map: Rc::clone(&ticket_drop.map),
            });
          }
          if let Some(slot) = gate.waiters.get_mut(&ticket) {
            let replace = slot.as_ref().is_none_or(|w| !w.will_wake(cx.waker()));
            if replace {
              *slot = Some(cx.waker().clone());
            }
          }
          Poll::Pending
        }
      }
    })
    .await
  }
}

impl<B, M> ClusterState<B, M> {
  fn set_pack_dead_clamped(&mut self, next_dead: u64) {
    let clamped = next_dead.min(self.pack_raw_needle_bytes);
    if clamped != self.pack_dead_reported_bytes {
      self.pack_dead_reported_bytes = clamped;
      self.aux_dirty = true;
    }
    self.storage_stats.pack_live_bytes = self
      .pack_raw_needle_bytes
      .saturating_sub(self.pack_dead_reported_bytes);
  }

  fn subtract_prev_live(&mut self, prev: Option<EntryMetrics>) {
    let Some(m) = prev else {
      return;
    };
    if let Some(needles) = m.pack_needle_bytes {
      self.storage_stats.pack_total_bytes = self
        .storage_stats
        .pack_total_bytes
        .saturating_sub(m.orig_len);
      self.pack_raw_needle_bytes = self.pack_raw_needle_bytes.saturating_sub(needles);
      self.set_pack_dead_clamped(self.pack_dead_reported_bytes);
    } else {
      self.storage_stats.live_obj_cnt = self.storage_stats.live_obj_cnt.saturating_sub(1);
      self.storage_stats.logical_bytes =
        self.storage_stats.logical_bytes.saturating_sub(m.orig_len);
      self.storage_stats.stored_bytes = self.storage_stats.stored_bytes.saturating_sub(m.stored);
      self.storage_stats.physical_shard_bytes = self
        .storage_stats
        .physical_shard_bytes
        .saturating_sub(m.phys);
    }
  }

  pub(crate) fn record_ordinary_put(
    &mut self,
    prev: Option<EntryMetrics>,
    orig: u64,
    stored: u64,
    phys: u64,
  ) {
    self.subtract_prev_live(prev);
    self.storage_stats.live_obj_cnt = self.storage_stats.live_obj_cnt.saturating_add(1);
    self.storage_stats.logical_bytes = self.storage_stats.logical_bytes.saturating_add(orig);
    self.storage_stats.stored_bytes = self.storage_stats.stored_bytes.saturating_add(stored);
    self.storage_stats.physical_shard_bytes =
      self.storage_stats.physical_shard_bytes.saturating_add(phys);
    self.stats_dirty_ops = self.stats_dirty_ops.saturating_add(1);
  }

  pub(crate) fn record_pack_put(
    &mut self,
    prev: Option<EntryMetrics>,
    pack_bytes: u64,
    needle_bytes: u64,
  ) {
    self.subtract_prev_live(prev);
    self.storage_stats.pack_total_bytes = self
      .storage_stats
      .pack_total_bytes
      .saturating_add(pack_bytes);
    self.pack_raw_needle_bytes = self.pack_raw_needle_bytes.saturating_add(needle_bytes);
    self.storage_stats.pack_live_bytes = self
      .pack_raw_needle_bytes
      .saturating_sub(self.pack_dead_reported_bytes);
    self.stats_dirty_ops = self.stats_dirty_ops.saturating_add(1);
  }

  pub(crate) fn record_entry_delete(&mut self, metrics: EntryMetrics) {
    self.subtract_prev_live(Some(metrics));
    self.stats_dirty_ops = self.stats_dirty_ops.saturating_add(1);
  }

  pub(crate) fn absorb_reclaimed_pack_dead(&mut self, reclaimed_dead: u64) {
    if reclaimed_dead > 0 && self.pack_dead_reported_bytes > 0 {
      self.set_pack_dead_clamped(self.pack_dead_reported_bytes.saturating_sub(reclaimed_dead));
    }
  }

  pub(crate) fn apply_pack_delta(&mut self, total_delta: i64, live_delta: i64) {
    if total_delta >= 0 {
      self.storage_stats.pack_total_bytes = self
        .storage_stats
        .pack_total_bytes
        .saturating_add(total_delta as u64);
    } else {
      self.storage_stats.pack_total_bytes = self
        .storage_stats
        .pack_total_bytes
        .saturating_sub(total_delta.unsigned_abs());
    }
    if live_delta < 0 {
      let dead = live_delta.unsigned_abs();
      self.set_pack_dead_clamped(self.pack_dead_reported_bytes.saturating_add(dead));
    } else if live_delta > 0 {
      let add = live_delta as u64;
      let cancel = add.min(self.pack_dead_reported_bytes);
      self.pack_raw_needle_bytes = self.pack_raw_needle_bytes.saturating_add(add - cancel);
      self.set_pack_dead_clamped(self.pack_dead_reported_bytes - cancel);
    } else {
      self.storage_stats.pack_live_bytes = self
        .pack_raw_needle_bytes
        .saturating_sub(self.pack_dead_reported_bytes);
    }
    self.aux_dirty = true;
  }

  pub(crate) fn apply_blob_ref_delta(&mut self, logical_delta: i64, unique_delta: i64) {
    self.storage_stats.dedup_logical_bytes =
      apply_signed_u64(self.storage_stats.dedup_logical_bytes, logical_delta);
    self.storage_stats.dedup_unique_bytes =
      apply_signed_u64(self.storage_stats.dedup_unique_bytes, unique_delta);
    self.aux_dirty = true;
  }
}

#[inline]
fn apply_signed_u64(base: u64, delta: i64) -> u64 {
  if delta >= 0 {
    base.saturating_add(delta as u64)
  } else {
    base.saturating_sub(delta.unsigned_abs())
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Persists the authoritative storage telemetry checkpoint and monotonic version watermark to `meta_store`.
  pub async fn flush_storage_stats(&self) -> PoolResult<()> {
    let (meta, ckpt) = {
      let st = self.state.borrow();
      (
        st.meta_store.clone(),
        PersistedAuxStats {
          live_obj_cnt: st.storage_stats.live_obj_cnt,
          logical_bytes: st.storage_stats.logical_bytes,
          stored_bytes: st.storage_stats.stored_bytes,
          physical_shard_bytes: st.storage_stats.physical_shard_bytes,
          pack_total_bytes: st.storage_stats.pack_total_bytes,
          pack_raw_needle_bytes: st.pack_raw_needle_bytes,
          pack_dead_reported_bytes: st.pack_dead_reported_bytes,
          dedup_logical_bytes: st.storage_stats.dedup_logical_bytes,
          dedup_unique_bytes: st.storage_stats.dedup_unique_bytes,
          max_ver_watermark: st.next_ver.saturating_sub(1),
        },
      )
    };
    let key = stats_aux_key()?;
    meta
      .put(
        &key,
        &ckpt.encode(),
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    let mut st = self.state.borrow_mut();
    st.aux_dirty = false;
    st.stats_dirty_ops = 0;
    Ok(())
  }

  pub(crate) async fn flush_aux_if_dirty(&self) -> PoolResult<()> {
    let should_flush = {
      let st = self.state.borrow();
      st.aux_dirty || st.stats_dirty_ops >= STATS_FLUSH_BATCH_OPS
    };
    if should_flush {
      self.flush_storage_stats().await?;
    }
    Ok(())
  }

  pub(crate) async fn recover_open_state(&self, advance_node_epoch: bool) -> PoolResult<()> {
    self.load_storage_stats_checkpoint().await?;
    if !advance_node_epoch {
      return Ok(());
    }
    let meta = self.state.borrow().meta_store.clone();
    let epoch_key = ObjKey::parse(VER_EPOCH_KEY)?;
    for _ in 0..64 {
      let (next_epoch, cond) = match meta.get(&epoch_key).await {
        Ok(obj) => {
          let raw: [u8; 8] = obj.data.as_slice().try_into().map_err(|_| {
            PoolErr::Obj(ObjErr::Corrupt {
              expected: 8,
              actual: obj.data.len() as u32,
            })
          })?;
          let cur = u64::from_le_bytes(raw);
          (
            cur.saturating_add(1),
            PutCond::if_version(obj.meta.version).with_codec(CodecKind::Raw),
          )
        }
        Err(ObjErr::NotFound) => (1, PutCond::if_absent().with_codec(CodecKind::Raw)),
        Err(err) => return Err(err.into()),
      };
      match meta.put(&epoch_key, &next_epoch.to_le_bytes(), cond).await {
        Ok(meta_obj) => {
          let floor = next_epoch
            .saturating_mul(RESTART_VER_STRIDE)
            .saturating_add(1)
            .max(meta_obj.version.saturating_add(1));
          let mut st = self.state.borrow_mut();
          st.next_ver = st.next_ver.max(floor);
          return Ok(());
        }
        Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Err(PoolErr::Obj(ObjErr::Backend("ver epoch cas limit".into())))
  }

  /// Recovers storage telemetry and monotonic version watermark in `O(1)` from `stats_aux_key()`.
  pub(crate) async fn load_storage_stats_checkpoint(&self) -> PoolResult<()> {
    let meta = self.state.borrow().meta_store.clone();
    let aux_key = stats_aux_key()?;
    let ckpt = match meta.get(&aux_key).await {
      Ok(obj) => PersistedAuxStats::decode(&obj.data)?,
      Err(ObjErr::NotFound) => PersistedAuxStats::default(),
      Err(err) => return Err(err.into()),
    };

    let mut st = self.state.borrow_mut();
    if ckpt.max_ver_watermark > 0 {
      st.next_ver = st
        .next_ver
        .max(ckpt.max_ver_watermark.saturating_add(RESTART_VER_STRIDE));
    }
    st.pack_raw_needle_bytes = ckpt.pack_raw_needle_bytes;
    st.pack_dead_reported_bytes = ckpt
      .pack_dead_reported_bytes
      .min(ckpt.pack_raw_needle_bytes);
    st.storage_stats.live_obj_cnt = ckpt.live_obj_cnt;
    st.storage_stats.logical_bytes = ckpt.logical_bytes;
    st.storage_stats.stored_bytes = ckpt.stored_bytes;
    st.storage_stats.physical_shard_bytes = ckpt.physical_shard_bytes;
    st.storage_stats.pack_total_bytes = ckpt.pack_total_bytes;
    st.storage_stats.pack_live_bytes = ckpt
      .pack_raw_needle_bytes
      .saturating_sub(st.pack_dead_reported_bytes);
    st.storage_stats.dedup_logical_bytes = ckpt.dedup_logical_bytes;
    st.storage_stats.dedup_unique_bytes = ckpt.dedup_unique_bytes;
    st.aux_dirty = false;
    st.stats_dirty_ops = 0;
    Ok(())
  }

  /// Offline paginated, rate-limited storage telemetry reconciliation across `sys/pool/obj/`.
  pub async fn reconcile_storage_stats_paged(
    &self,
    page_limit: usize,
    page_pause: Duration,
  ) -> PoolResult<PoolStorageStats> {
    let meta = self.state.borrow().meta_store.clone();
    let limit = page_limit.clamp(1, 256);
    let mut cursor = None;
    let mut live_obj_cnt = 0_u64;
    let mut logical_bytes = 0_u64;
    let mut stored_bytes = 0_u64;
    let mut physical_shard_bytes = 0_u64;
    let mut pack_total_bytes = 0_u64;
    let mut pack_raw_needle_bytes = 0_u64;
    let mut max_ver = 0_u64;

    loop {
      let page = meta
        .list_page(&ListPageReq {
          prefix: OBJ_ENTRY_PREFIX.into(),
          start_after: cursor,
          limit,
        })
        .await?;
      for chunk in page.item_li.chunks(RECONCILE_META_BATCH) {
        let fetched = join_all_concurrent(chunk.iter().map(|item| {
          let meta_ref = &meta;
          async move { meta_ref.get(&item.key).await }
        }))
        .await;
        for res in fetched {
          let obj = match res {
            Ok(obj) => obj,
            Err(ObjErr::NotFound) => continue,
            Err(err) => return Err(err.into()),
          };
          let entry = PersistedObjEntry::decode(&obj.data)?;
          max_ver = max_ver.max(entry.loc.version);
          if entry.kind != EntryKind::Live {
            continue;
          }
          if let Some(needle_bytes) = entry.pack_needle_bytes {
            pack_total_bytes = pack_total_bytes.saturating_add(entry.loc.orig_len);
            pack_raw_needle_bytes = pack_raw_needle_bytes.saturating_add(needle_bytes);
          } else {
            let inline_len = entry.inline_data.as_deref().map(<[u8]>::len);
            let (stored, phys) =
              entry_storage_metrics(entry.loc.profile, &entry.chunks, inline_len);
            live_obj_cnt = live_obj_cnt.saturating_add(1);
            logical_bytes = logical_bytes.saturating_add(entry.loc.orig_len);
            stored_bytes = stored_bytes.saturating_add(stored);
            physical_shard_bytes = physical_shard_bytes.saturating_add(phys);
          }
        }
      }
      if !page.truncated {
        break;
      }
      cursor = page.next_cursor;
      if cursor.is_none() {
        break;
      }
      if !page_pause.is_zero() {
        sleep(page_pause).await;
      }
    }

    let reconciled = {
      let mut st = self.state.borrow_mut();
      st.next_ver = st.next_ver.max(max_ver.saturating_add(1));
      st.pack_raw_needle_bytes = pack_raw_needle_bytes;
      st.pack_dead_reported_bytes = st.pack_dead_reported_bytes.min(pack_raw_needle_bytes);
      st.storage_stats.live_obj_cnt = live_obj_cnt;
      st.storage_stats.logical_bytes = logical_bytes;
      st.storage_stats.stored_bytes = stored_bytes;
      st.storage_stats.physical_shard_bytes = physical_shard_bytes;
      st.storage_stats.pack_total_bytes = pack_total_bytes;
      st.storage_stats.pack_live_bytes =
        pack_raw_needle_bytes.saturating_sub(st.pack_dead_reported_bytes);
      st.storage_stats
    };
    self.flush_storage_stats().await?;
    Ok(reconciled)
  }
}
