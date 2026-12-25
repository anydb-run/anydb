//! Persistent storage telemetry accounting, catalog rebuild on open, and per-key metadata gates.

use std::{
  cell::RefCell,
  collections::VecDeque,
  future::poll_fn,
  rc::Rc,
  task::{Poll, Waker},
};

use anydb_spi_obj::{CodecKind, ListPageReq, ObjErr, ObjStore, PutCond};
use ihash::HashMap;

use crate::{
  catalog::{EntryKind, OBJ_ENTRY_PREFIX, PersistedAuxStats, PersistedObjEntry, stats_aux_key},
  cluster::{ClusterState, PoolCluster},
  error::PoolResult,
  hedged::join_all_concurrent,
  types::entry_storage_metrics,
};

const REBUILD_META_BATCH: usize = 32;

struct KeyGate {
  locked: bool,
  waiters: VecDeque<Waker>,
}

type KeyLockMap = Rc<RefCell<HashMap<Box<str>, KeyGate>>>;

/// Single-core per-key async lock serializing metadata CAS + tombstone cleanup on the same key.
#[derive(Clone, Default)]
pub(crate) struct KeyLock {
  map: KeyLockMap,
}

pub(crate) struct KeyLockGuard {
  key: Box<str>,
  map: KeyLockMap,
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
    let mut map = self.map.borrow_mut();
    if let Some(gate) = map.get_mut(self.key.as_ref()) {
      gate.locked = false;
      while let Some(waker) = gate.waiters.pop_front() {
        waker.wake();
      }
      map.remove(self.key.as_ref());
    }
  }
}

impl KeyLock {
  pub(crate) async fn acquire(&self, key: &str) -> KeyLockGuard {
    let owned_key: Box<str> = key.into();
    let map = Rc::clone(&self.map);
    poll_fn(|cx| {
      let mut guard = map.borrow_mut();
      let gate = guard.entry(owned_key.clone()).or_insert_with(|| KeyGate {
        locked: false,
        waiters: VecDeque::new(),
      });
      if !gate.locked {
        gate.locked = true;
        return Poll::Ready(KeyLockGuard {
          key: owned_key.clone(),
          map: Rc::clone(&map),
        });
      }
      if !gate.waiters.iter().any(|w| w.will_wake(cx.waker())) {
        gate.waiters.push_back(cx.waker().clone());
      }
      Poll::Pending
    })
    .await
  }
}

impl<B, M> ClusterState<B, M> {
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
      self.pack_dead_reported_bytes = self
        .pack_dead_reported_bytes
        .min(self.pack_raw_needle_bytes);
      self.storage_stats.pack_live_bytes = self
        .pack_raw_needle_bytes
        .saturating_sub(self.pack_dead_reported_bytes);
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
  }

  pub(crate) fn record_entry_delete(&mut self, metrics: EntryMetrics) {
    self.subtract_prev_live(Some(metrics));
  }

  pub(crate) fn absorb_reclaimed_pack_dead(&mut self, reclaimed_dead: u64) {
    if reclaimed_dead > 0 && self.pack_dead_reported_bytes > 0 {
      self.pack_dead_reported_bytes = self
        .pack_dead_reported_bytes
        .saturating_sub(reclaimed_dead)
        .min(self.pack_raw_needle_bytes);
      self.aux_dirty = true;
    }
    self.storage_stats.pack_live_bytes = self
      .pack_raw_needle_bytes
      .saturating_sub(self.pack_dead_reported_bytes);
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
      self.pack_dead_reported_bytes = self
        .pack_dead_reported_bytes
        .saturating_add(dead)
        .min(self.pack_raw_needle_bytes);
    } else if live_delta > 0 {
      let add = live_delta as u64;
      let cancel = add.min(self.pack_dead_reported_bytes);
      self.pack_dead_reported_bytes -= cancel;
      self.pack_raw_needle_bytes = self.pack_raw_needle_bytes.saturating_add(add - cancel);
    }
    self.storage_stats.pack_live_bytes = self
      .pack_raw_needle_bytes
      .saturating_sub(self.pack_dead_reported_bytes);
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
  /// Persists any pending pack dead-byte or deduplication reference counter deltas to `meta_store`.
  pub async fn flush_storage_stats(&self) -> PoolResult<()> {
    let (meta, aux) = {
      let st = self.state.borrow();
      (
        st.meta_store.clone(),
        PersistedAuxStats {
          pack_dead_reported_bytes: st.pack_dead_reported_bytes,
          dedup_logical_bytes: st.storage_stats.dedup_logical_bytes,
          dedup_unique_bytes: st.storage_stats.dedup_unique_bytes,
        },
      )
    };
    let key = stats_aux_key()?;
    meta
      .put(
        &key,
        &aux.encode(),
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    self.state.borrow_mut().aux_dirty = false;
    Ok(())
  }

  pub(crate) async fn flush_aux_if_dirty(&self) -> PoolResult<()> {
    if self.state.borrow().aux_dirty {
      self.flush_storage_stats().await?;
    }
    Ok(())
  }

  pub(crate) async fn rebuild_storage_stats(&self) -> PoolResult<()> {
    let meta = self.state.borrow().meta_store.clone();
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
          limit: 256,
        })
        .await?;
      for chunk in page.item_li.chunks(REBUILD_META_BATCH) {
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
            let (stored, phys) = entry_storage_metrics(entry.loc.profile, &entry.chunks, inline_len);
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
    }

    let aux_key = stats_aux_key()?;
    let aux = match meta.get(&aux_key).await {
      Ok(obj) => PersistedAuxStats::decode(&obj.data)?,
      Err(ObjErr::NotFound) => PersistedAuxStats::default(),
      Err(err) => return Err(err.into()),
    };

    let mut st = self.state.borrow_mut();
    st.next_ver = st.next_ver.max(max_ver.saturating_add(1));
    st.pack_raw_needle_bytes = pack_raw_needle_bytes;
    st.pack_dead_reported_bytes = aux.pack_dead_reported_bytes.min(pack_raw_needle_bytes);
    st.storage_stats.live_obj_cnt = live_obj_cnt;
    st.storage_stats.logical_bytes = logical_bytes;
    st.storage_stats.stored_bytes = stored_bytes;
    st.storage_stats.physical_shard_bytes = physical_shard_bytes;
    st.storage_stats.pack_total_bytes = pack_total_bytes;
    st.storage_stats.pack_live_bytes =
      pack_raw_needle_bytes.saturating_sub(st.pack_dead_reported_bytes);
    st.storage_stats.dedup_logical_bytes = aux.dedup_logical_bytes;
    st.storage_stats.dedup_unique_bytes = aux.dedup_unique_bytes;
    st.aux_dirty = false;
    Ok(())
  }
}
