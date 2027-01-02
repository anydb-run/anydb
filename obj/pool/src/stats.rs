//! Persistent storage telemetry checkpointing, offline paged reconciliation, and per-key metadata gates.

use std::{rc::Rc, time::Duration};

use anydb_spi_obj::{CodecKind, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec};
use hio_ctrl::cas_backoff_wait;
use hio_exec::{join_wave, sleep};

use crate::{
  catalog::{
    EntryKind, OBJ_ENTRY_PREFIX, OBJ_HEAD_LEN, PersistedAuxStats, PersistedObjEntry,
    PersistedObjEntryHead, stats_aux_key,
  },
  cluster::{ClusterState, PoolCluster},
  error::{PoolErr, PoolResult},
  types::{PoolStorageStats, entry_storage_metrics},
};

const RECONCILE_META_BATCH: usize = 32;
const VER_EPOCH_KEY: &str = "sys/pool/ver/epoch";
const VER_EPOCH_LOCK_KEY: &str = "__sys_ver_epoch__";
const STATS_FLUSH_LOCK_KEY: &str = "__sys_stats_flush__";
const CAS_RETRY_MAX: u32 = 64;
const UNRESOLVED_PREPARE_RETRY_MAX: u32 = 16;

async fn cas_retry_pause(attempt: u32) -> PoolResult<()> {
  cas_backoff_wait(attempt, None)
    .await
    .map_err(|_| PoolErr::Obj(ObjErr::Backend("cas backoff interrupted".into())))
}

pub(crate) const VER_SEQ_BITS: u32 = 32;
pub(crate) const VER_SEQ_MASK: u64 = (1_u64 << VER_SEQ_BITS) - 1;
pub(crate) const VER_SEQ_MAX: u64 = VER_SEQ_MASK;
pub(crate) const VER_EPOCH_MAX: u64 = u64::MAX >> VER_SEQ_BITS;

#[inline]
pub(crate) const fn encode_version(epoch: u64, seq: u64) -> u64 {
  (epoch << VER_SEQ_BITS) | (seq & VER_SEQ_MASK)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StatsDelta {
  pub(crate) live_obj_cnt: i128,
  pub(crate) logical_bytes: i128,
  pub(crate) stored_bytes: i128,
  pub(crate) physical_shard_bytes: i128,
  pub(crate) pack_total_bytes: i128,
  pub(crate) pack_raw_needle_bytes: i128,
  pub(crate) pack_dead_reported_bytes: i128,
  pub(crate) dedup_logical_bytes: i128,
  pub(crate) dedup_unique_bytes: i128,
}

impl StatsDelta {
  fn is_zero(&self) -> bool {
    *self == Self::default()
  }

  fn sub_assign(&mut self, rhs: Self) {
    self.live_obj_cnt -= rhs.live_obj_cnt;
    self.logical_bytes -= rhs.logical_bytes;
    self.stored_bytes -= rhs.stored_bytes;
    self.physical_shard_bytes -= rhs.physical_shard_bytes;
    self.pack_total_bytes -= rhs.pack_total_bytes;
    self.pack_raw_needle_bytes -= rhs.pack_raw_needle_bytes;
    self.pack_dead_reported_bytes -= rhs.pack_dead_reported_bytes;
    self.dedup_logical_bytes -= rhs.dedup_logical_bytes;
    self.dedup_unique_bytes -= rhs.dedup_unique_bytes;
  }
}

#[inline]
fn apply_delta_i128(base: u64, delta: i128) -> u64 {
  let sum = i128::from(base).saturating_add(delta);
  if sum <= 0 {
    0
  } else if sum >= i128::from(u64::MAX) {
    u64::MAX
  } else {
    sum as u64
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

impl<B, M> ClusterState<B, M> {
  fn set_pack_dead_clamped(&mut self, next_dead: u64) {
    let prev_dead = self.pack_dead_reported_bytes;
    let clamped = next_dead.min(self.pack_raw_needle_bytes);
    if clamped != prev_dead {
      self.pack_dead_reported_bytes = clamped;
      self.stats_delta.pack_dead_reported_bytes += i128::from(clamped) - i128::from(prev_dead);
      self.aux_dirty = true;
    }
    self.storage_stats.pack_live_bytes = self
      .pack_raw_needle_bytes
      .saturating_sub(self.pack_dead_reported_bytes);
  }

  fn subtract_prev_live(&mut self, prev: Option<EntryMetrics>, reclaimed_pack_dead: u64) {
    let Some(m) = prev else {
      return;
    };
    if let Some(needles) = m.pack_needle_bytes {
      self.storage_stats.pack_total_bytes = self
        .storage_stats
        .pack_total_bytes
        .saturating_sub(m.orig_len);
      self.pack_raw_needle_bytes = self.pack_raw_needle_bytes.saturating_sub(needles);
      self.stats_delta.pack_total_bytes -= i128::from(m.orig_len);
      self.stats_delta.pack_raw_needle_bytes -= i128::from(needles);
      // Subtract reclaimed dead bytes before clamping to remaining raw needle bytes
      // so dead bytes from other active pack volumes are preserved.
      let next_dead = self
        .pack_dead_reported_bytes
        .saturating_sub(reclaimed_pack_dead);
      self.set_pack_dead_clamped(next_dead);
    } else {
      self.storage_stats.live_obj_cnt = self.storage_stats.live_obj_cnt.saturating_sub(1);
      self.storage_stats.logical_bytes =
        self.storage_stats.logical_bytes.saturating_sub(m.orig_len);
      self.storage_stats.stored_bytes = self.storage_stats.stored_bytes.saturating_sub(m.stored);
      self.storage_stats.physical_shard_bytes = self
        .storage_stats
        .physical_shard_bytes
        .saturating_sub(m.phys);
      self.stats_delta.live_obj_cnt -= 1;
      self.stats_delta.logical_bytes -= i128::from(m.orig_len);
      self.stats_delta.stored_bytes -= i128::from(m.stored);
      self.stats_delta.physical_shard_bytes -= i128::from(m.phys);
    }
  }

  pub(crate) fn record_ordinary_put(
    &mut self,
    prev: Option<EntryMetrics>,
    orig: u64,
    stored: u64,
    phys: u64,
  ) {
    self.subtract_prev_live(prev, 0);
    self.storage_stats.live_obj_cnt = self.storage_stats.live_obj_cnt.saturating_add(1);
    self.storage_stats.logical_bytes = self.storage_stats.logical_bytes.saturating_add(orig);
    self.storage_stats.stored_bytes = self.storage_stats.stored_bytes.saturating_add(stored);
    self.storage_stats.physical_shard_bytes =
      self.storage_stats.physical_shard_bytes.saturating_add(phys);
    self.stats_delta.live_obj_cnt += 1;
    self.stats_delta.logical_bytes += i128::from(orig);
    self.stats_delta.stored_bytes += i128::from(stored);
    self.stats_delta.physical_shard_bytes += i128::from(phys);
    self.stats_dirty_ops = self.stats_dirty_ops.saturating_add(1);
  }

  pub(crate) fn record_pack_put(
    &mut self,
    prev: Option<EntryMetrics>,
    pack_bytes: u64,
    needle_bytes: u64,
  ) {
    self.subtract_prev_live(prev, 0);
    self.storage_stats.pack_total_bytes = self
      .storage_stats
      .pack_total_bytes
      .saturating_add(pack_bytes);
    self.pack_raw_needle_bytes = self.pack_raw_needle_bytes.saturating_add(needle_bytes);
    self.storage_stats.pack_live_bytes = self
      .pack_raw_needle_bytes
      .saturating_sub(self.pack_dead_reported_bytes);
    self.stats_delta.pack_total_bytes += i128::from(pack_bytes);
    self.stats_delta.pack_raw_needle_bytes += i128::from(needle_bytes);
    self.stats_dirty_ops = self.stats_dirty_ops.saturating_add(1);
  }

  pub(crate) fn record_entry_delete(&mut self, metrics: EntryMetrics, reclaimed_pack_dead: u64) {
    self.subtract_prev_live(Some(metrics), reclaimed_pack_dead);
    self.stats_dirty_ops = self.stats_dirty_ops.saturating_add(1);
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
    self.stats_delta.pack_total_bytes += i128::from(total_delta);
    if live_delta < 0 {
      let dead = live_delta.unsigned_abs();
      self.set_pack_dead_clamped(self.pack_dead_reported_bytes.saturating_add(dead));
    } else if live_delta > 0 {
      let add = live_delta as u64;
      let cancel = add.min(self.pack_dead_reported_bytes);
      let raw_inc = add - cancel;
      self.pack_raw_needle_bytes = self.pack_raw_needle_bytes.saturating_add(raw_inc);
      self.stats_delta.pack_raw_needle_bytes += i128::from(raw_inc);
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
    self.stats_delta.dedup_logical_bytes += i128::from(logical_delta);
    self.stats_delta.dedup_unique_bytes += i128::from(unique_delta);
    self.aux_dirty = true;
  }

  pub(crate) fn apply_merged_snapshot(&mut self, merged: PersistedAuxStats, rem: StatsDelta) {
    self.pack_raw_needle_bytes =
      apply_delta_i128(merged.pack_raw_needle_bytes, rem.pack_raw_needle_bytes);
    self.pack_dead_reported_bytes = apply_delta_i128(
      merged.pack_dead_reported_bytes,
      rem.pack_dead_reported_bytes,
    )
    .min(self.pack_raw_needle_bytes);
    self.storage_stats.live_obj_cnt = apply_delta_i128(merged.live_obj_cnt, rem.live_obj_cnt);
    self.storage_stats.logical_bytes = apply_delta_i128(merged.logical_bytes, rem.logical_bytes);
    self.storage_stats.stored_bytes = apply_delta_i128(merged.stored_bytes, rem.stored_bytes);
    self.storage_stats.physical_shard_bytes =
      apply_delta_i128(merged.physical_shard_bytes, rem.physical_shard_bytes);
    self.storage_stats.pack_total_bytes =
      apply_delta_i128(merged.pack_total_bytes, rem.pack_total_bytes);
    self.storage_stats.pack_live_bytes = self
      .pack_raw_needle_bytes
      .saturating_sub(self.pack_dead_reported_bytes);
    self.storage_stats.dedup_logical_bytes =
      apply_delta_i128(merged.dedup_logical_bytes, rem.dedup_logical_bytes);
    self.storage_stats.dedup_unique_bytes =
      apply_delta_i128(merged.dedup_unique_bytes, rem.dedup_unique_bytes);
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

async fn load_entry_head<M: ObjStore>(
  meta: &M,
  key: &ObjKey,
  size_byte: u64,
) -> PoolResult<Option<PersistedObjEntryHead>> {
  if size_byte >= OBJ_HEAD_LEN as u64 {
    let range = RangeSpec {
      off: 0,
      len: OBJ_HEAD_LEN as u32,
    };
    if let Ok(prefix) = meta.range_read(key, range).await
      && let Some(head) = PersistedObjEntryHead::decode_inline_prefix(&prefix)?
    {
      return Ok(Some(head));
    }
  }
  match meta.get(key).await {
    Ok(obj) => Ok(Some(PersistedObjEntryHead::from_entry(
      &PersistedObjEntry::decode(&obj.data)?,
    ))),
    Err(ObjErr::NotFound) => Ok(None),
    Err(err) => Err(err.into()),
  }
}

impl<B, M> PoolCluster<B, M> {
  /// Returns the high-bit version epoch currently leased by this cluster instance.
  #[must_use]
  pub fn ver_epoch(&self) -> u64 {
    self.state.borrow().node_epoch
  }

  /// Advances the local monotonic sequence within the current epoch at least to `min_seq`.
  pub fn advance_ver_seq(&self, min_seq: u64) {
    let mut st = self.state.borrow_mut();
    st.local_seq = st.local_seq.max(min_seq);
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  fn try_allocate_ver_fast(st: &mut ClusterState<B, M>, min_prev_ver: u64) -> Option<u64> {
    let prev_epoch = min_prev_ver >> VER_SEQ_BITS;
    let prev_seq = min_prev_ver & VER_SEQ_MASK;
    if st.node_epoch > prev_epoch && st.local_seq <= VER_SEQ_MAX {
      let seq = st.local_seq;
      st.local_seq = seq.saturating_add(1);
      let ver = encode_version(st.node_epoch, seq);
      st.max_allocated_ver = st.max_allocated_ver.max(ver);
      return Some(ver);
    }
    if st.node_epoch == prev_epoch {
      let seq = st.local_seq.max(prev_seq.saturating_add(1));
      if seq <= VER_SEQ_MAX {
        st.local_seq = seq.saturating_add(1);
        let ver = encode_version(st.node_epoch, seq);
        st.max_allocated_ver = st.max_allocated_ver.max(ver);
        return Some(ver);
      }
    }
    None
  }

  pub(crate) async fn allocate_version(&self, min_prev_ver: u64) -> PoolResult<u64> {
    if let Some(ver) = Self::try_allocate_ver_fast(&mut self.state.borrow_mut(), min_prev_ver) {
      return Ok(ver);
    }
    let key_locks = self.state.borrow().key_locks.clone();
    let epoch_slot = key_locks.slot(Rc::<str>::from(VER_EPOCH_LOCK_KEY));
    let _epoch_guard = epoch_slot.lock().await;
    if let Some(ver) = Self::try_allocate_ver_fast(&mut self.state.borrow_mut(), min_prev_ver) {
      return Ok(ver);
    }
    let min_epoch = {
      let st = self.state.borrow();
      let prev_epoch = min_prev_ver >> VER_SEQ_BITS;
      if st.node_epoch < prev_epoch {
        prev_epoch.saturating_add(1)
      } else {
        st.node_epoch.max(prev_epoch).saturating_add(1)
      }
    };
    self.claim_next_node_epoch(min_epoch).await?;
    let mut st = self.state.borrow_mut();
    Self::try_allocate_ver_fast(&mut st, min_prev_ver)
      .ok_or_else(|| PoolErr::Obj(ObjErr::Backend("ver epoch exhausted".into())))
  }

  /// Merges local storage telemetry deltas and monotonic version watermark via CAS on `meta_store`.
  pub async fn flush_storage_stats(&self) -> PoolResult<()> {
    let key_locks = self.state.borrow().key_locks.clone();
    let flush_slot = key_locks.slot(Rc::<str>::from(STATS_FLUSH_LOCK_KEY));
    let _flush_guard = flush_slot.lock().await;
    self.flush_storage_stats_locked().await
  }

  async fn flush_storage_stats_locked(&self) -> PoolResult<()> {
    let meta = self.state.borrow().meta_store.clone();
    let key = stats_aux_key()?;
    let (snap_delta, snap_dirty_ops, snap_max_ver) = {
      let st = self.state.borrow();
      (st.stats_delta, st.stats_dirty_ops, st.max_allocated_ver)
    };
    for attempt in 0..CAS_RETRY_MAX {
      let (persisted, cond, found) = match meta.get(&key).await {
        Ok(obj) => (
          PersistedAuxStats::decode(&obj.data)?,
          PutCond::if_version(obj.meta.version).with_codec(CodecKind::Raw),
          true,
        ),
        Err(ObjErr::NotFound) => (
          PersistedAuxStats::default(),
          PutCond::if_absent().with_codec(CodecKind::Raw),
          false,
        ),
        Err(err) => return Err(err.into()),
      };
      if found && snap_delta.is_zero() && snap_max_ver <= persisted.max_ver_watermark {
        let mut st = self.state.borrow_mut();
        st.stats_dirty_ops = st.stats_dirty_ops.saturating_sub(snap_dirty_ops);
        if st.stats_delta.is_zero() {
          st.aux_dirty = false;
        }
        return Ok(());
      }
      let mut merged = persisted;
      merged.live_obj_cnt = apply_delta_i128(merged.live_obj_cnt, snap_delta.live_obj_cnt);
      merged.logical_bytes = apply_delta_i128(merged.logical_bytes, snap_delta.logical_bytes);
      merged.stored_bytes = apply_delta_i128(merged.stored_bytes, snap_delta.stored_bytes);
      merged.physical_shard_bytes =
        apply_delta_i128(merged.physical_shard_bytes, snap_delta.physical_shard_bytes);
      merged.pack_total_bytes =
        apply_delta_i128(merged.pack_total_bytes, snap_delta.pack_total_bytes);
      merged.pack_raw_needle_bytes = apply_delta_i128(
        merged.pack_raw_needle_bytes,
        snap_delta.pack_raw_needle_bytes,
      );
      merged.pack_dead_reported_bytes = apply_delta_i128(
        merged.pack_dead_reported_bytes,
        snap_delta.pack_dead_reported_bytes,
      )
      .min(merged.pack_raw_needle_bytes);
      merged.dedup_logical_bytes =
        apply_delta_i128(merged.dedup_logical_bytes, snap_delta.dedup_logical_bytes);
      merged.dedup_unique_bytes =
        apply_delta_i128(merged.dedup_unique_bytes, snap_delta.dedup_unique_bytes);
      merged.max_ver_watermark = merged.max_ver_watermark.max(snap_max_ver);

      match meta.put(&key, &merged.encode()?, cond).await {
        Ok(_) => {
          let mut st = self.state.borrow_mut();
          st.stats_delta.sub_assign(snap_delta);
          st.stats_dirty_ops = st.stats_dirty_ops.saturating_sub(snap_dirty_ops);
          let rem = st.stats_delta;
          st.aux_dirty = !rem.is_zero();
          st.apply_merged_snapshot(merged, rem);
          return Ok(());
        }
        Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => {
          cas_retry_pause(attempt).await?;
          continue;
        }
        Err(err) => return Err(err.into()),
      }
    }
    Err(PoolErr::Obj(ObjErr::Backend("stats aux cas limit".into())))
  }

  pub(crate) async fn flush_aux_if_dirty(&self) -> PoolResult<()> {
    let should_flush = {
      let st = self.state.borrow();
      st.aux_dirty || st.stats_dirty_ops > 0
    };
    if should_flush {
      self.flush_storage_stats().await?;
    }
    Ok(())
  }

  async fn claim_next_node_epoch(&self, min_epoch: u64) -> PoolResult<u64> {
    if min_epoch > VER_EPOCH_MAX {
      return Err(PoolErr::Obj(ObjErr::Backend("ver epoch exhausted".into())));
    }
    let meta = self.state.borrow().meta_store.clone();
    let epoch_key = ObjKey::parse(VER_EPOCH_KEY)?;
    let mut unresolved_retries = 0_u32;
    for attempt in 0..CAS_RETRY_MAX {
      let (next_epoch, cond) = match meta.get(&epoch_key).await {
        Ok(obj) => {
          let raw: [u8; 8] = obj.data.as_slice().try_into().map_err(|_| {
            PoolErr::Obj(ObjErr::Corrupt {
              expected: 8,
              actual: obj.data.len() as u32,
            })
          })?;
          let cur = u64::from_le_bytes(raw);
          let candidate = cur.saturating_add(1).max(min_epoch);
          if candidate > VER_EPOCH_MAX {
            return Err(PoolErr::Obj(ObjErr::Backend("ver epoch exhausted".into())));
          }
          (
            candidate,
            PutCond::if_version(obj.meta.version).with_codec(CodecKind::Raw),
          )
        }
        Err(ObjErr::NotFound) => (min_epoch, PutCond::if_absent().with_codec(CodecKind::Raw)),
        Err(ObjErr::UnresolvedPrepare(_))
          if attempt + 1 < CAS_RETRY_MAX && unresolved_retries < UNRESOLVED_PREPARE_RETRY_MAX =>
        {
          unresolved_retries = unresolved_retries.saturating_add(1);
          cas_retry_pause(attempt).await?;
          continue;
        }
        Err(err) => return Err(err.into()),
      };
      match meta.put(&epoch_key, &next_epoch.to_le_bytes(), cond).await {
        Ok(_) => {
          let mut st = self.state.borrow_mut();
          st.node_epoch = next_epoch;
          st.local_seq = 1;
          return Ok(next_epoch);
        }
        Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => {
          cas_retry_pause(attempt).await?;
          continue;
        }
        Err(ObjErr::UnresolvedPrepare(_))
          if attempt + 1 < CAS_RETRY_MAX && unresolved_retries < UNRESOLVED_PREPARE_RETRY_MAX =>
        {
          unresolved_retries = unresolved_retries.saturating_add(1);
          cas_retry_pause(attempt).await?;
          continue;
        }
        Err(err) => return Err(err.into()),
      }
    }
    Err(PoolErr::Obj(ObjErr::Backend("ver epoch cas limit".into())))
  }

  pub(crate) async fn recover_open_state(&self) -> PoolResult<()> {
    let ckpt_max_ver = self.load_storage_stats_checkpoint().await?;
    let min_epoch = if ckpt_max_ver > 0 {
      (ckpt_max_ver >> VER_SEQ_BITS).saturating_add(1)
    } else {
      0
    };
    let key_locks = self.state.borrow().key_locks.clone();
    let epoch_slot = key_locks.slot(Rc::<str>::from(VER_EPOCH_LOCK_KEY));
    let _epoch_guard = epoch_slot.lock().await;
    self.claim_next_node_epoch(min_epoch).await?;
    let _ = self.load_persisted_repair_queue().await?;
    Ok(())
  }

  /// Recovers storage telemetry in `O(1)` from `stats_aux_key()`.
  pub(crate) async fn load_storage_stats_checkpoint(&self) -> PoolResult<u64> {
    let meta = self.state.borrow().meta_store.clone();
    let aux_key = stats_aux_key()?;
    let ckpt = match meta.get(&aux_key).await {
      Ok(obj) => PersistedAuxStats::decode(&obj.data)?,
      Err(ObjErr::NotFound) => PersistedAuxStats::default(),
      Err(err) => return Err(err.into()),
    };

    let mut st = self.state.borrow_mut();
    st.max_allocated_ver = st.max_allocated_ver.max(ckpt.max_ver_watermark);
    st.stats_delta = StatsDelta::default();
    st.apply_merged_snapshot(ckpt, StatsDelta::default());
    st.aux_dirty = false;
    st.stats_dirty_ops = 0;
    Ok(ckpt.max_ver_watermark)
  }

  /// Offline paginated, rate-limited storage telemetry reconciliation across `sys/pool/obj/`.
  pub async fn reconcile_storage_stats_paged(
    &self,
    page_limit: usize,
    page_pause: Duration,
  ) -> PoolResult<PoolStorageStats> {
    let (meta, key_locks) = {
      let st = self.state.borrow();
      (st.meta_store.clone(), st.key_locks.clone())
    };
    let flush_slot = key_locks.slot(Rc::<str>::from(STATS_FLUSH_LOCK_KEY));
    let _flush_guard = flush_slot.lock().await;
    // Persist pre-scan deltas first so scan-window deltas remain isolated in `st.stats_delta`.
    self.flush_storage_stats_locked().await?;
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
      let fetched = join_wave(
        page.item_li.iter().map(|item| {
          let meta_ref = &meta;
          async move {
            let head = load_entry_head(meta_ref, &item.key, item.size_byte).await;
            (item.key.clone(), head)
          }
        }),
        RECONCILE_META_BATCH,
      )
      .await;
      for (entry_key, res) in fetched {
        let Some(head) = res? else {
          continue;
        };
        max_ver = max_ver.max(head.version);
        if head.kind != EntryKind::Live {
          continue;
        }
        if head.pack_needle_bytes.is_some() {
          let pack_key = ObjKey::parse(&entry_key.as_str()[OBJ_ENTRY_PREFIX.len()..])?;
          let real_needles = self.packed_index_needle_bytes(&pack_key).await?;
          pack_total_bytes = pack_total_bytes.saturating_add(head.orig_len);
          pack_raw_needle_bytes = pack_raw_needle_bytes.saturating_add(real_needles);
        } else {
          live_obj_cnt = live_obj_cnt.saturating_add(1);
          logical_bytes = logical_bytes.saturating_add(head.orig_len);
          stored_bytes = stored_bytes.saturating_add(head.stored_bytes);
          physical_shard_bytes = physical_shard_bytes.saturating_add(head.phys_bytes);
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

    let (snap_delta, snap_dirty_ops, snap_max_ver, reported_dead) = {
      let mut st = self.state.borrow_mut();
      if (max_ver >> VER_SEQ_BITS) == st.node_epoch {
        st.local_seq = st.local_seq.max((max_ver & VER_SEQ_MASK).saturating_add(1));
      }
      st.max_allocated_ver = st.max_allocated_ver.max(max_ver);
      (
        st.stats_delta,
        st.stats_dirty_ops,
        st.max_allocated_ver,
        st.pack_dead_reported_bytes,
      )
    };
    let key = stats_aux_key()?;
    for attempt in 0..CAS_RETRY_MAX {
      let (persisted, cond) = match meta.get(&key).await {
        Ok(obj) => (
          PersistedAuxStats::decode(&obj.data)?,
          PutCond::if_version(obj.meta.version).with_codec(CodecKind::Raw),
        ),
        Err(ObjErr::NotFound) => (
          PersistedAuxStats::default(),
          PutCond::if_absent().with_codec(CodecKind::Raw),
        ),
        Err(err) => return Err(err.into()),
      };
      // Rebuild dead bytes from live delta state against surviving pack volume raw bytes.
      let next_dead = reported_dead.min(pack_raw_needle_bytes);
      let reconciled_aux = PersistedAuxStats {
        live_obj_cnt,
        logical_bytes,
        stored_bytes,
        physical_shard_bytes,
        pack_total_bytes,
        pack_raw_needle_bytes,
        pack_dead_reported_bytes: next_dead,
        dedup_logical_bytes: apply_delta_i128(
          persisted.dedup_logical_bytes,
          snap_delta.dedup_logical_bytes,
        ),
        dedup_unique_bytes: apply_delta_i128(
          persisted.dedup_unique_bytes,
          snap_delta.dedup_unique_bytes,
        ),
        max_ver_watermark: persisted.max_ver_watermark.max(snap_max_ver).max(max_ver),
      };
      match meta.put(&key, &reconciled_aux.encode()?, cond).await {
        Ok(_) => {
          let need_tail_flush = {
            let mut st = self.state.borrow_mut();
            st.stats_delta.sub_assign(snap_delta);
            st.stats_dirty_ops = st.stats_dirty_ops.saturating_sub(snap_dirty_ops);
            let rem = st.stats_delta;
            st.aux_dirty = !rem.is_zero();
            st.apply_merged_snapshot(reconciled_aux, rem);
            st.aux_dirty
          };
          if need_tail_flush {
            self.flush_storage_stats_locked().await?;
          }
          return Ok(self.state.borrow().storage_stats);
        }
        Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => {
          cas_retry_pause(attempt).await?;
          continue;
        }
        Err(err) => return Err(err.into()),
      }
    }
    Err(PoolErr::Obj(ObjErr::Backend("stats aux cas limit".into())))
  }
}
