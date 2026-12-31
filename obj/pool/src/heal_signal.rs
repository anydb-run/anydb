//! Bounded deduplicated repair signaling and heal-plan inspection for `PoolCluster` (`SY1_43`).

use core::{mem::replace, str::from_utf8, time::Duration};
use std::{collections::VecDeque, rc::Rc, time::Instant};

use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DeleteCond, ListCursor, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond,
};
use crc32c_simd::{seal_tagged_frame, verify_tagged_frame};
use hio_ctrl::ExpBackoff;
use hio_exec::sleep;
use hio_sync::Notify;
use ihash::{HashSet, HashSetExt, hash128};

use crate::{
  catalog::{EntryKind, make_chunk_shard_key},
  cluster::PoolCluster,
  error::PoolResult,
  gc::ExtentPinGuard,
  types::{EcChunkHealSpec, EcObjHealPlan, ObjLocator, PoolCodec, PoolState},
};

/// Default capacity of the bounded in-memory pending repair queue.
pub const DEFAULT_REPAIR_QUEUE_CAP: usize = 1024;
/// Multiplier applied to the in-memory cap for the bounded persistent MRF.
const DEFAULT_REPAIR_MRF_FACTOR: usize = 8;
/// Default bound on persistent MRF markers stored under `sys/pool/repair/`.
pub const DEFAULT_REPAIR_MRF_CAP: usize = DEFAULT_REPAIR_QUEUE_CAP * DEFAULT_REPAIR_MRF_FACTOR;
const REPAIR_MRF_PUT_RETRY_MAX: u32 = 3;
const REPAIR_MRF_RETRY_BASE_US: u64 = 1_000;
const REPAIR_MRF_RETRY_CAP_US: u64 = 256_000;
const REPAIR_MRF_RETRY_MAX_SHIFT: u32 = 8;
const OBJ_REPAIR_PREFIX: &str = "sys/pool/repair/";
const REPAIR_MAGIC: [u8; 4] = *b"PRPQ";
const REPAIR_VERSION: u16 = 1;

fn repair_entry_key(key: &ObjKey) -> PoolResult<ObjKey> {
  let key_hash = hash128(key.as_str().as_bytes());
  Ok(ObjKey::parse(&format!(
    "{OBJ_REPAIR_PREFIX}{key_hash:032x}"
  ))?)
}

fn encode_repair_record(key: &ObjKey) -> Vec<u8> {
  let raw = key.as_str().as_bytes();
  let mut out = Vec::with_capacity(6 + raw.len() + 4);
  out.extend_from_slice(&REPAIR_MAGIC);
  out.extend_from_slice(&REPAIR_VERSION.to_le_bytes());
  out.extend_from_slice(raw);
  out.extend_from_slice(&0_u32.to_le_bytes());
  let _ = seal_tagged_frame(&mut out);
  out
}

/// Decodes a durable repair marker, returning `None` when the record is corrupt or unparsable.
fn decode_repair_record(raw: &[u8]) -> Option<ObjKey> {
  if raw.len() < 10 || raw[..4] != REPAIR_MAGIC {
    return None;
  }
  if u16::from_le_bytes([raw[4], raw[5]]) != REPAIR_VERSION {
    return None;
  }
  let body = verify_tagged_frame(raw)?;
  ObjKey::parse(from_utf8(&body[6..]).ok()?).ok()
}

pub(crate) struct RepairQueue {
  cap: usize,
  mrf_cap: usize,
  mrf_cnt: usize,
  mrf_cnt_synced: bool,
  queue: VecDeque<ObjKey>,
  dedup: HashSet<Box<str>>,
  recovery_sweep: bool,
  dropped_cnt: u64,
  mrf_dropped_cnt: u64,
  persist_err_cnt: u64,
  corrupt_cnt: u64,
  persisted_cursor: Option<ListCursor>,
  persisted_has_more: bool,
  persisted_overflowed: bool,
  notify: Rc<Notify>,
  slot_notify: Rc<Notify>,
}

impl Default for RepairQueue {
  fn default() -> Self {
    Self::new(DEFAULT_REPAIR_QUEUE_CAP)
  }
}

impl RepairQueue {
  pub(crate) fn new(cap: usize) -> Self {
    let cap = cap.max(1);
    Self {
      cap,
      mrf_cap: cap.saturating_mul(DEFAULT_REPAIR_MRF_FACTOR).max(cap),
      mrf_cnt: 0,
      mrf_cnt_synced: false,
      queue: VecDeque::new(),
      dedup: HashSet::new(),
      recovery_sweep: false,
      dropped_cnt: 0,
      mrf_dropped_cnt: 0,
      persist_err_cnt: 0,
      corrupt_cnt: 0,
      persisted_cursor: None,
      persisted_has_more: false,
      persisted_overflowed: false,
      notify: Rc::new(Notify::new()),
      slot_notify: Rc::new(Notify::new()),
    }
  }

  pub(crate) fn push(&mut self, key: &ObjKey) -> bool {
    let raw: Box<str> = key.as_str().into();
    if self.dedup.contains(&raw) {
      return false;
    }
    if self.queue.len() >= self.cap {
      self.dropped_cnt = self.dropped_cnt.saturating_add(1);
      return false;
    }
    self.dedup.insert(raw);
    self.queue.push_back(key.clone());
    self.notify.notify_one();
    true
  }

  /// Queues a key whose durable MRF marker already exists without counting overflow as dropped.
  pub(crate) fn push_persisted(&mut self, key: &ObjKey) -> bool {
    let raw: Box<str> = key.as_str().into();
    if self.dedup.contains(&raw) {
      return false;
    }
    if self.queue.len() >= self.cap {
      self.persisted_has_more = true;
      self.persisted_overflowed = true;
      self.notify.notify_one();
      return false;
    }
    self.dedup.insert(raw);
    self.queue.push_back(key.clone());
    self.notify.notify_one();
    true
  }

  pub(crate) fn drain(&mut self, limit: usize) -> Vec<ObjKey> {
    let take = limit.min(self.queue.len());
    let mut out = Vec::with_capacity(take);
    for _ in 0..take {
      if let Some(key) = self.queue.pop_front() {
        self.dedup.remove(key.as_str());
        out.push(key);
      }
    }
    if !out.is_empty() && self.queue.len() < self.cap {
      self.slot_notify.notify_waiter_li();
    }
    out
  }

  pub(crate) fn notify_sweep(&mut self) {
    self.recovery_sweep = true;
    self.notify.notify_one();
  }

  /// Counts an undecodable MRF marker and asks the sweep loop to re-verify the pool.
  pub(crate) fn note_corrupt_mrf(&mut self) {
    self.corrupt_cnt = self.corrupt_cnt.saturating_add(1);
    self.notify_sweep();
  }

  /// Releases one MRF slot and returns the waiter notification to signal after the borrow ends.
  pub(crate) fn release_mrf_slot(&mut self) -> Rc<Notify> {
    self.mrf_cnt = self.mrf_cnt.saturating_sub(1);
    Rc::clone(&self.slot_notify)
  }

  pub(crate) const fn take_sweep(&mut self) -> bool {
    replace(&mut self.recovery_sweep, false)
  }

  pub(crate) fn is_signaled(&self) -> bool {
    !self.queue.is_empty() || self.recovery_sweep
  }

  pub(crate) const fn has_mrf_slot(&self) -> bool {
    self.mrf_cnt < self.mrf_cap
  }
}

async fn count_persisted_repair_keys<M: ObjStore>(meta: &M) -> PoolResult<usize> {
  let mut cursor: Option<ListCursor> = None;
  let mut total = 0_usize;
  loop {
    let page = meta
      .list_page(&ListPageReq {
        prefix: OBJ_REPAIR_PREFIX.into(),
        start_after: cursor,
        limit: 256,
      })
      .await?;
    total = total.saturating_add(page.item_li.len());
    if page.item_li.is_empty() || !page.truncated || page.next_cursor.is_none() {
      break;
    }
    cursor = page.next_cursor;
  }
  Ok(total)
}

fn repair_mrf_retry_delay(attempt: u32) -> Duration {
  ExpBackoff::new(
    REPAIR_MRF_RETRY_BASE_US,
    REPAIR_MRF_RETRY_CAP_US,
    REPAIR_MRF_RETRY_MAX_SHIFT,
  )
  .equal_jitter_delay(attempt)
}

impl<B, M> PoolCluster<B, M> {
  /// Enqueues `key` for background EC shard verification/repair, ignoring duplicates or full queue.
  pub fn enqueue_repair_key(&self, key: &ObjKey) -> bool {
    self.state.borrow_mut().repair_queue.push(key)
  }

  /// Drains up to `limit` deduplicated object keys awaiting background EC repair.
  #[must_use]
  pub fn drain_repair_keys(&self, limit: usize) -> Vec<ObjKey> {
    self.state.borrow_mut().repair_queue.drain(limit)
  }

  /// Returns the number of queued object keys waiting for background repair.
  #[must_use]
  pub fn pending_repair_cnt(&self) -> usize {
    self.state.borrow().repair_queue.queue.len()
  }

  /// Returns total keys rejected because the bounded in-memory repair queue reached capacity.
  #[must_use]
  pub fn repair_dropped_cnt(&self) -> u64 {
    self.state.borrow().repair_queue.dropped_cnt
  }

  /// Returns total foreground keys skipped from durable persistence because MRF was at capacity.
  #[must_use]
  pub fn repair_mrf_dropped_cnt(&self) -> u64 {
    self.state.borrow().repair_queue.mrf_dropped_cnt
  }

  /// Returns total durable MRF write errors observed on foreground repair signaling paths.
  #[must_use]
  pub fn repair_persist_err_cnt(&self) -> u64 {
    self.state.borrow().repair_queue.persist_err_cnt
  }

  /// Returns total durable MRF markers dropped after failing record decode.
  #[must_use]
  pub fn repair_mrf_corrupt_cnt(&self) -> u64 {
    self.state.borrow().repair_queue.corrupt_cnt
  }

  /// Returns the persistent MRF capacity bound shared with `sys/pool/repair/`.
  #[must_use]
  pub fn repair_mrf_cap(&self) -> usize {
    self.state.borrow().repair_queue.mrf_cap
  }

  /// Returns the number of durable MRF markers currently tracked in `sys/pool/repair/`.
  #[must_use]
  pub fn repair_mrf_cnt(&self) -> usize {
    self.state.borrow().repair_queue.mrf_cnt
  }

  /// Adjusts the persistent MRF capacity bound and wakes producers waiting for space.
  pub fn set_repair_mrf_cap(&self, cap: usize) {
    let cap = cap.max(1);
    let notify = {
      let mut st = self.state.borrow_mut();
      st.repair_queue.mrf_cap = cap;
      if st.repair_queue.has_mrf_slot() {
        Some(Rc::clone(&st.repair_queue.slot_notify))
      } else {
        None
      }
    };
    if let Some(notify) = notify {
      notify.notify_waiter_li();
    }
  }

  /// Returns `true` when `sys/pool/repair/` still holds durable entries beyond the in-memory cap.
  #[must_use]
  pub fn has_persisted_repair_backlog(&self) -> bool {
    self.state.borrow().repair_queue.persisted_has_more
  }

  /// Waits with backpressure until the persistent MRF accepts new markers.
  pub async fn wait_repair_mrf_slot(&self) {
    loop {
      let notify = {
        let st = self.state.borrow();
        if st.repair_queue.has_mrf_slot() {
          return;
        }
        Rc::clone(&st.repair_queue.slot_notify)
      };
      notify.notified().await;
    }
  }

  /// Requests an incremental background sweep (typically after a degraded drive recovers).
  pub fn notify_recovery_sweep(&self) {
    self.state.borrow_mut().repair_queue.notify_sweep();
  }

  /// Consumes the pending drive-recovery sweep notification flag.
  #[must_use]
  pub fn take_recovery_sweep(&self) -> bool {
    self.state.borrow_mut().repair_queue.take_sweep()
  }

  /// Suspends without polling until a repair key is queued or a drive recovery sweep is signaled.
  pub async fn wait_repair_or_sweep(&self) {
    loop {
      let notify = {
        let st = self.state.borrow();
        if st.repair_queue.is_signaled() {
          return;
        }
        Rc::clone(&st.repair_queue.notify)
      };
      notify.notified().await;
    }
  }
}

struct MrfSlotGuard<'a, B, M> {
  cluster: &'a PoolCluster<B, M>,
  committed: bool,
}

impl<B, M> MrfSlotGuard<'_, B, M> {
  fn commit(mut self) {
    self.committed = true;
  }
}

impl<B, M> Drop for MrfSlotGuard<'_, B, M> {
  fn drop(&mut self) {
    if !self.committed {
      let notify = {
        let mut st = self.cluster.state.borrow_mut();
        st.repair_queue.release_mrf_slot()
      };
      notify.notify_waiter_li();
    }
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Loads the persisted MRF marker count once so the bounded store stays accurate across restarts.
  async fn ensure_repair_mrf_synced(&self) -> PoolResult<()> {
    if self.state.borrow().repair_queue.mrf_cnt_synced {
      return Ok(());
    }
    let meta = self.state.borrow().meta_store.clone();
    let total = count_persisted_repair_keys(&meta).await?;
    let mut st = self.state.borrow_mut();
    if !st.repair_queue.mrf_cnt_synced {
      st.repair_queue.mrf_cnt = total;
      st.repair_queue.mrf_cnt_synced = true;
    }
    Ok(())
  }

  /// Writes one repair marker inside the bounded MRF, applying optional backpressure and retry.
  async fn persist_repair_record(
    &self,
    meta: &M,
    key: &ObjKey,
    wait_on_full: bool,
  ) -> PoolResult<bool> {
    let rkey = repair_entry_key(key)?;
    let record = encode_repair_record(key);
    let mut attempt = 0_u32;
    loop {
      let at_cap = !self.state.borrow().repair_queue.has_mrf_slot();
      if at_cap {
        match meta.head(&rkey).await {
          Ok(_) => return Ok(true),
          Err(ObjErr::NotFound) => {}
          Err(err) => return Err(err.into()),
        }
        if !wait_on_full {
          let mut st = self.state.borrow_mut();
          st.repair_queue.mrf_dropped_cnt = st.repair_queue.mrf_dropped_cnt.saturating_add(1);
          st.repair_queue.notify_sweep();
          return Ok(false);
        }
        self.wait_repair_mrf_slot().await;
        continue;
      }
      let guard = {
        let mut st = self.state.borrow_mut();
        if !st.repair_queue.has_mrf_slot() {
          continue;
        }
        st.repair_queue.mrf_cnt = st.repair_queue.mrf_cnt.saturating_add(1);
        MrfSlotGuard {
          cluster: self,
          committed: false,
        }
      };
      let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
      match meta.put(&rkey, &record, cond).await {
        Ok(_) => {
          guard.commit();
          return Ok(true);
        }
        Err(ObjErr::AlreadyExists) => {
          drop(guard);
          return Ok(true);
        }
        Err(err) => {
          drop(guard);
          let retryable = matches!(
            &err,
            ObjErr::Backend(_)
              | ObjErr::Io(_)
              | ObjErr::PeerDraining
              | ObjErr::QuorumUnavailable(_)
          );
          if retryable && attempt < REPAIR_MRF_PUT_RETRY_MAX {
            let delay = repair_mrf_retry_delay(attempt);
            attempt += 1;
            sleep(delay).await;
            continue;
          }
          return Err(err.into());
        }
      }
    }
  }

  /// Persists `key` under `sys/pool/repair/` before queueing so repair work survives restarts
  /// even when the 1024-entry in-memory ring is saturated, backpressuring when the bounded
  /// persistent MRF is full.
  pub async fn enqueue_repair_key_durable(&self, key: &ObjKey) -> PoolResult<bool> {
    self.ensure_repair_mrf_synced().await?;
    let meta = self.state.borrow().meta_store.clone();
    let _ = self.persist_repair_record(&meta, key, true).await?;
    let queued = self.state.borrow_mut().repair_queue.push_persisted(key);
    Ok(queued)
  }

  pub(crate) async fn enqueue_repair_durable_or_mem(&self, key: &ObjKey) {
    if self.ensure_repair_mrf_synced().await.is_err() {
      {
        let mut st = self.state.borrow_mut();
        st.repair_queue.persist_err_cnt = st.repair_queue.persist_err_cnt.saturating_add(1);
        st.repair_queue.notify_sweep();
      }
      let _ = self.enqueue_repair_key(key);
      return;
    }
    let meta = self.state.borrow().meta_store.clone();
    match self.persist_repair_record(&meta, key, false).await {
      Ok(true) => {
        let _ = self.state.borrow_mut().repair_queue.push_persisted(key);
      }
      Ok(false) => {
        // MRF is full: sweep already notified and `mrf_dropped_cnt` recorded;
        // try in-memory queue which bumps `dropped_cnt` if saturated as well.
        let _ = self.enqueue_repair_key(key);
      }
      Err(_) => {
        {
          let mut st = self.state.borrow_mut();
          st.repair_queue.persist_err_cnt = st.repair_queue.persist_err_cnt.saturating_add(1);
          st.repair_queue.notify_sweep();
        }
        let _ = self.enqueue_repair_key(key);
      }
    }
  }

  /// Persists all currently queued in-memory repair keys to `sys/pool/repair/`.
  pub async fn persist_repair_queue(&self) -> PoolResult<usize> {
    self.ensure_repair_mrf_synced().await?;
    let (meta, keys): (M, Vec<ObjKey>) = {
      let st = self.state.borrow();
      (
        st.meta_store.clone(),
        st.repair_queue.queue.iter().cloned().collect(),
      )
    };
    let mut persisted = 0_usize;
    for key in &keys {
      let _ = self.persist_repair_record(&meta, key, true).await?;
      persisted += 1;
    }
    Ok(persisted)
  }

  /// Deletes the durable `sys/pool/repair/` marker for `key` after repair completes or becomes moot.
  pub async fn ack_repair_key(&self, key: &ObjKey) -> PoolResult<bool> {
    self.ensure_repair_mrf_synced().await?;
    let meta = self.state.borrow().meta_store.clone();
    let rkey = repair_entry_key(key)?;
    let removed = meta.delete(&rkey, DeleteCond::any()).await?;
    if removed {
      let notify = self.state.borrow_mut().repair_queue.release_mrf_slot();
      notify.notify_waiter_li();
    }
    Ok(removed)
  }

  /// Deletes a batch of durable `sys/pool/repair/` markers after repair completion.
  pub async fn ack_repair_keys(&self, keys: &[ObjKey]) -> PoolResult<usize> {
    let mut removed = 0_usize;
    for key in keys {
      if self.ack_repair_key(key).await? {
        removed += 1;
      }
    }
    Ok(removed)
  }

  /// Reloads durable repair markers from `sys/pool/repair/` up to available in-memory capacity,
  /// preserving cursor/backlog state when more than `DEFAULT_REPAIR_QUEUE_CAP` entries exist.
  pub async fn load_persisted_repair_queue(&self) -> PoolResult<usize> {
    self.ensure_repair_mrf_synced().await?;
    let meta = self.state.borrow().meta_store.clone();
    let (mut cursor, overflowed_on_start) = {
      let mut st = self.state.borrow_mut();
      (
        st.repair_queue.persisted_cursor.take(),
        st.repair_queue.persisted_overflowed,
      )
    };
    let started_with_cursor = cursor.is_some();
    let mut loaded = 0_usize;
    let mut has_more = false;
    let mut wrapped = false;
    loop {
      if self.pending_repair_cnt() >= DEFAULT_REPAIR_QUEUE_CAP {
        has_more = true;
        break;
      }
      let remaining = DEFAULT_REPAIR_QUEUE_CAP - self.pending_repair_cnt();
      let page = meta
        .list_page(&ListPageReq {
          prefix: OBJ_REPAIR_PREFIX.into(),
          start_after: cursor.clone(),
          limit: remaining.min(256),
        })
        .await?;
      if page.item_li.is_empty() {
        if cursor.is_some() && !wrapped {
          wrapped = true;
          cursor = None;
          continue;
        }
        break;
      }
      let page_len = page.item_li.len();
      let mut last_cursor = cursor.clone();
      let mut stopped_early = false;
      for (idx, item) in page.item_li.into_iter().enumerate() {
        if self.pending_repair_cnt() >= DEFAULT_REPAIR_QUEUE_CAP {
          has_more = true;
          stopped_early = true;
          break;
        }
        let item_cursor = ListCursor::new(item.key.as_str());
        let obj = match meta.get(&item.key).await {
          Ok(obj) => obj,
          Err(ObjErr::NotFound) => {
            last_cursor = Some(item_cursor);
            continue;
          }
          Err(err) => return Err(err.into()),
        };
        // An undecodable marker is a non-authoritative hint: count it, drop it, and keep loading.
        let Some(key) = decode_repair_record(&obj.data) else {
          self.state.borrow_mut().repair_queue.note_corrupt_mrf();
          if meta.delete(&item.key, DeleteCond::any()).await? {
            let notify = self.state.borrow_mut().repair_queue.release_mrf_slot();
            notify.notify_waiter_li();
          }
          last_cursor = Some(item_cursor);
          continue;
        };
        if self.enqueue_repair_key(&key) {
          loaded += 1;
        }
        last_cursor = Some(item_cursor);
        if self.pending_repair_cnt() >= DEFAULT_REPAIR_QUEUE_CAP
          && (idx + 1 < page_len || page.truncated)
        {
          has_more = true;
          stopped_early = true;
          break;
        }
      }
      if stopped_early {
        cursor = last_cursor;
        break;
      }
      if !page.truncated || page.next_cursor.is_none() {
        if started_with_cursor && overflowed_on_start && !wrapped {
          wrapped = true;
          cursor = None;
          continue;
        }
        cursor = None;
        break;
      }
      cursor = page.next_cursor;
    }
    let mut st = self.state.borrow_mut();
    st.repair_queue.persisted_cursor = cursor;
    st.repair_queue.persisted_has_more = has_more;
    if wrapped || !has_more {
      st.repair_queue.persisted_overflowed = false;
    }
    Ok(loaded)
  }

  /// Drains up to `limit` deduplicated repair keys and refills any freed slots from `sys/pool/repair/`.
  pub async fn drain_persisted_repair_keys(&self, limit: usize) -> PoolResult<Vec<ObjKey>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    if self.pending_repair_cnt() < limit && self.has_persisted_repair_backlog() {
      let _ = self.load_persisted_repair_queue().await?;
    }
    let out = self.drain_repair_keys(limit);
    if self.pending_repair_cnt() < DEFAULT_REPAIR_QUEUE_CAP && self.has_persisted_repair_backlog() {
      let _ = self.load_persisted_repair_queue().await?;
    }
    Ok(out)
  }
  /// Resolves a committed non-inline EC object's chunk and shard layout for background healing.
  ///
  /// Returns `Ok(None)` when `key` is missing, tombstoned, inline, decommissioned, or non-EC.
  pub async fn inspect_ec_heal_plan(&self, key: &ObjKey) -> PoolResult<Option<EcObjHealPlan<B>>> {
    Ok(
      self
        .inspect_ec_heal_plan_with_loc(key)
        .await?
        .map(|(_, plan)| plan),
    )
  }

  /// Resolves an EC heal plan while holding an RAII [`ExtentPinGuard`] against premature GC.
  pub async fn inspect_ec_heal_plan_pinned(
    &self,
    key: &ObjKey,
  ) -> PoolResult<Option<(EcObjHealPlan<B>, ExtentPinGuard)>> {
    let Some((loc, plan)) = self.inspect_ec_heal_plan_with_loc(key).await? else {
      return Ok(None);
    };
    let pin = self.pin_extent(key, loc.pool_id, loc.set_id, loc.version);
    Ok(Some((plan, pin)))
  }

  async fn inspect_ec_heal_plan_with_loc(
    &self,
    key: &ObjKey,
  ) -> PoolResult<Option<(ObjLocator, EcObjHealPlan<B>)>> {
    let Some(entry) = self.load_latest_entry(key).await? else {
      return Ok(None);
    };
    if entry.kind != EntryKind::Live || entry.inline_data.is_some() {
      return Ok(None);
    }
    let loc = entry.loc;
    let (profile, drive_li, drive_online_li, drive_healthy_li, all_online, all_healthy) = {
      let st = self.state.borrow();
      let Some(&pool_idx) = st.pool_idx_map.get(&loc.pool_id) else {
        return Ok(None);
      };
      let pool = &st.pool_li[pool_idx];
      if pool.state == PoolState::Decommissioned {
        return Ok(None);
      }
      let PoolCodec::Ec(ec) = &pool.codec else {
        return Ok(None);
      };
      let Some(&set_idx) = pool.set_idx_map.get(&loc.set_id) else {
        return Ok(None);
      };
      let set = &pool.set_li[set_idx];
      let mut all_online = true;
      let mut all_healthy = true;
      let mut drives = Vec::with_capacity(set.drive_li.len());
      let mut online_li = Vec::with_capacity(set.drive_li.len());
      let mut healthy_li = Vec::with_capacity(set.drive_li.len());
      let now = Instant::now();
      for drv in &set.drive_li {
        all_online &= drv.online;
        let open = st
          .health_map
          .get(drv.endpoint.as_ref())
          .is_some_and(|h| h.is_circuit_open(now, &st.cfg.health));
        let healthy = drv.online && !open;
        all_healthy &= healthy;
        online_li.push(drv.online);
        healthy_li.push(healthy);
        drives.push(drv.store.clone());
      }
      (
        ec.profile(),
        drives,
        online_li,
        healthy_li,
        all_online,
        all_healthy,
      )
    };
    let total = profile.total_cnt();
    if drive_li.len() != total {
      return Ok(None);
    }
    let chunk_specs: Vec<(usize, Option<u32>)> = if entry.chunks.is_empty() {
      let crc = (loc.checksum.alg == ChecksumAlg::Crc32c).then_some(loc.checksum.value);
      vec![(loc.orig_len as usize, crc)]
    } else {
      entry
        .chunks
        .iter()
        .map(|c| (c.stored_len as usize, Some(c.stored_crc32c)))
        .collect()
    };
    let mut chunks = Vec::with_capacity(chunk_specs.len());
    for (chunk_idx, (stored_len, stored_crc32c)) in chunk_specs.into_iter().enumerate() {
      let mut shard_key_li = Vec::with_capacity(total);
      for shard_idx in 0..total {
        shard_key_li.push(make_chunk_shard_key(
          loc.pool_id,
          loc.set_id,
          loc.version,
          chunk_idx,
          key,
          shard_idx,
        )?);
      }
      chunks.push(EcChunkHealSpec {
        chunk_idx,
        stored_len,
        stored_crc32c,
        shard_key_li,
      });
    }
    Ok(Some((
      loc,
      EcObjHealPlan {
        pool_id: loc.pool_id,
        set_id: loc.set_id,
        version: loc.version,
        profile,
        drive_li,
        drive_online_li,
        drive_healthy_li,
        all_online,
        all_healthy,
        chunks,
      },
    )))
  }
}
