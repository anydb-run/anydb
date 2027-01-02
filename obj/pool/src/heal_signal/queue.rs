//! Bounded repair queue state, MRF record codec, and paginated metadata scan helper.

use core::{mem::replace, str::from_utf8, time::Duration};
use std::{collections::VecDeque, rc::Rc};

use anydb_spi_obj::{ListCursor, ListPageReq, ObjErr, ObjKey, ObjStore, ReadPageReq};
use crc32c_simd::{seal_tagged_frame, verify_tagged_frame};
use hio_ctrl::ExpBackoff;
use hio_sync::Notify;
use ihash::{HashSet, HashSetExt, hash128};

use crate::error::PoolResult;

/// Default capacity of the bounded in-memory pending repair queue.
pub const DEFAULT_REPAIR_QUEUE_CAP: usize = 1024;
/// Multiplier applied to the in-memory cap for the bounded persistent MRF.
const DEFAULT_REPAIR_MRF_FACTOR: usize = 8;
/// Default bound on persistent MRF markers stored under `sys/pool/repair/`.
pub const DEFAULT_REPAIR_MRF_CAP: usize = DEFAULT_REPAIR_QUEUE_CAP * DEFAULT_REPAIR_MRF_FACTOR;
pub(super) const REPAIR_MRF_PUT_RETRY_MAX: u32 = 3;
const REPAIR_MRF_RETRY_BASE_US: u64 = 1_000;
const REPAIR_MRF_RETRY_CAP_US: u64 = 256_000;
const REPAIR_MRF_RETRY_MAX_SHIFT: u32 = 8;
pub(super) const REPAIR_MRF_RESYNC_POLL: Duration = Duration::from_millis(50);
pub(super) const OBJ_REPAIR_PREFIX: &str = "sys/pool/repair/";
const REPAIR_MAGIC: [u8; 4] = *b"PRPQ";
const REPAIR_VERSION: u16 = 1;

pub(super) fn repair_entry_key(key: &ObjKey) -> PoolResult<ObjKey> {
  let key_hash = hash128(key.as_str().as_bytes());
  Ok(ObjKey::parse(&format!(
    "{OBJ_REPAIR_PREFIX}{key_hash:032x}"
  ))?)
}

pub(super) fn encode_repair_record(key: &ObjKey) -> Vec<u8> {
  let raw = key.as_str().as_bytes();
  let mut out = Vec::with_capacity(6 + raw.len() + 4);
  out.extend_from_slice(&REPAIR_MAGIC);
  out.extend_from_slice(&REPAIR_VERSION.to_le_bytes());
  out.extend_from_slice(raw);
  out.extend_from_slice(&0_u32.to_le_bytes());
  // reason: frame buffer is at least 10 bytes (magic + version + crc32c)
  let _ = seal_tagged_frame(&mut out);
  out
}

/// Decodes a durable repair marker, returning `None` when the record is corrupt or unparsable.
pub(super) fn decode_repair_record(raw: &[u8]) -> Option<ObjKey> {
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
  pub(super) cap: usize,
  pub(super) mrf_cap: usize,
  pub(super) mrf_cnt: usize,
  pub(super) in_flight_mrf_puts: usize,
  pub(super) mrf_cnt_synced: bool,
  pub(super) queue: VecDeque<ObjKey>,
  pub(super) dedup: HashSet<Box<str>>,
  pub(super) recovery_sweep: bool,
  pub(super) dropped_cnt: u64,
  pub(super) mrf_dropped_cnt: u64,
  pub(super) persist_err_cnt: u64,
  pub(super) corrupt_cnt: u64,
  pub(super) persisted_cursor: Option<ListCursor>,
  pub(super) persisted_has_more: bool,
  pub(super) persisted_overflowed: bool,
  pub(super) notify: Rc<Notify>,
  pub(super) slot_notify: Rc<Notify>,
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
      in_flight_mrf_puts: 0,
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

pub(super) async fn count_persisted_repair_keys<M: ObjStore>(meta: &M) -> PoolResult<usize> {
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

pub(super) async fn fetch_repair_page<M: ObjStore>(
  meta: &M,
  scan: &ListPageReq,
) -> PoolResult<(Vec<(ObjKey, Option<Vec<u8>>)>, bool, Option<ListCursor>)> {
  match meta.read_page(ReadPageReq::Scan(scan)).await {
    Ok(rp) => {
      let trunc = rp.next_cursor.is_some();
      let next = rp.next_cursor;
      let rows = rp
        .item_li
        .into_iter()
        .map(|d| (d.meta.key, Some(d.data)))
        .collect();
      Ok((rows, trunc, next))
    }
    Err(ObjErr::Protocol(_)) => {
      let page = meta.list_page(scan).await?;
      let rows = page.item_li.into_iter().map(|i| (i.key, None)).collect();
      Ok((rows, page.truncated, page.next_cursor))
    }
    Err(err) => Err(err.into()),
  }
}

pub(super) fn repair_mrf_retry_delay(attempt: u32) -> Duration {
  ExpBackoff::new(
    REPAIR_MRF_RETRY_BASE_US,
    REPAIR_MRF_RETRY_CAP_US,
    REPAIR_MRF_RETRY_MAX_SHIFT,
  )
  .equal_jitter_delay(attempt)
}
