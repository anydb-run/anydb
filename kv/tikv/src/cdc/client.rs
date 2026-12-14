//! Ordered subscriber that projects raw feed rows into committed batches.

use std::{collections::VecDeque, mem::take};

use anydb_kv_proto::cdcpb::{self, EventRow, OpType};
use ihash::{HashSet, HashSetExt};

use super::{CdcBatch, CdcEvent, CdcOp, CdcPollReq, CdcSource, OldValueCache, ResolvedWatermark};
use crate::{
  error::{KvError, KvResult},
  keyspace::KeyspaceCodec,
};

/// Deduplication key for pending CDC events: `(start_ts, commit_ts, encoded_key)`.
type PendingEventKey = (u64, u64, Vec<u8>);

/// Events buffered above the resolved watermark before the poll backpressures.
const PENDING_EVENT_MAX_CNT: usize = 8192;

/// Payload bytes buffered above the resolved watermark.
const PENDING_EVENT_MAX_BYTES: usize = 32 << 20;

/// Rows accepted from one source frame.
const INFLIGHT_ROW_MAX_CNT: usize = 16_384;

/// Payload bytes accepted from one source frame.
const INFLIGHT_ROW_MAX_BYTES: usize = 64 << 20;

/// One received feed frame whose rows are still being projected.
///
/// The frame is persisted on the client before the first per-row await, so a
/// cancelled `poll` resumes from `front()` instead of losing rows that the
/// source already handed over.
struct InFlightPoll {
  resolved_ts: u64,
  row_li: VecDeque<EventRow>,
}

/// Subscriber for one keyspace.
pub struct CdcClient<S> {
  source: S,
  keyspace: KeyspaceCodec,
  checkpoint_ts: u64,
  filter_loop: bool,
  extra_op_old_value: bool,
  observed_start: Vec<u8>,
  observed_end: Vec<u8>,
  watermark: ResolvedWatermark,
  old_value_cache: OldValueCache,
  pending_li: Vec<CdcEvent>,
  pending_bytes: usize,
  pending_key_set: HashSet<PendingEventKey>,
  in_flight: Option<InFlightPoll>,
}

impl<S: CdcSource> CdcClient<S> {
  /// Subscribes to the whole keyspace from `start_ts`.
  pub fn subscribe(
    source: S,
    keyspace: KeyspaceCodec,
    start_ts: u64,
    filter_loop: bool,
    extra_op_old_value: bool,
  ) -> Self {
    let observed_range = keyspace.mce_bound();
    Self::with_observed_range(
      source,
      keyspace,
      start_ts,
      filter_loop,
      extra_op_old_value,
      observed_range,
    )
  }

  /// Subscribes to the logical sub-range `[logical_start, logical_end)`.
  ///
  /// The bounds are packed with the keyspace prefix and memcomparable encoded,
  /// so TiKV filters unrelated rows before they reach this client.
  pub fn subscribe_range(
    source: S,
    keyspace: KeyspaceCodec,
    start_ts: u64,
    filter_loop: bool,
    extra_op_old_value: bool,
    logical_range: (&[u8], &[u8]),
  ) -> Self {
    let (logical_start, logical_end) = logical_range;
    let observed_range = keyspace.mce_range(logical_start, logical_end);
    Self::with_observed_range(
      source,
      keyspace,
      start_ts,
      filter_loop,
      extra_op_old_value,
      observed_range,
    )
  }

  /// Builds a client with precomputed physical observed bounds.
  fn with_observed_range(
    source: S,
    keyspace: KeyspaceCodec,
    start_ts: u64,
    filter_loop: bool,
    extra_op_old_value: bool,
    observed_range: (Vec<u8>, Vec<u8>),
  ) -> Self {
    let (observed_start, observed_end) = observed_range;
    Self {
      source,
      keyspace,
      checkpoint_ts: start_ts,
      filter_loop,
      extra_op_old_value,
      observed_start,
      observed_end,
      watermark: ResolvedWatermark::new(),
      old_value_cache: OldValueCache::new(),
      pending_li: Vec::new(),
      pending_bytes: 0,
      pending_key_set: HashSet::new(),
      in_flight: None,
    }
  }

  /// Last commit timestamp delivered.
  #[inline]
  pub const fn checkpoint_ts(&self) -> u64 {
    self.checkpoint_ts
  }

  /// Bounded cache serving cold `OldValue` misses.
  #[inline]
  pub const fn old_value_cache(&self) -> &OldValueCache {
    &self.old_value_cache
  }

  /// Rows buffered above the resolved watermark.
  #[inline]
  pub fn pending_cnt(&self) -> usize {
    self.pending_li.len()
  }

  /// Polls one ordered batch of committed events.
  ///
  /// A received frame is persisted before the first per-row await, so a caller
  /// that cancels `poll` mid-row resumes from the same `front()` instead of
  /// losing already-delivered rows. `poll_commit` is only called once the
  /// previous frame is fully projected.
  pub async fn poll(&mut self) -> KvResult<CdcBatch> {
    if self.in_flight.is_none() {
      let req = CdcPollReq {
        observed_start: self.observed_start.clone(),
        observed_end: self.observed_end.clone(),
        checkpoint_ts: self.checkpoint_ts,
        filter_loop: self.filter_loop,
        extra_op_old_value: self.extra_op_old_value,
      };
      let resp = self.source.poll_commit(req).await?;
      let resp_bytes: usize = resp.row_li.iter().map(row_bytes).sum();
      if resp.row_li.len() > INFLIGHT_ROW_MAX_CNT || resp_bytes > INFLIGHT_ROW_MAX_BYTES {
        return Err(KvError::Cdc(
          "cdc source frame exceeds the in-flight row bound",
        ));
      }
      if !resp.active_region_li.is_empty() {
        // Retire merged regions first, then seed every newly discovered region
        // at the current checkpoint. A fresh region has not reported a resolved
        // timestamp yet; without the seed it would be absent from the watermark
        // and `min_resolved()` would let the checkpoint pass its unreleased rows.
        self.watermark.retain(&resp.active_region_li);
        for region_id in &resp.active_region_li {
          self.watermark.seed(*region_id, self.checkpoint_ts);
        }
        for (region_id, ts) in resp.region_resolved_li {
          // A retired region may still appear in this frame; never resurrect it
          // or its stale resolution would pull the watermark back down.
          self.watermark.observe_existing(region_id, ts);
        }
      }
      let resolved_ts = match self.watermark.min_resolved() {
        // A source that only reports the per-region watermark leaves the
        // store-level field at zero; zero means unknown, not "release nothing".
        Some(region_ts) if resp.resolved_ts == 0 => region_ts,
        Some(region_ts) => region_ts.min(resp.resolved_ts),
        None => resp.resolved_ts,
      };
      // Persist the frame before any per-row await, so a cancelled projection
      // can resume without skipping rows. The checkpoint advances only once a
      // batch is emitted for this frame.
      self.in_flight = Some(InFlightPoll {
        resolved_ts,
        row_li: VecDeque::from(resp.row_li),
      });
    }
    while let Some(row) = self
      .in_flight
      .as_ref()
      .and_then(|frame| frame.row_li.front())
      .cloned()
    {
      // Only a durable commit carries a value visible to subscribers. A
      // `Prewrite`/`Rollback` row is noise from the region log and must not
      // move the checkpoint, or the later commit record would be skipped.
      // TiKV also sends `Initialized` as a sentinel with an empty key, so this
      // type filter must run before the keyspace guard below.
      let event_type = cdcpb::EventType::try_from(row.r#type).unwrap_or(cdcpb::EventType::Unknown);
      if !matches!(
        event_type,
        cdcpb::EventType::Commit | cdcpb::EventType::Committed
      ) {
        self.pop_in_flight();
        continue;
      }
      if !row.key.starts_with(self.keyspace.prefix().as_slice()) {
        // Drop the bad row before surfacing the error so a retry can progress.
        self.pop_in_flight();
        return Err(KvError::Cdc("event key escaped the configured keyspace"));
      }
      if self.filter_loop && row.txn_source & 0xFF != 0 {
        self.pop_in_flight();
        continue;
      }
      let key = match self.keyspace.strip_key(&row.key) {
        Ok(key) => key.to_vec(),
        Err(error) => {
          // The malformed row is unusable; clear it before returning so the
          // rest of the frame can still be projected on the next call.
          self.pop_in_flight();
          return Err(error);
        }
      };
      // A source only emits rows above `checkpoint_ts`, so keep the watermark
      // bounded by `resolved_ts`; avoid duplicating undelivered rows still
      // sitting in `pending_li` if a poll resumes from `resolved_ts`.
      let pending_key = (row.start_ts, row.commit_ts, key.clone());
      if self.pending_key_set.contains(&pending_key) {
        self.pop_in_flight();
        continue;
      }
      // If this await is cancelled the row stays at `front()` and is projected
      // again on the next call; the dedup key is only recorded after the
      // projection so a resumed row is never silently skipped.
      let (op, old_value) = self.old_value_of(&row).await?;
      let event = CdcEvent {
        start_ts: row.start_ts,
        commit_ts: row.commit_ts,
        op,
        key,
        value: row.value,
        old_value,
        txn_source: row.txn_source,
      };
      let size = event_bytes(&event);
      if self.pending_li.len() >= PENDING_EVENT_MAX_CNT
        || self.pending_bytes.saturating_add(size) > PENDING_EVENT_MAX_BYTES
      {
        // Surface the overflow instead of silently dropping or unboundedly
        // buffering rows that sit above the resolved watermark.
        return Err(KvError::Cdc("cdc pending event buffer exceeded its bound"));
      }
      self.pending_li.push(event);
      self.pending_bytes += size;
      self.pending_key_set.insert(pending_key);
      self.pop_in_flight();
    }
    let resolved_ts = match self.in_flight.take() {
      Some(frame) => frame.resolved_ts,
      // The frame is always created before the loop; the checkpoint is a safe
      // fallback that releases nothing new.
      None => self.checkpoint_ts,
    };
    let mut event_li = Vec::new();
    let mut rest_li = Vec::new();
    for event in take(&mut self.pending_li) {
      if event.commit_ts <= resolved_ts {
        self
          .pending_key_set
          .remove(&(event.start_ts, event.commit_ts, event.key.clone()));
        event_li.push(event);
      } else {
        rest_li.push(event);
      }
    }
    event_li.sort_by_key(|event| (event.commit_ts, event.start_ts));
    self.pending_bytes = rest_li.iter().map(event_bytes).sum();
    self.pending_li = rest_li;
    // Advance only to the store/region resolved watermark so uncommitted or
    // above-watermark events across other regions are never skipped.
    self.checkpoint_ts = self.checkpoint_ts.max(resolved_ts);
    Ok(CdcBatch {
      event_li,
      resolved_ts,
    })
  }

  /// Drops the row currently being projected.
  fn pop_in_flight(&mut self) {
    if let Some(frame) = self.in_flight.as_mut() {
      frame.row_li.pop_front();
    }
  }

  /// Classifies one raw row and recovers its previous value when needed.
  async fn old_value_of(&mut self, row: &EventRow) -> KvResult<(CdcOp, Option<Vec<u8>>)> {
    if row.op_type == OpType::Delete as i32 {
      let old_value = if !row.old_value.is_empty() {
        Some(row.old_value.clone())
      } else if self.extra_op_old_value {
        self.recover_old_value(row).await?
      } else {
        None
      };
      return Ok((CdcOp::Delete, old_value));
    }
    if !row.old_value.is_empty() {
      return Ok((CdcOp::Update, Some(row.old_value.clone())));
    }
    if self.extra_op_old_value {
      return Ok(match self.recover_old_value(row).await? {
        Some(old) => (CdcOp::Update, Some(old)),
        None => (CdcOp::Insert, None),
      });
    }
    Ok((CdcOp::Insert, None))
  }

  /// Reads the previous value of one row at `commit_ts - 1`.
  ///
  /// Recovered values are kept in a bounded LRU because a delete-heavy stream
  /// would otherwise re-read the same keys from the snapshot on every poll.
  async fn recover_old_value(&mut self, row: &EventRow) -> KvResult<Option<Vec<u8>>> {
    let ts = row.commit_ts.saturating_sub(1);
    if let Some(value) = self.old_value_cache.get(&row.key, ts) {
      return Ok(value);
    }
    let value = self.source.read_at(row.key.clone(), ts).await?;
    self.old_value_cache.insert(&row.key, ts, value.clone());
    Ok(value)
  }
}

/// Bytes carried by one source row, used for the in-flight frame bound.
fn row_bytes(row: &EventRow) -> usize {
  row.key.len() + row.value.len() + row.old_value.len()
}

/// Bytes carried by one projected event, used for the pending buffer bound.
fn event_bytes(event: &CdcEvent) -> usize {
  event.key.len() + event.value.len() + event.old_value.as_ref().map_or(0, Vec::len)
}
