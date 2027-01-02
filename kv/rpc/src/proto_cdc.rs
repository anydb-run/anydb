//! Wire CDC types and multi-shard `(commit_ts, key)` ordered merge helpers.

#[cfg(not(feature = "server"))]
use std::collections::BTreeMap;

use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, CdcPage};
use hlc_clock::HlcTs;

use crate::proto_err::KvRpcErr;

/// Wire operation tag: `Put`.
pub const CDC_OP_PUT: u8 = 1;
/// Wire operation tag: `Delete`.
pub const CDC_OP_DELETE: u8 = 2;

/// Wire CDC event payload carried in [`KvPollCdcResp`].
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvCdcEvent {
  /// Transaction start timestamp physical ms.
  pub start_ms: u64,
  /// Transaction start timestamp logical counter.
  pub start_log: u32,
  /// Commit timestamp physical ms.
  pub commit_ms: u64,
  /// Commit timestamp logical counter.
  pub commit_log: u32,
  /// Deterministic 1-based intra-commit sequence number.
  pub seq: u32,
  /// Transaction origin source tag (`0` for local writes).
  pub txn_source: u64,
  /// Operation kind (`CDC_OP_PUT` or `CDC_OP_DELETE`).
  pub op_kind: u8,
  /// Changed key bytes.
  pub key: Vec<u8>,
  /// Value bytes (`CDC_OP_PUT`) or empty (`CDC_OP_DELETE`).
  pub val: Vec<u8>,
}

/// Request message for `M_POLL_CDC`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvPollCdcReq {
  /// Wire protocol version (`KV_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Target shard id.
  pub shard_id: u64,
  /// Expected shard lease epoch.
  pub epoch: Option<u64>,
  /// Exclusive lower-bound cursor commit physical ms.
  pub after_ms: u64,
  /// Exclusive lower-bound cursor commit logical counter.
  pub after_log: u32,
  /// Exclusive lower-bound cursor intra-commit sequence.
  pub after_seq: u32,
  /// Maximum events requested in this page.
  pub limit: u32,
  /// When `true`, includes all events at `after` commit timestamp for cross-shard key merge.
  pub include_same_ts: bool,
}

/// Response message for `M_POLL_CDC`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct KvPollCdcResp {
  /// Ordered committed events strictly after cursor (or `>= after_ts` when `include_same_ts`).
  pub event_li: Vec<KvCdcEvent>,
  /// Resumable cursor physical ms at the end of the returned slice.
  pub next_ms: u64,
  /// Resumable cursor logical counter.
  pub next_log: u32,
  /// Resumable cursor intra-commit sequence.
  pub next_seq: u32,
  /// Whether additional releasable events existed beyond `limit`.
  pub has_more: bool,
  /// Authoritative shard resolved timestamp physical ms.
  pub resolved_ms: u64,
  /// Authoritative shard resolved timestamp logical counter.
  pub resolved_log: u32,
}

impl KvCdcEvent {
  /// Converts a [`CdcEvent`] into its wire representation.
  #[must_use]
  pub fn from_spi(ev: CdcEvent) -> Self {
    let (op_kind, val) = match ev.op {
      CdcOp::Put => (CDC_OP_PUT, ev.val.unwrap_or_default()),
      CdcOp::Delete => (CDC_OP_DELETE, Vec::new()),
    };
    Self {
      start_ms: ev.start_ts.physical_ms,
      start_log: ev.start_ts.logical,
      commit_ms: ev.commit_ts.physical_ms,
      commit_log: ev.commit_ts.logical,
      seq: ev.seq,
      txn_source: u64::from(ev.txn_source),
      op_kind,
      key: ev.key,
      val,
    }
  }

  /// Converts a wire event into an SPI [`CdcEvent`], failing closed on `txn_source > u8::MAX`.
  pub fn into_spi(self) -> Result<CdcEvent, KvRpcErr> {
    let txn_source = u8::try_from(self.txn_source).map_err(|_| KvRpcErr::InvalidRange)?;
    let (op, val) = match self.op_kind {
      CDC_OP_PUT => (CdcOp::Put, Some(self.val)),
      CDC_OP_DELETE => {
        if !self.val.is_empty() {
          return Err(KvRpcErr::Internal("corrupt cdc delete payload".into()));
        }
        (CdcOp::Delete, None)
      }
      _ => return Err(KvRpcErr::Internal("invalid cdc op kind".into())),
    };
    Ok(CdcEvent {
      start_ts: HlcTs::new(self.start_ms, self.start_log),
      commit_ts: HlcTs::new(self.commit_ms, self.commit_log),
      seq: self.seq,
      txn_source,
      op,
      key: self.key,
      val,
    })
  }
}

impl KvPollCdcResp {
  /// Converts a wire shard response into `(CdcPage, resolved_ts)`.
  pub fn try_into_page_and_resolved(self) -> Result<(CdcPage, HlcTs), KvRpcErr> {
    let event_li = self
      .event_li
      .into_iter()
      .map(KvCdcEvent::into_spi)
      .collect::<Result<Vec<_>, _>>()?;
    let page = CdcPage {
      event_li,
      next_cursor: CdcCursor::new(HlcTs::new(self.next_ms, self.next_log), self.next_seq),
      has_more: self.has_more,
    };
    Ok((page, HlcTs::new(self.resolved_ms, self.resolved_log)))
  }
}

/// Merges per-shard `(CdcPage, resolved_ts)` pages in `(commit_ts, seq)` order capped by
/// the minimum `resolved_ts` across all shards.
#[cfg(feature = "server")]
#[must_use]
pub fn merge_cdc_pages(
  shard_pages: Vec<(CdcPage, HlcTs)>,
  after: CdcCursor,
  limit: usize,
) -> CdcPage {
  let wrapped: Vec<anydb_kv_txn::ShardCdcPage> = shard_pages
    .into_iter()
    .map(|(page, resolved_ts)| anydb_kv_txn::ShardCdcPage { page, resolved_ts })
    .collect();
  anydb_kv_txn::merge_shard_cdc_pages(wrapped, after, limit)
}

/// Merges per-shard `(CdcPage, resolved_ts)` pages in `(commit_ts, seq)` order capped by
/// the minimum `resolved_ts` across all shards.
#[cfg(not(feature = "server"))]
#[must_use]
pub fn merge_cdc_pages(
  shard_pages: Vec<(CdcPage, HlcTs)>,
  after: CdcCursor,
  limit: usize,
) -> CdcPage {
  if limit == 0 || shard_pages.is_empty() {
    return CdcPage {
      event_li: Vec::new(),
      next_cursor: after,
      has_more: false,
    };
  }
  let min_resolved = shard_pages
    .iter()
    .map(|(_, ts)| *ts)
    .min()
    .unwrap_or_else(|| HlcTs::new(u64::MAX, u32::MAX));

  let mut effective_resolved = min_resolved;
  let mut min_trunc: Option<(HlcTs, usize)> = None;
  for (page, _) in &shard_pages {
    if page.has_more {
      let trunc_ts = page
        .event_li
        .last()
        .map_or(after.commit_ts, |ev| ev.commit_ts);
      effective_resolved = effective_resolved.min(trunc_ts);
      let at_trunc = page
        .event_li
        .iter()
        .rev()
        .take_while(|ev| ev.commit_ts == trunc_ts)
        .count();
      min_trunc = Some(match min_trunc {
        Some((prev_ts, prev_cnt)) if prev_ts < trunc_ts => (prev_ts, prev_cnt),
        Some((prev_ts, prev_cnt)) if prev_ts == trunc_ts => (prev_ts, prev_cnt.min(at_trunc)),
        _ => (trunc_ts, at_trunc),
      });
    }
  }

  let mut any_shard_more = false;
  type KeyEventMap = BTreeMap<Vec<u8>, (HlcTs, u8, CdcOp, Option<Vec<u8>>)>;
  let mut grouped: BTreeMap<HlcTs, KeyEventMap> = BTreeMap::new();

  for (page, _) in shard_pages {
    if page.has_more
      && page
        .event_li
        .last()
        .is_none_or(|ev| ev.commit_ts <= effective_resolved)
    {
      any_shard_more = true;
    }
    for ev in page.event_li {
      if ev.commit_ts > effective_resolved {
        continue;
      }
      grouped
        .entry(ev.commit_ts)
        .or_default()
        .insert(ev.key, (ev.start_ts, ev.txn_source, ev.op, ev.val));
    }
  }

  let mut strict_lt_ts = None;
  if let Some((trunc_ts, min_at_trunc)) = min_trunc
    && trunc_ts <= min_resolved
  {
    let before_trunc: usize = grouped
      .range(..trunc_ts)
      .filter(|&(&ts, _)| ts >= after.commit_ts)
      .flat_map(|(&ts, key_map)| {
        (0..key_map.len()).filter(move |&idx| {
          let seq = if let Ok(s) = u32::try_from(idx.saturating_add(1)) {
            s
          } else {
            u32::MAX
          };
          CdcCursor::new(ts, seq) > after
        })
      })
      .count();
    if before_trunc > 0 && before_trunc.saturating_add(min_at_trunc) <= limit {
      strict_lt_ts = Some(trunc_ts);
      any_shard_more = true;
    }
  }

  let mut event_li = Vec::with_capacity(limit.min(256));
  let mut has_more = false;
  'outer: for (commit_ts, key_map) in grouped {
    if commit_ts > effective_resolved || strict_lt_ts.is_some_and(|b| commit_ts >= b) {
      break;
    }
    if commit_ts < after.commit_ts {
      continue;
    }
    for (idx, (key, (start_ts, txn_source, op, val))) in key_map.into_iter().enumerate() {
      let seq = if let Ok(s) = u32::try_from(idx.saturating_add(1)) {
        s
      } else {
        u32::MAX
      };
      if CdcCursor::new(commit_ts, seq) <= after {
        continue;
      }
      if event_li.len() >= limit {
        has_more = true;
        break 'outer;
      }
      event_li.push(CdcEvent {
        start_ts,
        commit_ts,
        seq,
        txn_source,
        op,
        key,
        val,
      });
    }
  }

  if !has_more && any_shard_more {
    has_more = true;
  }
  let next_cursor = event_li.last().map_or(after, CdcEvent::cursor);
  CdcPage {
    event_li,
    next_cursor,
    has_more,
  }
}
