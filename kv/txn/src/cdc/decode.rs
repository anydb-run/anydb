//! MVCC WAL segment decoding, arena packing, and summary extraction for CDC polling.

use std::{collections::BTreeMap, rc::Rc};

use anydb_kv_format::{WAL_OP_PUT, WalRecord};
use anydb_spi_kv::{CdcOp, KvErr};
use hlc_clock::HlcTs;

use super::{CdcPollErr, intent::WalSegSummary, merge::CdcPollFilter};
use crate::mvcc::{decode_mvcc_key_into, decode_mvcc_ts_only, decode_mvcc_val_with_source};

const NO_VAL_LEN: u32 = u32::MAX;

#[derive(Clone, Copy)]
pub(super) struct DecodedEventEntry {
  pub(super) start_ts: HlcTs,
  pub(super) commit_ts: HlcTs,
  key_off: u32,
  key_len: u32,
  val_off: u32,
  val_len: u32,
  pub(super) txn_source: u8,
  pub(super) op: CdcOp,
}

#[derive(Clone)]
pub(super) struct CachedDecodedSeg {
  pub(super) min_seq: u64,
  pub(super) entries: Rc<[DecodedEventEntry]>,
  arena: Rc<[u8]>,
}

impl CachedDecodedSeg {
  #[inline]
  pub(super) fn key_bytes(&self, entry: &DecodedEventEntry) -> &[u8] {
    arena_key(&self.arena, entry)
  }

  #[inline]
  pub(super) fn val_bytes(&self, entry: &DecodedEventEntry) -> Option<&[u8]> {
    if entry.val_len == NO_VAL_LEN {
      return None;
    }
    let start = entry.val_off as usize;
    Some(&self.arena[start..start + entry.val_len as usize])
  }

  #[inline]
  pub(super) fn arena_len(&self) -> usize {
    self.arena.len()
  }
}

pub(super) type MvccGroupedMap =
  BTreeMap<HlcTs, BTreeMap<Vec<u8>, (HlcTs, u8, CdcOp, Option<Vec<u8>>)>>;

fn mvcc_put_ops(rec_li: &[WalRecord], min_seq: u64) -> impl Iterator<Item = (&[u8], &[u8])> {
  let start = if rec_li.first().is_some_and(|r| r.seq < min_seq) {
    rec_li.partition_point(|r| r.seq < min_seq)
  } else {
    0
  };
  rec_li[start..]
    .iter()
    .flat_map(WalRecord::op_li)
    .filter(|op| op.kind == WAL_OP_PUT)
    .map(|op| (op.key.as_slice(), op.val.as_slice()))
}

pub(super) fn push_wal_records_into_grouped_filtered(
  rec_li: &[WalRecord],
  min_seq: u64,
  filter: &CdcPollFilter,
  need_earliest_ts: bool,
  grouped: &mut MvccGroupedMap,
) -> Result<Option<HlcTs>, CdcPollErr> {
  let mut key_buf = Vec::new();
  let mut earliest_ts: Option<HlcTs> = None;
  for (raw_k, raw_v) in mvcc_put_ops(rec_li, min_seq) {
    let Some(commit_ts) = decode_mvcc_ts_only(raw_k) else {
      continue;
    };
    if need_earliest_ts {
      earliest_ts = Some(earliest_ts.map_or(commit_ts, |prev| prev.min(commit_ts)));
    }
    if commit_ts < filter.after.commit_ts
      || commit_ts > filter.resolved_ts
      || filter.strict_lt_ts.is_some_and(|b| commit_ts >= b)
    {
      continue;
    }
    let Some(decoded_ts) = decode_mvcc_key_into(raw_k, &mut key_buf) else {
      continue;
    };
    let (val_opt, txn_source_u64) = decode_mvcc_val_with_source(raw_v)
      .ok_or_else(|| CdcPollErr::Kv(KvErr::Internal(Box::from("corrupt mvcc val in wal"))))?;
    let txn_source =
      u8::try_from(txn_source_u64).map_err(|_| CdcPollErr::Kv(KvErr::InvalidRange))?;
    let (cdc_op, val) = match val_opt {
      Some(v) => (CdcOp::Put, Some(v.to_vec())),
      None => (CdcOp::Delete, None),
    };
    let by_key = grouped.entry(decoded_ts).or_default();
    if let Some(slot) = by_key.get_mut(key_buf.as_slice()) {
      *slot = (decoded_ts, txn_source, cdc_op, val);
    } else {
      by_key.insert(key_buf.clone(), (decoded_ts, txn_source, cdc_op, val));
    }
  }
  Ok(earliest_ts)
}

#[inline]
fn arena_key<'a>(arena: &'a [u8], entry: &DecodedEventEntry) -> &'a [u8] {
  let start = entry.key_off as usize;
  let end = start + entry.key_len as usize;
  &arena[start..end]
}

fn to_u32_len(n: usize) -> Result<u32, CdcPollErr> {
  if n >= NO_VAL_LEN as usize {
    return Err(CdcPollErr::Kv(KvErr::Internal(Box::from(
      "cdc arena offset overflow",
    ))));
  }
  Ok(n as u32)
}

pub(super) fn decode_segment_sorted(
  rec_li: &[WalRecord],
  min_seq: u64,
) -> Result<CachedDecodedSeg, CdcPollErr> {
  let (est_ops, est_bytes) = mvcc_put_ops(rec_li, min_seq)
    .fold((0_usize, 0_usize), |(cnt, bytes), (k, v)| {
      (cnt + 1, bytes + k.len() + v.len())
    });

  let mut arena = Vec::with_capacity(est_bytes);
  let mut entries: Vec<DecodedEventEntry> = Vec::with_capacity(est_ops);
  let mut key_buf = Vec::with_capacity(128);

  for (raw_k, raw_v) in mvcc_put_ops(rec_li, min_seq) {
    let Some(commit_ts) = decode_mvcc_key_into(raw_k, &mut key_buf) else {
      continue;
    };
    let (val_opt, txn_source_u64) = decode_mvcc_val_with_source(raw_v)
      .ok_or_else(|| CdcPollErr::Kv(KvErr::Internal(Box::from("corrupt mvcc val in wal"))))?;
    let txn_source =
      u8::try_from(txn_source_u64).map_err(|_| CdcPollErr::Kv(KvErr::InvalidRange))?;
    let key_off = to_u32_len(arena.len())?;
    let key_len = to_u32_len(key_buf.len())?;
    arena.extend_from_slice(&key_buf);
    let (op, val_off, val_len) = match val_opt {
      Some(v) => {
        let off = to_u32_len(arena.len())?;
        let len = to_u32_len(v.len())?;
        arena.extend_from_slice(v);
        (CdcOp::Put, off, len)
      }
      None => (CdcOp::Delete, 0, NO_VAL_LEN),
    };
    entries.push(DecodedEventEntry {
      start_ts: commit_ts,
      commit_ts,
      key_off,
      key_len,
      val_off,
      val_len,
      txn_source,
      op,
    });
  }

  entries.sort_by(|a, b| {
    a.commit_ts
      .cmp(&b.commit_ts)
      .then_with(|| arena_key(&arena, a).cmp(arena_key(&arena, b)))
  });
  entries.dedup_by(|dup, kept| {
    if dup.commit_ts == kept.commit_ts && arena_key(&arena, dup) == arena_key(&arena, kept) {
      *kept = *dup;
      true
    } else {
      false
    }
  });

  Ok(CachedDecodedSeg {
    min_seq,
    entries: Rc::from(entries),
    arena: Rc::from(arena),
  })
}

pub(super) fn summarize_wal_records(
  first_seq: u64,
  rec_li: &[WalRecord],
  min_seq: u64,
) -> WalSegSummary {
  let last_seq = rec_li.last().map_or(first_seq, |r| r.seq);
  let mut min_ts: Option<HlcTs> = None;
  let mut max_ts: Option<HlcTs> = None;
  for (raw_k, _) in mvcc_put_ops(rec_li, min_seq) {
    if let Some(ts) = decode_mvcc_ts_only(raw_k) {
      min_ts = Some(min_ts.map_or(ts, |prev| prev.min(ts)));
      max_ts = Some(max_ts.map_or(ts, |prev| prev.max(ts)));
    }
  }
  WalSegSummary {
    first_seq,
    last_seq,
    min_ts,
    max_ts,
  }
}
