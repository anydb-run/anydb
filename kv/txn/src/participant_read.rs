//! Single-key and batched pre-read helpers for co-located 2PC intents and latest MVCC data.

use std::vec::IntoIter;

use anydb_kv_lsm::{LsmEngine, PrefixScanReq};
use anydb_spi_kv::{KvErr, KvResult};
use anydb_spi_obj::ObjStore;
use hio_exec::cold_stack;
use hio_trait::FsExtDriver;
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

use crate::{
  mvcc::{
    MvccKeyBuf, decode_intent_key_slice, decode_mvcc_key_slice, decode_mvcc_val, encode_user_end,
    encode_user_prefix, is_meta_key, next_raw_key,
  },
  participant::{IntentRecord, PrepareItem, map_lsm_err, read_txn_raw},
  participant_codec::decode_intent_record_with_flag,
  store::check_mvcc_domain,
};

pub(crate) type LatestMvccEntry = (HlcTs, Option<Vec<u8>>);
pub(crate) type IntentAndLatest = (Option<(IntentRecord, bool)>, Option<LatestMvccEntry>);
pub(crate) type RawScanRows = Vec<(Vec<u8>, Vec<u8>)>;

enum PageScanStep {
  Done(IntentAndLatest),
  Continue(Vec<u8>),
}

fn process_intent_and_latest_rows(
  key: &[u8],
  rows: RawScanRows,
  intent_opt: &mut Option<(IntentRecord, bool)>,
) -> KvResult<PageScanStep> {
  let row_cnt = rows.len();
  if row_cnt == 0 {
    return Ok(PageScanStep::Done((intent_opt.take(), None)));
  }
  let mut last_raw = Vec::new();
  for (raw_k, mut raw_v) in rows {
    last_raw = raw_k;
    if is_meta_key(&last_raw) {
      if decode_intent_key_slice(&last_raw) == Some(key) {
        *intent_opt = Some(decode_intent_record_with_flag(&raw_v)?);
      }
      continue;
    }
    if let Some((uk, ts)) = decode_mvcc_key_slice(&last_raw)
      && uk == key
    {
      let val_len = match decode_mvcc_val(&raw_v) {
        Some(Some(val)) => Some(val.len()),
        Some(None) => None,
        None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
      };
      let val = val_len.map(|len| {
        raw_v.truncate(len);
        raw_v
      });
      return Ok(PageScanStep::Done((intent_opt.take(), Some((ts, val)))));
    }
  }
  if row_cnt < 2 {
    return Ok(PageScanStep::Done((intent_opt.take(), None)));
  }
  Ok(PageScanStep::Continue(last_raw))
}

async fn read_intent_and_latest_from<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
  mut cursor_buf: Option<Vec<u8>>,
  initial_start: &[u8],
  end: &[u8],
  mut intent_opt: Option<(IntentRecord, bool)>,
) -> KvResult<IntentAndLatest> {
  loop {
    let cur = match cursor_buf.as_deref() {
      Some(raw) => raw,
      None => initial_start,
    };
    let rows = cold_stack(engine.scan_latest_by_prefix(key, cur, end, 2))
      .await
      .map_err(map_lsm_err)?;
    let last_raw = match process_intent_and_latest_rows(key, rows, &mut intent_opt)? {
      PageScanStep::Done(res) => return Ok(res),
      PageScanStep::Continue(last_raw) => last_raw,
    };
    let Some(next) = next_raw_key(last_raw) else {
      return Ok((intent_opt, None));
    };
    if !engine.key_domain().cmp_keys(&next, end).is_lt() {
      return Ok((intent_opt, None));
    }
    cursor_buf = Some(next);
  }
}

pub(crate) async fn read_intent_and_latest<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
) -> KvResult<IntentAndLatest> {
  let start = MvccKeyBuf::user_prefix(key);
  let end = MvccKeyBuf::user_end(key);
  read_intent_and_latest_from(engine, key, None, start.as_slice(), end.as_slice(), None).await
}

pub(crate) async fn batch_scan_intent_and_latest_raw<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key_li: &[&[u8]],
) -> KvResult<Vec<RawScanRows>> {
  let bounds: Vec<(MvccKeyBuf, MvccKeyBuf)> = key_li
    .iter()
    .map(|key| (MvccKeyBuf::user_prefix(key), MvccKeyBuf::user_end(key)))
    .collect();
  let reqs: Vec<PrefixScanReq<'_>> = key_li
    .iter()
    .zip(&bounds)
    .map(|(&key, (start, end))| PrefixScanReq {
      prefix: key,
      seek_start: start.as_slice(),
      range_end: end.as_slice(),
    })
    .collect();
  let rows_li = cold_stack(engine.batch_scan_latest_by_prefix(&reqs, 2))
    .await
    .map_err(map_lsm_err)?;
  if rows_li.len() != key_li.len() {
    return Err(KvErr::Internal(Box::from("batch scan count mismatch")));
  }
  Ok(rows_li)
}

pub(crate) async fn decode_intent_and_latest_rows<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
  rows: RawScanRows,
) -> KvResult<IntentAndLatest> {
  let mut intent_opt: Option<(IntentRecord, bool)> = None;
  match process_intent_and_latest_rows(key, rows, &mut intent_opt)? {
    PageScanStep::Done(res) => Ok(res),
    PageScanStep::Continue(last_raw) => {
      let end = MvccKeyBuf::user_end(key);
      let Some(next) = next_raw_key(last_raw) else {
        return Ok((intent_opt, None));
      };
      if !engine.key_domain().cmp_keys(&next, end.as_slice()).is_lt() {
        return Ok((intent_opt, None));
      }
      read_intent_and_latest_from(engine, key, Some(next), &[], end.as_slice(), intent_opt).await
    }
  }
}

pub(crate) enum PreReadIter {
  Single,
  Batch(IntoIter<RawScanRows>),
}

impl PreReadIter {
  pub(crate) async fn load<O: ObjStore, D: FsExtDriver>(
    engine: &LsmEngine<O, D>,
    item_li: &[PrepareItem],
  ) -> KvResult<Self> {
    if item_li.len() > 1 {
      let keys: Vec<&[u8]> = item_li.iter().map(|item| item.key.as_slice()).collect();
      Ok(Self::Batch(
        batch_scan_intent_and_latest_raw(engine, &keys)
          .await?
          .into_iter(),
      ))
    } else {
      Ok(Self::Single)
    }
  }

  pub(crate) async fn next_for<O: ObjStore, D: FsExtDriver>(
    &mut self,
    engine: &LsmEngine<O, D>,
    key: &[u8],
  ) -> KvResult<IntentAndLatest> {
    match self {
      Self::Single => read_intent_and_latest(engine, key).await,
      Self::Batch(iter) => {
        let rows = iter
          .next()
          .ok_or_else(|| KvErr::Internal(Box::from("batch scan count mismatch")))?;
        decode_intent_and_latest_rows(engine, key, rows).await
      }
    }
  }
}

const INTENT_SCAN_PAGE_MIN: usize = 16;
const INTENT_SCAN_PAGE_MAX: usize = 256;

type IntentEntry = (Vec<u8>, IntentRecord);
type TxnPkKey = (u64, u64, u32);
type PrimaryKeyCache = HashMap<TxnPkKey, Vec<u8>>;

/// Scans at most `limit` active durable intents in `[start_key, end_key)` in scan order,
/// returning `(items, has_more)`.
pub async fn scan_intents_page<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  start_key: &[u8],
  end_key: &[u8],
  reverse: bool,
  limit: usize,
) -> KvResult<(Vec<IntentEntry>, bool)> {
  check_mvcc_domain(engine.key_domain())?;
  if !end_key.is_empty() && start_key > end_key {
    return Err(KvErr::InvalidRange);
  }
  if limit == 0 || (!end_key.is_empty() && start_key == end_key) {
    return Ok((Vec::new(), false));
  }
  let mut cur_start = if start_key.is_empty() {
    Vec::new()
  } else {
    encode_user_prefix(start_key)
  };
  let mut cur_end = if end_key.is_empty() {
    Vec::new()
  } else {
    encode_user_prefix(end_key)
  };
  let mut out = Vec::with_capacity(limit.min(INTENT_SCAN_PAGE_MAX));
  let mut pk_cache: PrimaryKeyCache = HashMap::new();
  loop {
    let fetch_lim = limit
      .saturating_sub(out.len())
      .saturating_add(1)
      .clamp(INTENT_SCAN_PAGE_MIN, INTENT_SCAN_PAGE_MAX);
    let rows = cold_stack(engine.scan(&cur_start, &cur_end, reverse, fetch_lim))
      .await
      .map_err(map_lsm_err)?;
    let row_cnt = rows.len();
    if row_cnt == 0 {
      return Ok((out, false));
    }
    let mut last_raw_key = Vec::new();
    for (raw_k, raw_v) in rows {
      last_raw_key = raw_k;
      let Some(user_slice) = decode_intent_key_slice(&last_raw_key) else {
        continue;
      };
      if user_slice < start_key || (!end_key.is_empty() && user_slice >= end_key) {
        continue;
      }
      if out.len() >= limit {
        return Ok((out, true));
      }
      let user_k = user_slice.to_vec();
      let (mut rec, pk_in_txn) = decode_intent_record_with_flag(&raw_v)?;
      if pk_in_txn && rec.primary_key.is_empty() {
        let cache_k = (rec.txn_id, rec.start_ts.physical_ms, rec.start_ts.logical);
        if let Some(pk) = pk_cache.get(&cache_k) {
          rec.primary_key.clone_from(pk);
        } else if let Some(txn) = read_txn_raw(engine, rec.start_ts, rec.txn_id).await? {
          pk_cache.insert(cache_k, txn.primary_key.clone());
          rec.primary_key = txn.primary_key;
        }
      }
      out.push((user_k, rec));
    }
    if row_cnt < fetch_lim {
      return Ok((out, false));
    }
    if reverse {
      if !engine
        .key_domain()
        .cmp_keys(&last_raw_key, &cur_start)
        .is_gt()
      {
        return Ok((out, false));
      }
      cur_end = last_raw_key;
    } else {
      // An intent is always the first trailer for its user key.
      let domain = engine.key_domain();
      cur_start = encode_user_end(domain.split_key(&last_raw_key));
      if !cur_end.is_empty() && !domain.cmp_keys(&cur_start, &cur_end).is_lt() {
        return Ok((out, false));
      }
    }
  }
}

/// Narrows `[start_key, end_key)` to cover up to a full page bounded by `boundary_key`.
pub fn bound_intent_window(
  start_key: &[u8],
  end_key: &[u8],
  boundary_key: Option<&[u8]>,
  reverse: bool,
) -> (Vec<u8>, Vec<u8>) {
  let Some(bound_k) = boundary_key else {
    return (start_key.to_vec(), end_key.to_vec());
  };
  if reverse {
    let bounded_start = if bound_k > start_key {
      bound_k
    } else {
      start_key
    };
    (bounded_start.to_vec(), end_key.to_vec())
  } else {
    let mut next = bound_k.to_vec();
    next.push(0);
    let bounded_end = if end_key.is_empty() || next.as_slice() < end_key {
      next
    } else {
      end_key.to_vec()
    };
    (start_key.to_vec(), bounded_end)
  }
}

/// Finds the first active intent in `[start_key, end_key)` with `intent.start_ts <= read_ts`
/// along scan direction `reverse`, scanning bounded pages rather than loading the full range.
pub async fn find_blocking_intent_in_window<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  start_key: &[u8],
  end_key: &[u8],
  read_ts: HlcTs,
  reverse: bool,
  page_hint: usize,
) -> KvResult<Option<(Vec<u8>, IntentRecord)>> {
  if !end_key.is_empty() && start_key >= end_key {
    return Ok(None);
  }
  let mut cur_start = start_key.to_vec();
  let mut cur_end = end_key.to_vec();
  let mut page_lim = page_hint.clamp(1, INTENT_SCAN_PAGE_MAX);
  loop {
    let (items, has_more) =
      scan_intents_page(engine, &cur_start, &cur_end, reverse, page_lim).await?;
    for (user_k, intent) in &items {
      if intent.start_ts <= read_ts {
        return Ok(Some((user_k.clone(), intent.clone())));
      }
    }
    if !has_more {
      return Ok(None);
    }
    let Some((last_k, _)) = items.last() else {
      return Ok(None);
    };
    if reverse {
      cur_end = last_k.clone();
    } else {
      let mut next = last_k.clone();
      next.push(0);
      cur_start = next;
    }
    if !cur_end.is_empty() && cur_start >= cur_end {
      return Ok(None);
    }
    page_lim = page_lim
      .saturating_mul(2)
      .clamp(INTENT_SCAN_PAGE_MIN, INTENT_SCAN_PAGE_MAX);
  }
}

/// Scans all active durable intents falling inside user range `[start_key, end_key)`.
pub async fn scan_intents_in_range<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  start_key: &[u8],
  end_key: &[u8],
) -> KvResult<Vec<(Vec<u8>, IntentRecord)>> {
  if !end_key.is_empty() && start_key >= end_key {
    return Ok(Vec::new());
  }
  let mut cur_start = start_key.to_vec();
  let mut out = Vec::new();
  loop {
    let (page, has_more) =
      scan_intents_page(engine, &cur_start, end_key, false, INTENT_SCAN_PAGE_MAX).await?;
    let last_key = page.last().map(|(k, _)| k.clone());
    out.extend(page);
    if !has_more {
      break;
    }
    let Some(mut next) = last_key else {
      break;
    };
    next.push(0);
    if !end_key.is_empty() && next.as_slice() >= end_key {
      break;
    }
    cur_start = next;
  }
  Ok(out)
}
