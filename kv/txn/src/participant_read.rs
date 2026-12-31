//! Single-key and batched pre-read helpers for co-located 2PC intents and latest MVCC data.

use anydb_kv_lsm::{LsmEngine, PrefixScanReq};
use anydb_spi_kv::{KvErr, KvResult};
use anydb_spi_obj::ObjStore;
use hio_exec::cold_stack;
use hio_trait::FsExtDriver;
use hlc_clock::HlcTs;

use crate::{
  mvcc::{
    decode_intent_key_slice, decode_mvcc_key_slice, decode_mvcc_val, encode_user_end,
    encode_user_prefix, is_meta_key, next_raw_key,
  },
  participant::{IntentRecord, map_lsm_err},
  participant_codec::decode_intent_record_with_flag,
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
  for (raw_k, raw_v) in rows {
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
      let val = decode_mvcc_val(&raw_v)
        .ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc val")))?
        .map(<[u8]>::to_vec);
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
  mut cursor: Vec<u8>,
  end: Vec<u8>,
  mut intent_opt: Option<(IntentRecord, bool)>,
) -> KvResult<IntentAndLatest> {
  loop {
    let rows = cold_stack(engine.scan(&cursor, &end, false, 2))
      .await
      .map_err(map_lsm_err)?;
    let last_raw = match process_intent_and_latest_rows(key, rows, &mut intent_opt)? {
      PageScanStep::Done(res) => return Ok(res),
      PageScanStep::Continue(last_raw) => last_raw,
    };
    let Some(next) = next_raw_key(last_raw) else {
      return Ok((intent_opt, None));
    };
    if !engine.key_domain().cmp_keys(&next, &end).is_lt() {
      return Ok((intent_opt, None));
    }
    cursor = next;
  }
}

pub(crate) async fn read_intent_and_latest<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
) -> KvResult<IntentAndLatest> {
  let start = encode_user_prefix(key);
  let end = encode_user_end(key);
  read_intent_and_latest_from(engine, key, start, end, None).await
}

pub(crate) async fn batch_scan_intent_and_latest_raw<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key_li: &[&[u8]],
) -> KvResult<Vec<RawScanRows>> {
  let bounds: Vec<(Vec<u8>, Vec<u8>)> = key_li
    .iter()
    .map(|key| (encode_user_prefix(key), encode_user_end(key)))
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
      let end = encode_user_end(key);
      let Some(next) = next_raw_key(last_raw) else {
        return Ok((intent_opt, None));
      };
      if !engine.key_domain().cmp_keys(&next, &end).is_lt() {
        return Ok((intent_opt, None));
      }
      read_intent_and_latest_from(engine, key, next, end, intent_opt).await
    }
  }
}
