//! Bounded single-shard MVCC scan execution enforcing limit clamping and response byte budgets.

use anydb_kv_lsm::LsmEngine;
use anydb_kv_txn::{ScanProjection, ScanWindow, scan_shard_mvcc_window};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use hio_trait::FsExtDriver;
use hlc_clock::HlcTs;

use crate::proto::{
  KvRpcErr, KvScanItem, KvTxnScanReq, KvTxnScanResp, MAX_TXN_SCAN_BYTES, MAX_TXN_SCAN_LIMIT,
  SCAN_ITEM_OVERHEAD_BYTES, SCAN_RESP_HEADER_OVERHEAD_BYTES, TXN_SCAN_LOCKED, TXN_SCAN_OK,
  map_kv_to_rpc_err,
};

fn clamp_txn_scan_limit(raw_limit: u32) -> usize {
  usize::try_from(raw_limit)
    .unwrap_or(MAX_TXN_SCAN_LIMIT)
    .min(MAX_TXN_SCAN_LIMIT)
}

fn collect_bounded_items(pairs: Vec<(Vec<u8>, Vec<u8>)>) -> (Vec<KvScanItem>, bool) {
  let mut item_li = Vec::with_capacity(pairs.len());
  let mut used_bytes = SCAN_RESP_HEADER_OVERHEAD_BYTES;
  let mut truncated = false;
  for (key, val) in pairs {
    let row_bytes = key
      .len()
      .saturating_add(val.len())
      .saturating_add(SCAN_ITEM_OVERHEAD_BYTES);
    // Always admit the first item so a single oversized row still makes forward progress.
    if !item_li.is_empty() && used_bytes.saturating_add(row_bytes) > MAX_TXN_SCAN_BYTES {
      truncated = true;
      break;
    }
    used_bytes = used_bytes.saturating_add(row_bytes);
    item_li.push(KvScanItem { key, val });
  }
  (item_li, truncated)
}

pub(super) async fn txn_scan<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver>(
  engine: LsmEngine<O, D>,
  req: &KvTxnScanReq,
  read_ts: HlcTs,
) -> Result<KvTxnScanResp, KvRpcErr> {
  if !req.end.is_empty() && req.start > req.end {
    return Err(KvRpcErr::InvalidRange);
  }
  let base = KvTxnScanResp {
    state: TXN_SCAN_OK,
    item_li: Vec::new(),
    has_more: false,
    lock_key: Vec::new(),
    lock_txn_id: 0,
    lock_start_ms: 0,
    lock_start_log: 0,
    lock_primary: Vec::new(),
    lock_expire_ms: 0,
  };
  let limit = clamp_txn_scan_limit(req.limit);
  if limit == 0 || (!req.end.is_empty() && req.start == req.end) {
    return Ok(base);
  }
  let window = ScanWindow {
    start: &req.start,
    end: &req.end,
    read_ts,
    reverse: req.reverse,
    limit,
    projection: ScanProjection::from(req.key_only),
  };
  let (pairs, shard_has_more, lock) = scan_shard_mvcc_window(&engine, window)
    .await
    .map_err(map_kv_to_rpc_err)?;
  if let Some((lock_key, intent)) = lock {
    return Ok(KvTxnScanResp {
      state: TXN_SCAN_LOCKED,
      lock_key,
      lock_txn_id: intent.txn_id,
      lock_start_ms: intent.start_ts.physical_ms,
      lock_start_log: intent.start_ts.logical,
      lock_primary: intent.primary_key,
      lock_expire_ms: intent.expire_ms,
      ..base
    });
  }
  let (item_li, byte_truncated) = collect_bounded_items(pairs);
  Ok(KvTxnScanResp {
    item_li,
    has_more: shard_has_more || byte_truncated,
    ..base
  })
}
