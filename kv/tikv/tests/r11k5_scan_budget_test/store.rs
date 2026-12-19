//! Storage response fixture for the r11k5 scan budget tests.

use std::{cell::Cell, error::Error, rc::Rc};

use anydb_kv_proto::{
  errorpb,
  kvrpcpb::{self, KeyError, LockInfo, ScanResponse},
  metapb::Region,
  tikvpb::{BatchResp, batch_req, batch_resp},
};
use prost::Message;

use super::{
  PairLi, ScanLog, ScanPacket,
  batch_h2::{MockBatchStore, ok_batch_resp, spawn_batch_store},
};

fn scan_rows(dataset: &PairLi, scan: &kvrpcpb::ScanRequest) -> Vec<kvrpcpb::KvPair> {
  let mut rows: Vec<_> = dataset
    .iter()
    .filter(|(key, _)| {
      if scan.reverse {
        (scan.end_key.is_empty() || key.as_slice() >= scan.end_key.as_slice())
          && (scan.start_key.is_empty() || key.as_slice() < scan.start_key.as_slice())
      } else {
        key.as_slice() >= scan.start_key.as_slice()
          && (scan.end_key.is_empty() || key.as_slice() < scan.end_key.as_slice())
      }
    })
    .cloned()
    .collect();
  if scan.reverse {
    rows.sort_by(|left, right| right.0.cmp(&left.0));
  } else {
    rows.sort_by(|left, right| left.0.cmp(&right.0));
  }
  rows.truncate(scan.limit as usize);
  rows
    .into_iter()
    .map(|(key, value)| kvrpcpb::KvPair {
      key,
      value: if scan.key_only { Vec::new() } else { value },
      ..kvrpcpb::KvPair::default()
    })
    .collect()
}

fn record_scan_resp(log: &Rc<ScanLog>, scan: &kvrpcpb::ScanRequest, resp: ScanResponse) -> BatchResp {
  let row_byte = resp
    .pair_li
    .iter()
    .map(|pair| pair.key.len().saturating_add(pair.value.len()))
    .sum();
  let resp_byte = resp.encoded_len();
  log.push(ScanPacket {
    region_id: scan.context.as_ref().map_or(0, |ctx| ctx.region_id),
    limit: scan.limit,
    key_only: scan.key_only,
    reverse: scan.reverse,
    row_cnt: resp.pair_li.len(),
    row_byte,
    resp_byte,
  });
  BatchResp {
    cmd: Some(batch_resp::Cmd::Scan(resp)),
  }
}

pub(super) fn spawn_scan_store(
  dataset: Rc<PairLi>,
  log: Rc<ScanLog>,
) -> Result<MockBatchStore, Box<dyn Error>> {
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let log = Rc::clone(&log);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      let pair_li = scan_rows(&dataset, scan);
      let resp = ScanResponse {
        pair_li,
        ..ScanResponse::default()
      };
      record_scan_resp(&log, scan, resp)
    })
  }))
}

pub(super) fn spawn_row_capped_scan_store(
  dataset: Rc<PairLi>,
  log: Rc<ScanLog>,
  row_max: usize,
) -> Result<MockBatchStore, Box<dyn Error>> {
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let log = Rc::clone(&log);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      let mut pair_li = scan_rows(&dataset, scan);
      pair_li.truncate(row_max);
      let resp = ScanResponse {
        pair_li,
        ..ScanResponse::default()
      };
      record_scan_resp(&log, scan, resp)
    })
  }))
}

pub(super) fn spawn_split_retry_store(
  dataset: Rc<PairLi>,
  log: Rc<ScanLog>,
  current_region_li: Vec<Region>,
) -> Result<MockBatchStore, Box<dyn Error>> {
  let first = Rc::new(Cell::new(true));
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let log = Rc::clone(&log);
    let first = Rc::clone(&first);
    let current_region_li = current_region_li.clone();
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      if first.replace(false) {
        let resp = ScanResponse {
          region_error: Some(Box::new(errorpb::Error {
            epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
              current_region_li,
            })),
            ..errorpb::Error::default()
          })),
          ..ScanResponse::default()
        };
        return record_scan_resp(&log, scan, resp);
      }
      let pair_li = scan_rows(&dataset, scan);
      let resp = ScanResponse {
        pair_li,
        ..ScanResponse::default()
      };
      record_scan_resp(&log, scan, resp)
    })
  }))
}

pub(super) fn spawn_lock_retry_store(
  dataset: Rc<PairLi>,
  log: Rc<ScanLog>,
) -> Result<MockBatchStore, Box<dyn Error>> {
  let first = Rc::new(Cell::new(true));
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let log = Rc::clone(&log);
    let first = Rc::clone(&first);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      if first.replace(false) {
        let mut rows = scan_rows(&dataset, scan);
        let key = rows.first().map_or_else(Vec::new, |row| row.key.clone());
        let lock = kvrpcpb::KvPair {
          key: key.clone(),
          error: Some(Box::new(KeyError {
            locked: Some(Box::new(LockInfo {
              primary_lock: key.clone(),
              lock_version: 5,
              key,
              lock_ttl: 1_000,
              txn_size: 1,
              lock_type: 0,
              lock_for_update_ts: 0,
              use_async_commit: true,
              min_commit_ts: 100,
              secondary_li: Vec::new(),
              duration_to_last_update_ms: 0,
              shared_lock_li: Vec::new(),
              is_txn_file: false,
            })),
            ..KeyError::default()
          })),
          ..kvrpcpb::KvPair::default()
        };
        rows.clear();
        return record_scan_resp(
          &log,
          scan,
          ScanResponse {
            pair_li: vec![lock],
            ..ScanResponse::default()
          },
        );
      }
      let pair_li = scan_rows(&dataset, scan);
      record_scan_resp(
        &log,
        scan,
        ScanResponse {
          pair_li,
          ..ScanResponse::default()
        },
      )
    })
  }))
}
