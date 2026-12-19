//! Byte-bounded ascending range scans over regions.

use core::future::Future;

use super::{
  TiKvClient,
  read::{KeyProj, PairProj, ScanProjection},
};
use crate::{
  backend::{KeyPage, PairLi, ScanReq},
  error::KvResult,
};

/// Smallest row count of one inner scan chunk.
const SCAN_BYTE_CHUNK_MIN: u32 = 1;
/// Largest row count of one inner scan chunk issued by a byte-bounded scan.
const SCAN_BYTE_CHUNK_MAX: u32 = 128;

/// Adaptive chunk size of one byte-bounded scan.
///
/// The first chunk reads a single row to observe a real row size, and growth
/// is capped to doubling per chunk so every larger chunk is itself a probe
/// before the next increase. A larger observed row shrinks the next chunk to
/// the remaining budget divided by that row size.
struct ScanByteChunk {
  row_cnt: u32,
  max_row_byte: usize,
}

impl ScanByteChunk {
  /// Starts with the single-row probe chunk.
  fn new() -> Self {
    Self {
      row_cnt: SCAN_BYTE_CHUNK_MIN,
      max_row_byte: 0,
    }
  }

  /// Row cap of the next chunk within `row_left`.
  fn limit(&self, row_left: u32) -> u32 {
    row_left.min(self.row_cnt).max(SCAN_BYTE_CHUNK_MIN)
  }

  /// Records one observed row size.
  fn observe(&mut self, row_byte: usize) {
    self.max_row_byte = self.max_row_byte.max(row_byte);
  }

  /// Plans the next chunk after a full chunk left `remaining_byte`.
  fn plan_next(&mut self, remaining_byte: usize) {
    let fit = remaining_byte / self.max_row_byte.max(1);
    let fit_u32 =
      u32::try_from(fit).map_or(SCAN_BYTE_CHUNK_MAX, |cnt| cnt.min(SCAN_BYTE_CHUNK_MAX));
    let probe_cap = match self.row_cnt.checked_mul(2) {
      Some(cnt) => cnt,
      None => SCAN_BYTE_CHUNK_MAX,
    };
    self.row_cnt = fit_u32
      .clamp(SCAN_BYTE_CHUNK_MIN, SCAN_BYTE_CHUNK_MAX)
      .min(probe_cap.max(SCAN_BYTE_CHUNK_MIN));
  }
}

/// Runs one byte-bounded ascending scan through a caller-supplied raw fetch.
///
/// Returns the projected rows and whether the byte or row cap stopped the scan
/// before the range ended.
async fn scan_byte_chunked<P, F, Fut>(
  req: ScanReq,
  byte_max: usize,
  mut fetch: F,
) -> KvResult<(Vec<P::Out>, bool)>
where
  P: ScanProjection,
  F: FnMut(ScanReq) -> Fut,
  Fut: Future<Output = KvResult<Vec<P::Out>>>,
{
  let mut out = Vec::new();
  let mut cursor = req.begin.clone();
  let mut byte_cnt = 0_usize;
  let mut row_left = req.limit;
  let mut chunk = ScanByteChunk::new();
  let mut truncated = false;
  while row_left > 0 {
    let mut sub = req.clone();
    sub.begin = cursor.clone();
    let chunk_limit = chunk.limit(row_left);
    sub.limit = chunk_limit;
    let pair_li = fetch(sub).await?;
    if pair_li.is_empty() {
      break;
    }
    let fetch_cnt = pair_li.len();
    let mut stop = false;
    for item in pair_li {
      let row_byte = P::out_byte(&item);
      if !out.is_empty() && byte_cnt.saturating_add(row_byte) > byte_max {
        stop = true;
        break;
      }
      byte_cnt = byte_cnt.saturating_add(row_byte);
      chunk.observe(row_byte);
      cursor.clear();
      cursor.extend_from_slice(P::out_key(&item));
      cursor.push(0);
      row_left = row_left.saturating_sub(1);
      out.push(item);
    }
    if stop {
      truncated = true;
      break;
    }
    let fetch_u32 = u32::try_from(fetch_cnt).map_or(chunk_limit, |cnt| cnt.min(chunk_limit));
    if fetch_u32 < chunk_limit {
      break;
    }
    if byte_cnt >= byte_max || row_left == 0 {
      truncated = true;
      break;
    }
    chunk.plan_next(byte_max.saturating_sub(byte_cnt));
  }
  Ok((out, truncated))
}

impl TiKvClient {
  /// Scans one ascending range stopping at a key plus value byte budget.
  ///
  /// The range is fetched in bounded row chunks, so a heterogeneous set with
  /// small leading rows and large trailing rows never turns one call into an
  /// unbounded response.
  pub(super) async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<PairLi> {
    if byte_max == 0 {
      return self.scan_mode::<PairProj>(&req, req.mode).await;
    }
    let mode = req.mode;
    let (pair_li, _) = scan_byte_chunked::<PairProj, _, _>(req, byte_max, |sub| async move {
      self.scan_mode::<PairProj>(&sub, mode).await
    })
    .await?;
    Ok(pair_li)
  }

  /// Scans one ascending range returning keys within count and key byte bounds.
  pub(super) async fn scan_key_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<KeyPage> {
    if req.limit == 0 {
      return Ok(KeyPage::default());
    }
    if byte_max == 0 {
      let key_li = self.scan_mode::<KeyProj>(&req, req.mode).await?;
      let has_more = u32::try_from(key_li.len()).unwrap_or(u32::MAX) >= req.limit && req.limit > 0;
      return Ok(KeyPage { key_li, has_more });
    }
    let mode = req.mode;
    let (key_li, has_more) = scan_byte_chunked::<KeyProj, _, _>(req, byte_max, |sub| async move {
      self.scan_mode::<KeyProj>(&sub, mode).await
    })
    .await?;
    Ok(KeyPage { key_li, has_more })
  }
}

#[cfg(test)]
mod test {
  use core::cell::RefCell;
  use std::{rc::Rc, time::Instant};

  use anydb_base::TimeoutBudget;
  use hio::MockRuntime;
  use hipstr::LocalHipStr;

  use super::{PairProj, SCAN_BYTE_CHUNK_MAX, scan_byte_chunked};
  use crate::{
    backend::{PairLi, ScanReq},
    error::KvResult,
    txn::ReadMode,
  };

  fn scan_req(limit: u32) -> ScanReq {
    ScanReq {
      begin: Vec::new(),
      end: Vec::new(),
      limit,
      ts: 1,
      mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: LocalHipStr::from("test"),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    }
  }

  fn run_scan(pair_li: PairLi, req: ScanReq, byte_max: usize) -> (PairLi, Vec<u32>) {
    let limit_li = Rc::new(RefCell::new(Vec::new()));
    let record = Rc::clone(&limit_li);
    let runtime = MockRuntime::new().expect("mock runtime");
    let out = runtime.block_on(scan_byte_chunked::<PairProj, _, _>(
      req,
      byte_max,
      move |sub| {
        record.borrow_mut().push(sub.limit);
        let mut page = Vec::new();
        for (key, value) in &pair_li {
          if key.as_slice() < sub.begin.as_slice() {
            continue;
          }
          if !sub.end.is_empty() && key.as_slice() >= sub.end.as_slice() {
            break;
          }
          page.push((key.clone(), value.clone()));
          if page.len() >= sub.limit as usize {
            break;
          }
        }
        async move {
          let result: KvResult<PairLi> = Ok(page);
          result
        }
      },
    ));
    let (out, _) = out.expect("scan result");
    let limit_li = limit_li.borrow().clone();
    (out, limit_li)
  }

  fn row(idx: usize, byte_len: usize) -> (Vec<u8>, Vec<u8>) {
    let key = format!("{idx:08}").into_bytes();
    (key, vec![b'v'; byte_len])
  }

  #[test]
  fn chunk_starts_at_one_row_and_grows_by_probing() {
    let pair_li: Vec<_> = (0..100).map(|idx| row(idx, 100)).collect();
    let byte_max = 108 * 10;
    let (out, limit_li) = run_scan(pair_li, scan_req(100), byte_max);
    assert_eq!(limit_li, vec![1, 2, 4, 3]);
    assert_eq!(out.len(), 10);
    assert!(
      out
        .iter()
        .all(|(key, value)| key.len() + value.len() == 108)
    );
  }

  #[test]
  fn larger_tail_row_shrinks_the_next_chunk() {
    let mut pair_li = vec![row(0, 2)];
    pair_li.extend((1..20).map(|idx| row(idx, 1_000)));
    let byte_max = 2_500;
    let (out, limit_li) = run_scan(pair_li, scan_req(100), byte_max);
    assert_eq!(limit_li, vec![1, 2, 1]);
    assert_eq!(out.len(), 3);
    assert_eq!(out[0].1.len(), 2);
    assert_eq!(out[1].1.len(), 1_000);
    assert_eq!(out[2].1.len(), 1_000);
  }

  #[test]
  fn sudden_oversized_row_after_observation_is_clipped_to_byte_max() {
    let mut pair_li = vec![row(0, 100)];
    pair_li.push(row(1, 100_000));
    pair_li.push(row(2, 10));
    let byte_max = 1_000;
    let (out, limit_li) = run_scan(pair_li, scan_req(100), byte_max);
    assert_eq!(limit_li, vec![1, 2]);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].0, row(0, 0).0);
    let byte_cnt: usize = out
      .iter()
      .map(|(key, value)| key.len().saturating_add(value.len()))
      .sum();
    assert!(
      byte_cnt <= byte_max,
      "returned row carried {byte_cnt} bytes over byte_max {byte_max}"
    );
  }

  #[test]
  fn first_oversized_row_is_kept_within_one_chunk() {
    let pair_li = vec![row(0, 4_000), row(1, 10)];
    let (out, limit_li) = run_scan(pair_li, scan_req(100), 1_000);
    assert_eq!(limit_li, vec![1]);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].1.len(), 4_000);
  }

  #[test]
  fn chunk_count_never_exceeds_the_hard_ceiling() {
    let pair_li: Vec<_> = (0..400).map(|idx| row(idx, 1)).collect();
    let (out, limit_li) = run_scan(pair_li, scan_req(400), 10_000);
    assert!(limit_li.iter().all(|limit| *limit <= SCAN_BYTE_CHUNK_MAX));
    assert_eq!(out.len(), 400);
  }
}
