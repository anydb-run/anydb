//! Byte-bounded ascending range scans over regions.

use core::future::Future;

use super::{
  TiKvClient,
  read::{
    KeyProj, PairProj, SCAN_REQ_ROW_MAX, ScanProjection, is_message_too_large, scan_req_limit,
    scan_response_too_large,
  },
};
use crate::{
  backend::{KeyPage, PairLi, ScanReq},
  error::KvResult,
};

/// Runs one byte-bounded ascending scan through a caller-supplied raw fetch.
///
/// Each request row count is derived from the projection's proven row width
/// ceiling and the byte budget still free in this page; a projection with an
/// unbounded value uses the fixed request batch. Received rows release bytes
/// from the page and the next request continues with what remains. A
/// response rejected by the gRPC message limit halves the request limit until
/// one row, so an oversized page shrinks instead of truncating the range. A
/// single row wider than the page is the explicit oversized-row contract: it
/// is returned alone and the next page resumes after it, while a later
/// oversized row is left unread for the next page until that page has room.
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
  let mut truncated = false;
  let mut row_cap = SCAN_REQ_ROW_MAX;
  while row_left > 0 {
    let remaining_byte = byte_max.saturating_sub(byte_cnt);
    let mut chunk_limit = scan_req_limit::<P>(row_left, remaining_byte).min(row_cap);
    let pair_li = loop {
      let mut sub = req.clone();
      sub.begin = cursor.clone();
      sub.limit = chunk_limit;
      match fetch(sub).await {
        Ok(pair_li) => break pair_li,
        Err(error) if is_message_too_large(&error) => {
          if chunk_limit <= 1 {
            return Err(scan_response_too_large());
          }
          chunk_limit = (chunk_limit / 2).max(1);
          row_cap = chunk_limit;
        }
        Err(error) => return Err(error),
      }
    };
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
    if row_left == 0 || byte_cnt >= byte_max {
      truncated = true;
      break;
    }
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
  use anydb_grpc::GrpcError;
  use hio::MockRuntime;
  use hipstr::LocalHipStr;

  use super::{KeyProj, PairProj, scan_byte_chunked, scan_req_limit};
  use super::super::read::{SCAN_REQ_BYTE_MAX, SCAN_REQ_ROW_MAX, SCAN_RESPONSE_TOO_LARGE};
  use crate::{
    backend::{PairLi, ScanReq},
    error::{KvError, KvResult},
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

  fn run_key_scan(key_li: Vec<Vec<u8>>, req: ScanReq, byte_max: usize) -> (Vec<Vec<u8>>, Vec<u32>) {
    let limit_li = Rc::new(RefCell::new(Vec::new()));
    let record = Rc::clone(&limit_li);
    let runtime = MockRuntime::new().expect("mock runtime");
    let out = runtime.block_on(scan_byte_chunked::<KeyProj, _, _>(
      req,
      byte_max,
      move |sub| {
        record.borrow_mut().push(sub.limit);
        let page: Vec<Vec<u8>> = key_li
          .iter()
          .filter(|key| {
            key.as_slice() >= sub.begin.as_slice()
              && (sub.end.is_empty() || key.as_slice() < sub.end.as_slice())
          })
          .take(sub.limit as usize)
          .cloned()
          .collect();
        async move {
          let result: KvResult<Vec<Vec<u8>>> = Ok(page);
          result
        }
      },
    ));
    let (out, _) = out.expect("scan result");
    let limit_li = limit_li.borrow().clone();
    (out, limit_li)
  }

  #[test]
  fn pair_scan_requests_a_bounded_batch_and_releases_received_bytes() {
    let pair_li: Vec<_> = (0..100).map(|idx| row(idx, 100)).collect();
    let byte_max = 108 * 10;
    let (out, limit_li) = run_scan(pair_li, scan_req(100), byte_max);
    assert_eq!(limit_li, vec![100]);
    assert_eq!(out.len(), 10);
    assert!(
      out
        .iter()
        .all(|(key, value)| key.len() + value.len() == 108)
    );
  }

  #[test]
  fn narrow_then_wide_rows_stop_at_the_page_byte_budget() {
    let mut pair_li = vec![row(0, 2)];
    pair_li.extend((1..20).map(|idx| row(idx, 1_000)));
    let (out, limit_li) = run_scan(pair_li, scan_req(100), 2_500);
    assert_eq!(limit_li, vec![100]);
    assert_eq!(out.len(), 3);
    assert_eq!(out[0].1.len(), 2);
    assert_eq!(out[1].1.len(), 1_000);
    assert_eq!(out[2].1.len(), 1_000);
  }

  #[test]
  fn first_oversized_row_is_returned_alone() {
    let pair_li = vec![row(0, 4_000), row(1, 10)];
    let (out, limit_li) = run_scan(pair_li, scan_req(100), 1_000);
    assert_eq!(limit_li, vec![100]);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].1.len(), 4_000);
  }

  #[test]
  fn later_oversized_row_is_left_for_the_next_page() {
    let pair_li = vec![row(0, 100), row(1, 100_000), row(2, 10)];
    let (page1, limit1) = run_scan(pair_li.clone(), scan_req(100), 1_000);
    assert_eq!(limit1, vec![100]);
    assert_eq!(page1.len(), 1);
    assert_eq!(page1[0].0, row(0, 0).0);

    let mut req2 = scan_req(100);
    req2.begin = page1[0].0.clone();
    req2.begin.push(0);
    let (page2, limit2) = run_scan(pair_li.clone(), req2, 1_000);
    assert_eq!(limit2, vec![100]);
    assert_eq!(page2.len(), 1);
    assert_eq!(page2[0].0, row(1, 0).0);
    assert_eq!(page2[0].1.len(), 100_000);

    let mut req3 = scan_req(100);
    req3.begin = page2[0].0.clone();
    req3.begin.push(0);
    let (page3, _) = run_scan(pair_li, req3, 1_000);
    assert_eq!(page3, vec![row(2, 10)]);
  }

  #[test]
  fn too_large_response_halves_the_request_limit() {
    let pair_li: Vec<_> = (0..40).map(|idx| row(idx, 100)).collect();
    let limit_li = Rc::new(RefCell::new(Vec::new()));
    let record = Rc::clone(&limit_li);
    let runtime = MockRuntime::new().expect("mock runtime");
    let out = runtime.block_on(scan_byte_chunked::<PairProj, _, _>(
      scan_req(40),
      usize::MAX,
      move |sub| {
        record.borrow_mut().push(sub.limit);
        let pair_li = pair_li.clone();
        let too_large = sub.limit > 8;
        async move {
          if too_large {
            return Err(KvError::Grpc(GrpcError::Protocol("message too large")));
          }
          let page: PairLi = pair_li
            .iter()
            .filter(|(key, _)| key.as_slice() >= sub.begin.as_slice())
            .take(sub.limit as usize)
            .cloned()
            .collect();
          Ok(page)
        }
      },
    ));
    let (out, _) = out.expect("halved scan result");
    assert_eq!(out.len(), 40);
    let limit_li = limit_li.borrow().clone();
    assert_eq!(&limit_li[..4], &[40, 20, 10, 5]);
    assert!(
      limit_li[3..].iter().all(|limit| *limit == 5),
      "limits after halving: {limit_li:?}"
    );
  }

  #[test]
  fn too_large_response_at_one_row_returns_explicit_error() {
    let limit_li = Rc::new(RefCell::new(Vec::new()));
    let record = Rc::clone(&limit_li);
    let runtime = MockRuntime::new().expect("mock runtime");
    let result = runtime.block_on(scan_byte_chunked::<PairProj, _, _>(
      scan_req(40),
      usize::MAX,
      move |sub| {
        record.borrow_mut().push(sub.limit);
        async move {
          let result: KvResult<PairLi> =
            Err(KvError::Grpc(GrpcError::Protocol("message too large")));
          result
        }
      },
    ));
    let error = result.expect_err("one-row response above the limit must fail");
    assert!(
      matches!(
        error,
        KvError::Grpc(GrpcError::Protocol(msg)) if msg == SCAN_RESPONSE_TOO_LARGE
      ),
      "unexpected error: {error:?}"
    );
    assert_eq!(
      limit_li.borrow().as_slice(),
      &[40, 20, 10, 5, 2, 1],
      "the limit must halve down to one row before failing"
    );
  }

  #[test]
  fn key_scan_uses_proven_key_width_bound_not_observed_rows() {
    let max_key_row = 8 * 1024;
    let expected_limit = u32::try_from((SCAN_REQ_BYTE_MAX - 4 * 1024) / (max_key_row + 64))
      .expect("limit fits u32");
    assert_eq!(
      scan_req_limit::<KeyProj>(u32::MAX, SCAN_REQ_BYTE_MAX),
      expected_limit
    );
    assert_eq!(
      scan_req_limit::<PairProj>(u32::MAX, SCAN_REQ_BYTE_MAX),
      SCAN_REQ_ROW_MAX
    );

    let mut key_li: Vec<Vec<u8>> = (0..200)
      .map(|idx| format!("{idx:08}").into_bytes())
      .collect();
    key_li.extend((200..300).map(|idx| {
      let mut key = format!("{idx:08}").into_bytes();
      key.resize(max_key_row, b'k');
      key
    }));
    let (out, limit_li) = run_key_scan(key_li.clone(), scan_req(300), SCAN_REQ_BYTE_MAX);
    assert_eq!(limit_li[0], expected_limit);
    assert!(limit_li.iter().all(|limit| *limit <= expected_limit));
    assert_eq!(out.len(), key_li.len());
    let byte_cnt: usize = out.iter().map(Vec::len).sum();
    assert!(byte_cnt <= SCAN_REQ_BYTE_MAX);
  }
}
