//! Byte-bounded ascending range scans over regions.

use core::future::Future;

use super::{
  TiKvClient,
  read::{KeyProj, PairProj, ScanProjection, scan_req_limit},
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
/// response rejected by the gRPC message limit shrinks the region request
/// limit before it reaches this layer, so an oversized page does not truncate
/// the range. A single row wider than the page is the explicit oversized-row
/// contract: it is returned alone and the next page resumes after it, while a
/// later oversized row is left unread for the next page until that page has
/// room.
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
  while row_left > 0 {
    let remaining_byte = byte_max.saturating_sub(byte_cnt);
    let chunk_limit = scan_req_limit::<P>(row_left, remaining_byte);
    let mut sub = req.clone();
    sub.begin = cursor.clone();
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

