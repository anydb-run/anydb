//! Bidirectional region cursor scans.

use std::{cell::RefCell, time::Instant};

use anydb_base::next_key;
use anydb_kv_proto::{kvrpcpb, tikvpb};

use super::{
  super::{
    TiKvClient, clamp_region_end,
    retry_mode::RequestRound,
    route::{KvRoute, pick_scan},
    step_regroup,
  },
  budget::{SCAN_REQ_BYTE_MAX, ScanProjection, scan_req_limit},
  scan::ScanOversize,
};
use crate::{
  backend::ScanReq,
  error::{KvError, KvResult},
  lock::ResolvedLockCache,
  txn::ReadMode,
};

impl TiKvClient {
  /// Scans one range under an explicit routing mode.
  ///
  /// Regions are resolved one at a time from the cursor, so a range spanning
  /// more regions than the cache capacity still completes instead of failing
  /// the `split_range` whole-range check.
  pub(in super::super) async fn scan_mode<P: ScanProjection>(
    &self,
    req: &ScanReq,
    mode: ReadMode,
  ) -> KvResult<Vec<P::Out>> {
    if req.limit == 0 {
      return Ok(Vec::new());
    }
    let range = self.keyspace.pack_range(&req.begin, &req.end);
    let mut out = Vec::new();
    let mut cursor = range.start.clone();
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let mut regrouped = 0_u32;
    let mut round = RequestRound::new(req.budget, self.abort());
    let mut oversize = ScanOversize::new();
    'region: while cursor < range.end {
      if out.len() >= req.limit as usize {
        break;
      }
      let meta = self.region_for_async_with(&cursor, req.budget).await?;
      let region_end = clamp_region_end(&meta.end_key, &range.end);
      if region_end <= cursor {
        break;
      }
      let mut region_cursor = cursor.clone();
      loop {
        let mut progressed = false;
        let taken = u32::try_from(out.len()).unwrap_or(u32::MAX);
        let remaining_limit = req.limit.saturating_sub(taken);
        if remaining_limit == 0 {
          break 'region;
        }
        let issued_limit = oversize.capped(scan_req_limit::<P>(remaining_limit, SCAN_REQ_BYTE_MAX));
        let resp: kvrpcpb::ScanResponse = match self
          .kv_retry(
            KvRoute::new(&meta, req.ts, mode)
              .regroup()
              .at(&region_cursor)
              .busy_threshold_ms(req.busy_threshold_ms),
            req.budget,
            |ctx| {
              let mut ctx = ctx;
              ctx.busy_threshold_ms = req.busy_threshold_ms;
              ctx.not_fill_cache = req.not_fill_cache;
              ctx.request_source = req.request_source.to_string();
              tikvpb::batch_req::Cmd::Scan(kvrpcpb::ScanRequest {
                context: Some(ctx),
                start_key: region_cursor.clone(),
                limit: issued_limit,
                version: req.ts,
                key_only: P::KEY_ONLY,
                reverse: false,
                end_key: region_end.clone(),
                sample_step: 0,
              })
            },
            pick_scan,
            &lock_cache,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            if oversize.retry(&error, issued_limit)? {
              continue;
            }
            step_regroup(error, &mut regrouped)?;
            // Keep the rows already read: restart from the last scanned key
            // instead of rescanning the whole region head.
            cursor = region_cursor.clone();
            continue 'region;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          cursor = region_cursor.clone();
          continue 'region;
        }
        if let Some(error) = resp.error {
          match Self::key_error(error) {
            KvError::KeyLocked(lock) => {
              let lock = *lock;
              self
                .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
                .await?;
              if !round.advance() {
                return Err(KvError::KeyLocked(Box::new(lock)));
              }
              round.pause().await?;
              continue;
            }
            other => return Err(other),
          }
        }
        // `ScanResponse` carries no execution details in the TiKV 9 KV
        // protocol, so returned pairs stand in for processed versions.
        let pair_cnt = resp.pair_li.len();
        let source = Some(req.request_source.as_str());
        let mut retry = false;
        let mut accepted_cnt = 0_u64;
        let mut accepted_byte = 0_u64;
        for pair in resp.pair_li {
          if let Some(error) = pair.error {
            match Self::key_error(error) {
              KvError::KeyLocked(lock) => {
                let lock = *lock;
                self
                  .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
                  .await?;
                if !round.advance() {
                  return Err(KvError::KeyLocked(Box::new(lock)));
                }
                round.pause().await?;
                retry = true;
                break;
              }
              other => return Err(other),
            }
          }
          region_cursor = next_key(&pair.key);
          accepted_byte = accepted_byte.saturating_add(
            u64::try_from(pair.key.len().saturating_add(pair.value.len())).unwrap_or(u64::MAX),
          );
          out.push(P::convert(&self.keyspace, &pair.key, pair.value)?);
          progressed = true;
          accepted_cnt = accepted_cnt.saturating_add(1);
        }
        if progressed {
          round = RequestRound::new(req.budget, self.abort());
          regrouped = 0;
        }
        self.record_billed_read_byte(source, accepted_byte);
        self.record_extra_read_rows(source, None, 0, accepted_cnt);
        if retry {
          continue;
        }
        self.record_usage(source, None);
        if out.len() >= req.limit as usize {
          break 'region;
        }
        if (pair_cnt as u32) < issued_limit || region_cursor >= region_end {
          break;
        }
      }
      if region_end >= range.end {
        break;
      }
      cursor = region_end;
      round = RequestRound::new(req.budget, self.abort());
      regrouped = 0;
    }
    Ok(out)
  }

  /// Scans one range in descending key order under an explicit routing mode.
  ///
  /// The upper region is located through `find_before` and every following
  /// step walks one region down, keeping only one region resident at a time.
  pub(in super::super) async fn scan_mode_reverse<P: ScanProjection>(
    &self,
    req: &ScanReq,
    mode: ReadMode,
  ) -> KvResult<Vec<P::Out>> {
    if req.limit == 0 {
      return Ok(Vec::new());
    }
    let range = self.keyspace.pack_range(&req.begin, &req.end);
    if range.start >= range.end {
      return Ok(Vec::new());
    }
    let mut upper = range.end.clone();
    let mut out = Vec::new();
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let mut regrouped = 0_u32;
    let mut round = RequestRound::new(req.budget, self.abort());
    let mut oversize = ScanOversize::new();
    'region: while range.start < upper {
      if out.len() >= req.limit as usize {
        break;
      }
      let meta = self
        .region_before_async_with(&upper, &range.start, req.budget)
        .await?;
      let region_lower = meta.start_key.clone().max(range.start.clone());
      // Route metadata may cross the keyspace bounds; the read itself stays
      // clipped to the requested keyspace range.
      let mut region_upper = upper.clone();
      if region_upper <= region_lower {
        return Err(KvError::RegionError(
          "reverse scan region does not cover upper bound",
        ));
      }
      loop {
        let mut progressed = false;
        let taken = u32::try_from(out.len()).unwrap_or(u32::MAX);
        let remaining_limit = req.limit.saturating_sub(taken);
        if remaining_limit == 0 {
          break 'region;
        }
        let issued_limit = oversize.capped(scan_req_limit::<P>(remaining_limit, SCAN_REQ_BYTE_MAX));
        let resp: kvrpcpb::ScanResponse = match self
          .kv_retry(
            KvRoute::new(&meta, req.ts, mode)
              .regroup()
              // `region_upper` is exclusive and may equal the next region's
              // start; route by an in-range key so a split retry lands on the
              // region actually holding the requested rows.
              .at(&region_lower)
              .busy_threshold_ms(req.busy_threshold_ms),
            req.budget,
            |ctx| {
              let mut ctx = ctx;
              ctx.busy_threshold_ms = req.busy_threshold_ms;
              ctx.not_fill_cache = req.not_fill_cache;
              ctx.request_source = req.request_source.to_string();
              tikvpb::batch_req::Cmd::Scan(kvrpcpb::ScanRequest {
                context: Some(ctx),
                start_key: region_upper.clone(),
                limit: issued_limit,
                version: req.ts,
                key_only: P::KEY_ONLY,
                reverse: true,
                end_key: region_lower.clone(),
                sample_step: 0,
              })
            },
            pick_scan,
            &lock_cache,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            if oversize.retry(&error, issued_limit)? {
              continue;
            }
            step_regroup(error, &mut regrouped)?;
            // Descending scan: the next attempt resumes below the last row.
            upper = region_upper.clone();
            continue 'region;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          upper = region_upper.clone();
          continue 'region;
        }
        if let Some(error) = resp.error {
          match Self::key_error(error) {
            KvError::KeyLocked(lock) => {
              let lock = *lock;
              self
                .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
                .await?;
              if !round.advance() {
                return Err(KvError::KeyLocked(Box::new(lock)));
              }
              round.pause().await?;
              continue;
            }
            other => return Err(other),
          }
        }
        // `ScanResponse` carries no execution details in the TiKV 9 KV
        // protocol, so returned pairs stand in for processed versions.
        let pair_cnt = resp.pair_li.len();
        let source = Some(req.request_source.as_str());
        let mut retry = false;
        let mut accepted_cnt = 0_u64;
        let mut accepted_byte = 0_u64;
        for pair in resp.pair_li {
          if let Some(error) = pair.error {
            match Self::key_error(error) {
              KvError::KeyLocked(lock) => {
                let lock = *lock;
                self
                  .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
                  .await?;
                if !round.advance() {
                  return Err(KvError::KeyLocked(Box::new(lock)));
                }
                round.pause().await?;
                retry = true;
                break;
              }
              other => return Err(other),
            }
          }
          region_upper = pair.key.to_vec();
          accepted_byte = accepted_byte.saturating_add(
            u64::try_from(pair.key.len().saturating_add(pair.value.len())).unwrap_or(u64::MAX),
          );
          out.push(P::convert(&self.keyspace, &pair.key, pair.value)?);
          progressed = true;
          accepted_cnt = accepted_cnt.saturating_add(1);
        }
        if progressed {
          round = RequestRound::new(req.budget, self.abort());
          regrouped = 0;
        }
        self.record_billed_read_byte(source, accepted_byte);
        self.record_extra_read_rows(source, None, 0, accepted_cnt);
        if retry {
          continue;
        }
        self.record_usage(source, None);
        if out.len() >= req.limit as usize {
          break 'region;
        }
        if (pair_cnt as u32) < issued_limit || region_upper <= region_lower {
          break;
        }
      }
      upper = region_lower;
      round = RequestRound::new(req.budget, self.abort());
      regrouped = 0;
    }
    Ok(out)
  }
}
