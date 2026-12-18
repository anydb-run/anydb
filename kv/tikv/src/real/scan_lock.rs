//! Single-region paginated `ScanLock` RPC implementation.

use std::cell::RefCell;

use anydb_base::FlowError;
use anydb_kv_proto::{kvrpcpb, tikvpb};

use super::{
  TiKvClient, clamp_region_end,
  route::{KvRoute, pick_scan_lock, with_source},
  step_regroup,
};
use crate::{
  backend::{ScanLockPage, ScanLockReq, ScanLockResp, locked_key_entry_cnt},
  error::{KvError, KvResult, LockedKey},
  lock::ResolvedLockCache,
  txn::ReadMode,
};

impl TiKvClient {
  /// Scans one page of unresolved locks inside the region covering `req.start`.
  ///
  /// The request always targets the region leader (`ReadMode::Leader`) with
  /// `not_fill_cache = true` and clamps the range strictly to `[prefix, end_key)`
  /// of the configured API v2 keyspace.
  pub(super) async fn scan_lock_impl(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    if let Some(kind) = req.budget.expired_kind(req.now) {
      return Err(KvError::Timeout(kind));
    }
    if self.abort.is_aborted() {
      return Err(KvError::Flow(FlowError::Canceled));
    }
    if req.limit == 0 {
      return Ok(ScanLockResp {
        region_end: req.end,
        ..Default::default()
      });
    }
    let range = self.keyspace.pack_range(&req.start, &req.end);
    if range.start >= range.end {
      return Ok(ScanLockResp {
        region_end: req.end,
        ..Default::default()
      });
    }
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let mut regrouped = 0_u32;
    loop {
      let meta = self.region_for_async_with(&range.start, req.budget).await?;
      let clamped = clamp_region_end(&meta.end_key, &range.end);
      if clamped <= range.start {
        return Ok(ScanLockResp {
          region_end: req.end,
          ..Default::default()
        });
      }
      let resp: kvrpcpb::ScanLockResponse = match self
        .kv_retry(
          KvRoute::new(&meta, 0, ReadMode::Leader)
            .regroup()
            .at(&range.start),
          req.budget,
          |mut ctx| {
            ctx.not_fill_cache = true;
            let ctx = with_source(ctx, req.request_source.as_deref());
            tikvpb::batch_req::Cmd::ScanLock(kvrpcpb::ScanLockRequest {
              context: Some(ctx),
              max_version: req.max_version,
              start_key: range.start.clone(),
              limit: req.limit,
              end_key: clamped.clone(),
            })
          },
          pick_scan_lock,
          &lock_cache,
        )
        .await
      {
        Ok(resp) => resp,
        Err(error) => {
          step_regroup(error, &mut regrouped)?;
          continue;
        }
      };
      if let Some(error) = resp.region_error {
        step_regroup(self.region_error(&meta, error), &mut regrouped)?;
        continue;
      }
      self.record_usage(req.request_source.as_deref(), None);
      if let Some(error) = resp.error {
        match Self::key_error(error) {
          KvError::KeyLocked(lock) => {
            return req.build_page(ScanLockPage {
              keyspace: &self.keyspace,
              raw_li: vec![*lock],
              physical_start: &range.start,
              physical_end: &clamped,
              region_id: meta.id,
              hit_server_limit: true,
            });
          }
          other => return Err(other),
        }
      }
      let raw_li: Vec<LockedKey> = resp.lock_li.iter().map(LockedKey::from_info).collect();
      let raw_entry_cnt: usize = raw_li.iter().map(locked_key_entry_cnt).sum();
      let hit_server_limit = raw_entry_cnt >= usize::try_from(req.limit).unwrap_or(usize::MAX);
      return req.build_page(ScanLockPage {
        keyspace: &self.keyspace,
        raw_li,
        physical_start: &range.start,
        physical_end: &clamped,
        region_id: meta.id,
        hit_server_limit,
      });
    }
  }
}
