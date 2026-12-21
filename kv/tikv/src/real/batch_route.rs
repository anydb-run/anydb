//! Point routing over PD 9 BatchScanRegions.

use std::{rc::Rc, time::Instant};

use anydb_base::{FlowError, TimeoutBudget, precheck};
use anydb_kv_proto::{pdpb, pdpb::PdRegion};
use anydb_tuple::encode_memcmp;

use super::{
  TiKvClient, decode_region_bound,
  route_refresh::{RouteDiagEvent, classify_refresh_error, map_flow_error, wait_retry_step},
};
use crate::{
  error::{KvError, KvResult},
  region::{BucketMeta, PREFETCH_REGION_CNT, RegionMeta, RouteInsert},
  retry::RetryClass,
};

/// Bound the combined encoded point boundaries per PD request.
const BOUNDARY_BYTES: usize = 512 * 1024;

/// Deduplicated raw keys, encoded keys and covered miss count of one frame.
type QueryBatch = (Vec<Vec<u8>>, Vec<Vec<u8>>, usize);

/// Decoded route entry returned by PD.
pub(super) enum DecodedRoute {
  /// Region has an elected leader (`store_id != 0`) and can serve requests.
  Ready(RegionMeta),
  /// Region is transiently electing a leader (`leader` absent or `store_id == 0`).
  Leaderless(RegionMeta),
}

pub(super) fn decode_route(entry: PdRegion) -> KvResult<DecodedRoute> {
  let region = entry
    .region
    .ok_or(KvError::RegionError("missing PD region"))?;
  // PD 9 omits `leader` or sets `store_id == 0` while the region is electing a leader.
  let leader = entry.leader.filter(|peer| peer.store_id != 0);
  let has_leader = leader.is_some();
  let mut meta = RegionMeta::from_pd_owned(region, leader);
  meta.start_key = decode_region_bound(&meta.start_key)?;
  meta.end_key = decode_region_bound(&meta.end_key)?;
  meta.bucket = entry.bucket.as_ref().map(BucketMeta::from_pd).transpose()?;
  if has_leader {
    Ok(DecodedRoute::Ready(meta))
  } else {
    Ok(DecodedRoute::Leaderless(meta))
  }
}

/// Assigns contiguous covered keys starting at `miss_li[*pos]` to `meta`.
fn assign_prefix(
  miss_li: &[(&[u8], usize)],
  pos: &mut usize,
  route_li: &mut [Option<Rc<RegionMeta>>],
  meta: &Rc<RegionMeta>,
) -> bool {
  let start = *pos;
  while let Some(&(key, idx)) = miss_li.get(*pos)
    && meta.contains(key)
  {
    route_li[idx] = Some(Rc::clone(meta));
    *pos += 1;
  }
  *pos > start
}

/// Builds one QueryRegion key frame from the sorted miss list.
///
/// Returns the deduplicated raw keys, their memcomparable encodings, and how
/// many leading miss entries the frame covers.
fn build_query_batch(miss_li: &[(&[u8], usize)]) -> QueryBatch {
  let mut raw_li = Vec::new();
  let mut key_li = Vec::new();
  let mut bytes = 0_usize;
  let mut previous: Option<&[u8]> = None;
  let mut count = 0_usize;
  for &(key, _) in miss_li {
    if previous != Some(key) {
      let size = (key.len() / 8 + 1) * 18 + 1;
      if key_li.len() == PREFETCH_REGION_CNT as usize || bytes + size > BOUNDARY_BYTES {
        break;
      }
      let mut encoded = Vec::with_capacity(key.len() + key.len() / 8 + 9);
      encode_memcmp(key, &mut encoded);
      key_li.push(encoded);
      raw_li.push(key.to_vec());
      bytes += size;
      previous = Some(key);
    }
    count += 1;
  }
  (raw_li, key_li, count.max(1))
}

/// Converts one QueryRegion entry into the shared PD region shape.
pub(super) fn pd_region(entry: pdpb::RegionResponse) -> pdpb::PdRegion {
  pdpb::PdRegion {
    region: entry.region,
    leader: entry.leader,
    down_peer_li: entry.down_peer_li,
    pending_peer_li: entry.pending_peer_li,
    bucket: entry.bucket,
  }
}

impl TiKvClient {
  /// Pin hits before any await. Only misses are sorted and sent to PD.
  /// The owning iterator preserves input order and duplicate positions.
  pub(super) async fn resolve_batch(
    &self,
    key_ref_li: &[Vec<u8>],
  ) -> KvResult<impl Iterator<Item = KvResult<Rc<RegionMeta>>> + use<>> {
    self
      .resolve_batch_with(key_ref_li, TimeoutBudget::empty())
      .await
  }

  /// Resolves a batch of physical keys under `budget` and the client abort token,
  /// retrying transient leaderless or uncovered PD replies with bounded backoff.
  pub(super) async fn resolve_batch_with(
    &self,
    key_ref_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> KvResult<impl Iterator<Item = KvResult<Rc<RegionMeta>>> + use<>> {
    let mut route_li = Vec::with_capacity(key_ref_li.len());
    let mut miss_li = Vec::new();
    {
      let cache = self.cache().borrow();
      for (idx, key) in key_ref_li.iter().enumerate() {
        let route = cache
          .find(key)
          .filter(|meta| meta.contains(key) && meta.has_leader());
        if route.is_none() {
          miss_li.push((key.as_slice(), idx));
        }
        route_li.push(route);
      }
    }
    miss_li.sort_unstable_by_key(|&(key, _)| key);
    let max_attempt = self.retry_cfg.max_attempt;
    if !miss_li.is_empty() && max_attempt == 0 {
      return Err(KvError::Flow(FlowError::RetryExhausted));
    }
    let mut gap_attempt = 0_u32;
    while let Some(&(first, _)) = miss_li.first() {
      precheck(budget, Instant::now(), Some(&self.abort)).map_err(map_flow_error)?;
      let (raw_li, key_li, batch_end) = build_query_batch(&miss_li);
      if key_li.len() <= 1 {
        let remain = max_attempt.saturating_sub(gap_attempt).max(1);
        let meta = self.region_for_async_bounded(first, budget, remain).await?;
        let mut pos = 0;
        assign_prefix(&miss_li, &mut pos, &mut route_li, &meta);
        if pos == 0 {
          return Err(KvError::RegionError("PD did not cover all requested keys"));
        }
        miss_li.drain(..pos);
        gap_attempt = 0;
        continue;
      }
      let req = pdpb::QueryRegionRequest {
        header: None,
        need_bucket: true,
        id_li: Vec::new(),
        key_li,
        prev_key_li: Vec::new(),
      };
      let query_res = self.transport.pd().query_region_with(req, budget).await;
      let resp = match query_res {
        Ok(resp) => resp,
        Err(error) => {
          if error.timeout_kind().is_some() || !classify_refresh_error(&error).is_retryable() {
            return Err(error);
          }
          gap_attempt = gap_attempt.saturating_add(1);
          self.emit_route_diag(RouteDiagEvent {
            event: "batch_pd_error_retry",
            key: Some(first),
            region_id: 0,
            version: 0,
            has_leader: false,
            attempt: gap_attempt,
          });
          if gap_attempt >= max_attempt {
            return Err(error);
          }
          wait_retry_step(
            self.retry_cfg,
            classify_refresh_error(&error),
            gap_attempt,
            budget,
            &self.abort,
            error,
          )
          .await?;
          continue;
        }
      };
      let mut pos = 0_usize;
      let mut saw_leaderless = false;
      let mut saw_stale = false;
      let mut diag_region_id = 0_u64;
      let mut diag_version = 0_u64;
      let mut extra_li: Vec<Rc<RegionMeta>> = Vec::new();
      {
        let mut cache = self.cache().borrow_mut();
        for (key_idx, raw_key) in raw_li.iter().enumerate() {
          let id = resp.key_id_map.get(key_idx).copied().unwrap_or(0);
          let entry = if id == 0 {
            None
          } else {
            resp.regions_by_id.get(&id).cloned()
          };
          let Some(entry) = entry else {
            if pos < batch_end {
              let key = raw_key.as_slice();
              if let Some(meta) = cache
                .find(key)
                .filter(|meta| meta.contains(key) && meta.has_leader())
                && !assign_prefix(&miss_li, &mut pos, &mut route_li, &meta)
              {
                extra_li.push(meta);
              }
            }
            continue;
          };
          match decode_route(pd_region(entry))? {
            DecodedRoute::Ready(meta) => {
              let region_id = meta.id;
              let version = meta.epoch.version;
              let cached = match cache.insert_route(meta) {
                RouteInsert::Inserted(cached) => cached,
                RouteInsert::RejectedStale(cached_old) => {
                  saw_stale = true;
                  diag_region_id = region_id;
                  diag_version = version;
                  self.emit_route_diag(RouteDiagEvent {
                    event: "batch_stale_snapshot",
                    key: Some(first),
                    region_id,
                    version,
                    has_leader: true,
                    attempt: gap_attempt.saturating_add(1),
                  });
                  cached_old
                }
              };
              if cached.has_leader() && !assign_prefix(&miss_li, &mut pos, &mut route_li, &cached) {
                extra_li.push(cached);
              }
            }
            DecodedRoute::Leaderless(meta) => {
              saw_leaderless = true;
              if diag_region_id == 0 || meta.contains(first) {
                diag_region_id = meta.id;
                diag_version = meta.epoch.version;
              }
              self.emit_route_diag(RouteDiagEvent {
                event: "batch_leaderless",
                key: miss_li.get(pos).map(|&(k, _)| k),
                region_id: meta.id,
                version: meta.epoch.version,
                has_leader: false,
                attempt: gap_attempt.saturating_add(1),
              });
            }
          }
        }
        if pos < batch_end {
          // Secondary cache and in-batch verification for any uncovered tail or
          // stale-snapshot interception.
          let mut unresolved = Vec::with_capacity(miss_li.len().saturating_sub(pos));
          let mut batch_unresolved = 0_usize;
          for (offset, &(key, idx)) in miss_li[pos..].iter().enumerate() {
            let resolved = cache
              .find(key)
              .filter(|meta| meta.contains(key) && meta.has_leader())
              .or_else(|| {
                extra_li
                  .iter()
                  .find(|meta| meta.contains(key) && meta.has_leader())
                  .cloned()
              });
            if let Some(meta) = resolved {
              route_li[idx] = Some(meta);
            } else {
              if pos + offset < batch_end {
                batch_unresolved += 1;
              }
              unresolved.push((key, idx));
            }
          }
          miss_li = unresolved;
          if batch_unresolved == 0 {
            if saw_stale {
              self.emit_route_diag(RouteDiagEvent {
                event: "batch_stale_cache_covered",
                key: Some(first),
                region_id: diag_region_id,
                version: diag_version,
                has_leader: true,
                attempt: gap_attempt.saturating_add(1),
              });
            }
            gap_attempt = 0;
            continue;
          }
        } else {
          miss_li.drain(..pos);
          gap_attempt = 0;
          continue;
        }
      }
      gap_attempt = gap_attempt.saturating_add(1);
      let gap_key = miss_li.first().map(|&(k, _)| k);
      self.emit_route_diag(RouteDiagEvent {
        event: if saw_leaderless {
          "batch_gap_leaderless_retry"
        } else if saw_stale {
          "batch_gap_stale_retry"
        } else {
          "batch_gap_retry"
        },
        key: gap_key,
        region_id: diag_region_id,
        version: diag_version,
        has_leader: !saw_leaderless,
        attempt: gap_attempt,
      });
      let gap_err = if saw_leaderless {
        KvError::RegionError("region has no leader")
      } else {
        KvError::RegionError("PD did not cover all requested keys")
      };
      let class = if saw_leaderless {
        RetryClass::LeaderChanged
      } else {
        RetryClass::RegionStale
      };
      wait_retry_step(
        self.retry_cfg,
        class,
        gap_attempt,
        budget,
        &self.abort,
        gap_err,
      )
      .await?;
    }
    Ok(
      route_li
        .into_iter()
        .map(|meta| meta.ok_or(KvError::RegionError("missing point route"))),
    )
  }
}
