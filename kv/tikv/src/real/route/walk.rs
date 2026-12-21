//! Region grouping, predecessor lookup and range routing over the route cache.

use anydb_kv_proto::pdpb;

use super::*;
use crate::real::batch_route::pd_region;

impl TiKvClient {
  /// Groups physical keys by their region under `budget`.
  pub(in crate::real) async fn group_by_region_with(
    &self,
    key_li: Vec<Vec<u8>>,
    budget: TimeoutBudget,
  ) -> KvResult<RegionKeyMap> {
    let route_li = self.resolve_batch_with(&key_li, budget).await?;
    let mut out: RegionKeyMap = HashMap::new();
    for (key, meta) in key_li.into_iter().zip(route_li) {
      let meta = meta?;
      out
        .entry(meta.id)
        .or_insert_with(|| (meta, Vec::new()))
        .1
        .push(key);
    }
    Ok(out)
  }

  /// Groups physical keys by region in input first-appearance order under `budget`.
  pub(in crate::real) async fn group_by_region_li_with(
    &self,
    key_li: Vec<Vec<u8>>,
    budget: TimeoutBudget,
  ) -> KvResult<RegionKeyLi> {
    let route_li = self.resolve_batch_with(&key_li, budget).await?;
    let mut index_map: HashMap<u64, usize> = HashMap::new();
    let mut out: RegionKeyLi = Vec::new();
    for (key, meta) in key_li.into_iter().zip(route_li) {
      push_region_item(&mut index_map, &mut out, meta?, key);
    }
    Ok(out)
  }

  /// Groups mutations by region in input order reusing already-packed physical keys.
  pub(in crate::real) async fn group_mutation_li_with(
    &self,
    mutation_li: &[MutationEntry],
    key_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> KvResult<RegionMutationLi> {
    let route_li = self.resolve_batch_with(key_li, budget).await?;
    let mut index_map: HashMap<u64, usize> = HashMap::new();
    let mut out: RegionMutationLi = Vec::new();
    for ((entry, key), meta) in mutation_li.iter().zip(key_li).zip(route_li) {
      let mutation = kvrpcpb::Mutation {
        op: match entry.op {
          MutOp::Put => kvrpcpb::Op::Put as i32,
          MutOp::Delete => kvrpcpb::Op::Del as i32,
          MutOp::Lock => kvrpcpb::Op::Lock as i32,
          MutOp::SharedLock => kvrpcpb::Op::SharedLock as i32,
        },
        key: key.clone(),
        value: entry.value.clone(),
        assertion: entry.assertion.map_or(0, |assertion| assertion as i32),
      };
      push_region_item(&mut index_map, &mut out, meta?, mutation);
    }
    Ok(out)
  }

  /// Resident region spanning the exclusive boundary `upper` with a leader.
  fn cached_before_upper(&self, upper: &[u8]) -> Option<Rc<RegionMeta>> {
    self
      .transport
      .cache()
      .borrow()
      .find_before(upper)
      .filter(|meta| meta.has_leader())
  }

  /// Resolves the region serving the keys below `upper` under `budget`.
  ///
  /// One `QueryRegion` frame asks for both the key and its predecessor, so a
  /// descending scan boundary no longer pays two serial unary RPCs. Every
  /// returned region proves `start < upper <= end`, where an empty end key is
  /// the protocol's infinite upper bound. A leaderless, non-adjacent or
  /// uncovered reply is retried under the caller's original budget and fails
  /// explicitly once the retry policy or budget is exhausted.
  pub(in crate::real) async fn region_before_async_with(
    &self,
    upper: &[u8],
    _lower: &[u8],
    budget: TimeoutBudget,
  ) -> KvResult<Rc<RegionMeta>> {
    if let Some(meta) = self.cached_before_upper(upper) {
      return Ok(meta);
    }
    if self.retry_cfg.max_attempt == 0 {
      return Err(KvError::Flow(FlowError::RetryExhausted));
    }
    let mut bound = Vec::with_capacity(upper.len() + 16);
    encode_memcmp(upper, &mut bound);
    let pd = self.transport.pd();
    let mut attempt = 0_u32;
    loop {
      precheck(budget, Instant::now(), Some(&self.abort)).map_err(map_flow_error)?;
      if let Some(meta) = self.cached_before_upper(upper) {
        return Ok(meta);
      }
      let req = pdpb::QueryRegionRequest {
        header: None,
        need_bucket: true,
        id_li: Vec::new(),
        key_li: vec![bound.clone()],
        prev_key_li: vec![bound.clone()],
      };
      let query_res = with_budget(
        pd.query_region_with(req, budget),
        budget,
        Instant::now(),
        Some(&self.abort),
      )
      .await
      .map_err(map_flow_error)?;
      let resp = match query_res {
        Ok(resp) => resp,
        Err(error) => {
          attempt = attempt.saturating_add(1);
          if error.timeout_kind().is_some() {
            return Err(error);
          }
          let class = classify_refresh_error(&error);
          wait_retry_step(self.retry_cfg, class, attempt, budget, &self.abort, error).await?;
          continue;
        }
      };
      let key_entry = resp
        .key_id_map
        .first()
        .copied()
        .filter(|id| *id != 0)
        .and_then(|id| resp.regions_by_id.get(&id).cloned());
      let prev_entry = resp
        .prev_key_id_map
        .first()
        .copied()
        .filter(|id| *id != 0)
        .and_then(|id| resp.regions_by_id.get(&id).cloned());
      if let Some(entry) = key_entry {
        let (meta, leader_ready) = match decode_route(pd_region(entry))? {
          DecodedRoute::Ready(meta) => (meta, true),
          DecodedRoute::Leaderless(meta) => (meta, false),
        };
        let starts_before = meta.start_key.as_slice() < upper;
        let covers_upper = meta.end_key.is_empty() || upper <= meta.end_key.as_slice();
        if starts_before && covers_upper {
          if !leader_ready {
            attempt = attempt.saturating_add(1);
            self.emit_route_diag(RouteDiagEvent {
              event: "region_before_leaderless",
              key: Some(upper),
              region_id: meta.id,
              version: meta.epoch.version,
              has_leader: false,
              attempt,
            });
            wait_retry_step(
              self.retry_cfg,
              RetryClass::LeaderChanged,
              attempt,
              budget,
              &self.abort,
              KvError::RegionError("region before upper bound has no leader"),
            )
            .await?;
            continue;
          }
          let _ = self.transport.cache().borrow_mut().insert_route(meta);
          if let Some(found) = self.cached_before_upper(upper) {
            return Ok(found);
          }
          attempt = attempt.saturating_add(1);
          wait_retry_step(
            self.retry_cfg,
            RetryClass::RegionStale,
            attempt,
            budget,
            &self.abort,
            KvError::RegionError("region cache did not retain the upper bound route"),
          )
          .await?;
          continue;
        }
        if meta.start_key.as_slice() == upper {
          // The target lookup hit this region's exact start boundary, so the
          // region below it is the predecessor returned in the same frame.
          let Some(prev_entry) = prev_entry else {
            attempt = attempt.saturating_add(1);
            self.emit_route_diag(RouteDiagEvent {
              event: "get_prev_region_empty_retry",
              key: Some(upper),
              region_id: meta.id,
              version: meta.epoch.version,
              has_leader: leader_ready,
              attempt,
            });
            wait_retry_step(
              self.retry_cfg,
              RetryClass::RegionStale,
              attempt,
              budget,
              &self.abort,
              KvError::RegionError("pd returned no predecessor at region boundary"),
            )
            .await?;
            continue;
          };
          match decode_route(pd_region(prev_entry))? {
            DecodedRoute::Ready(prev) => {
              let prev_starts_before = prev.start_key.as_slice() < upper;
              let prev_covers = prev.end_key.is_empty() || upper <= prev.end_key.as_slice();
              if !prev_starts_before || !prev_covers {
                attempt = attempt.saturating_add(1);
                self.emit_route_diag(RouteDiagEvent {
                  event: "predecessor_not_adjacent_retry",
                  key: Some(upper),
                  region_id: prev.id,
                  version: prev.epoch.version,
                  has_leader: true,
                  attempt,
                });
                wait_retry_step(
                  self.retry_cfg,
                  RetryClass::RegionStale,
                  attempt,
                  budget,
                  &self.abort,
                  KvError::RegionError("predecessor does not cover the upper bound"),
                )
                .await?;
                continue;
              }
              let _ = self.transport.cache().borrow_mut().insert_route(prev);
              if let Some(found) = self.cached_before_upper(upper) {
                return Ok(found);
              }
              attempt = attempt.saturating_add(1);
              wait_retry_step(
                self.retry_cfg,
                RetryClass::RegionStale,
                attempt,
                budget,
                &self.abort,
                KvError::RegionError("region cache did not retain the predecessor route"),
              )
              .await?;
              continue;
            }
            DecodedRoute::Leaderless(prev) => {
              attempt = attempt.saturating_add(1);
              self.emit_route_diag(RouteDiagEvent {
                event: "predecessor_leaderless",
                key: Some(upper),
                region_id: prev.id,
                version: prev.epoch.version,
                has_leader: false,
                attempt,
              });
              wait_retry_step(
                self.retry_cfg,
                RetryClass::LeaderChanged,
                attempt,
                budget,
                &self.abort,
                KvError::RegionError("predecessor has no leader"),
              )
              .await?;
              continue;
            }
          }
        }
        attempt = attempt.saturating_add(1);
        self.emit_route_diag(RouteDiagEvent {
          event: "region_before_uncovered_retry",
          key: Some(upper),
          region_id: meta.id,
          version: meta.epoch.version,
          has_leader: leader_ready,
          attempt,
        });
        wait_retry_step(
          self.retry_cfg,
          RetryClass::RegionStale,
          attempt,
          budget,
          &self.abort,
          KvError::RegionError("pd region does not cover the upper bound"),
        )
        .await?;
        continue;
      }
      if let Some(prev_entry) = prev_entry {
        match decode_route(pd_region(prev_entry))? {
          DecodedRoute::Ready(prev) => {
            let prev_starts_before = prev.start_key.as_slice() < upper;
            let prev_covers = prev.end_key.is_empty() || upper <= prev.end_key.as_slice();
            if prev_starts_before && prev_covers {
              let _ = self.transport.cache().borrow_mut().insert_route(prev);
              if let Some(found) = self.cached_before_upper(upper) {
                return Ok(found);
              }
            }
          }
          DecodedRoute::Leaderless(prev) => {
            attempt = attempt.saturating_add(1);
            self.emit_route_diag(RouteDiagEvent {
              event: "predecessor_leaderless",
              key: Some(upper),
              region_id: prev.id,
              version: prev.epoch.version,
              has_leader: false,
              attempt,
            });
            wait_retry_step(
              self.retry_cfg,
              RetryClass::LeaderChanged,
              attempt,
              budget,
              &self.abort,
              KvError::RegionError("predecessor has no leader"),
            )
            .await?;
            continue;
          }
        }
      }
      attempt = attempt.saturating_add(1);
      self.emit_route_diag(RouteDiagEvent {
        event: "get_region_empty_retry",
        key: Some(upper),
        region_id: 0,
        version: 0,
        has_leader: false,
        attempt,
      });
      wait_retry_step(
        self.retry_cfg,
        RetryClass::RegionStale,
        attempt,
        budget,
        &self.abort,
        KvError::RegionError("pd returned no region covering upper bound"),
      )
      .await?;
    }
  }

  pub(in crate::real) fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    let cache = self.transport.cache().borrow();
    let Some(split_li) = cache.split_range(start, end) else {
      return Vec::new();
    };
    let mut out = Vec::new();
    for (meta, begin, end) in split_li {
      push_route_li(&mut out, &meta, begin, end);
    }
    out
  }

  /// Routes the contiguous resident prefix of `[start, end)`.
  pub(in crate::real) fn route_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
  ) -> Vec<Route> {
    let cache = self.transport.cache().borrow();
    let mut out = Vec::new();
    for (meta, begin, end) in cache.split_range_prefix(start, end, max_region) {
      push_route_li(&mut out, &meta, begin, end);
    }
    out
  }

  /// Routes the contiguous resident suffix of `[lower, upper)` in descending
  /// region order.
  pub(in crate::real) fn route_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
  ) -> Vec<Route> {
    let cache = self.transport.cache().borrow();
    let mut out = Vec::new();
    for (meta, begin, end) in cache.split_range_suffix(lower, upper, max_region) {
      let mark = out.len();
      push_route_li(&mut out, &meta, begin, end);
      // The suffix is consumed from the highest key downward, so each region's
      // bucket pieces must be reversed too.
      out[mark..].reverse();
    }
    out
  }
}

/// Appends one key or mutation into an order-preserving region bucket list.
fn push_region_item<T>(
  index_map: &mut HashMap<u64, usize>,
  out: &mut RegionGroupLi<T>,
  meta: Rc<RegionMeta>,
  item: T,
) {
  if let Some(&pos) = index_map.get(&meta.id)
    && let Some((_, bucket)) = out.get_mut(pos)
  {
    bucket.push(item);
    return;
  }
  let pos = out.len();
  index_map.insert(meta.id, pos);
  out.push((meta, vec![item]));
}
