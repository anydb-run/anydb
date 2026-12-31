//! Bounded per-shard cursor buffers merged through a loser tree for leased scans.

use anydb_cluster_route::RouteTarget;
use anydb_spi_kv::KvPair;
use hio_exec::sleep;
use hio_rpc::{CallBudget, RpcConn};
use hio_trait::UdpDriver;
use hlc_clock::{HlcTs, WallClock};

use super::{
  super::{
    ClusterTxnCoord, INTENT_RESOLVE_MAX_RETRY, IntentLockRef,
    cursor::ScanBinding,
    read_scan::{LOCK_BACKOFF_GUARD, LOCK_BACKOFF_POLICY, LOCK_BACKOFF_RETRY_MAX},
    scan_merge::{
      BufferedNext, SCAN_CONCURRENT_BATCH_MAX, ShardMergeState, initial_shard_limit, join_bounded,
      refill_shard_limit,
    },
  },
  LeasedScanCursor,
};
use crate::{
  KvLocalStore, KvRpcErr,
  proto::{KV_WIRE_VERSION, KvTxnScanResp, TXN_SCAN_LOCKED, TXN_SCAN_OK},
  proto_reader::{KvReaderLease, KvTxnScanLeasedReq},
};

/// Per-shard leased scan request issued by the merge cursor and one-page scan path.
pub(super) struct ScanFetchReq {
  pub(super) target: RouteTarget,
  pub(super) lease: KvReaderLease,
  pub(super) start: Vec<u8>,
  pub(super) end: Vec<u8>,
  pub(super) reverse: bool,
  pub(super) key_only: bool,
  pub(super) limit: u32,
}

/// Runs one leased shard scan, resolving encountered intents before returning the page.
pub(super) async fn fetch_leased_scan<D, S, W, C>(
  coord: &ClusterTxnCoord<D, S, W, C>,
  req: ScanFetchReq,
  budget: CallBudget,
) -> Result<KvTxnScanResp, KvRpcErr>
where
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
{
  let mut lock_backoff_cnt = 0_u32;
  for _ in 0..INTENT_RESOLVE_MAX_RETRY {
    if budget.is_expired() {
      return Err(KvRpcErr::Timeout);
    }
    let scan_req = KvTxnScanLeasedReq {
      wire_ver: KV_WIRE_VERSION,
      lease: req.lease,
      start: req.start.clone(),
      end: req.end.clone(),
      reverse: req.reverse,
      key_only: req.key_only,
      limit: req.limit,
    };
    let resp = coord
      .client
      .txn_scan_leased_with_budget(req.target, scan_req, budget)
      .await?;
    if resp.state == TXN_SCAN_OK {
      return Ok(resp);
    }
    if resp.state != TXN_SCAN_LOCKED {
      return Err(KvRpcErr::Internal("unknown txn_scan state".into()));
    }
    match coord
      .resolve_intent_lock_with_budget(
        &IntentLockRef {
          key: &resp.lock_key,
          txn_id: resp.lock_txn_id,
          start_ts: HlcTs::new(resp.lock_start_ms, resp.lock_start_log),
          primary_key: &resp.lock_primary,
          expire_ms: resp.lock_expire_ms,
        },
        budget,
      )
      .await
    {
      Ok(()) => {}
      Err(KvRpcErr::KeyLocked)
        if lock_backoff_cnt < LOCK_BACKOFF_RETRY_MAX
          && budget
            .remaining()
            .is_some_and(|rem| rem > LOCK_BACKOFF_GUARD) =>
      {
        let delay = LOCK_BACKOFF_POLICY.equal_jitter_delay(lock_backoff_cnt);
        lock_backoff_cnt = lock_backoff_cnt.saturating_add(1);
        sleep(delay).await;
      }
      Err(err) => return Err(err),
    }
  }
  Err(KvRpcErr::KeyLocked)
}

/// Executes a single-page leased streaming merge across `bound_li`.
pub(super) async fn scan_bound_streaming<D, S, W, C>(
  coord: &ClusterTxnCoord<D, S, W, C>,
  merge: &mut ShardMergeState,
  bound_li: &[(RouteTarget, KvReaderLease)],
  limit: usize,
  budget: CallBudget,
) -> Result<(Vec<KvPair>, bool), KvRpcErr>
where
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
{
  let per_shard_limit = initial_shard_limit(limit, bound_li.len());
  let reverse = merge.reverse;
  let fut_li: Vec<_> = bound_li
    .iter()
    .enumerate()
    .filter_map(|(idx, &(target, lease))| {
      let stream = merge.streams.get(idx)?;
      let start = stream.start.clone();
      let end = stream.end.clone();
      Some(async move {
        let req = ScanFetchReq {
          target,
          lease,
          start,
          end,
          reverse,
          limit: per_shard_limit,
          key_only: false,
        };
        let resp = fetch_leased_scan(coord, req, budget).await?;
        Ok::<_, KvRpcErr>((idx, resp))
      })
    })
    .collect();
  let res_li = join_bounded(fut_li, SCAN_CONCURRENT_BATCH_MAX).await?;
  let mut new_head_li = Vec::with_capacity(res_li.len());
  for (idx, resp) in res_li {
    let head = merge.apply_resp(idx, resp);
    new_head_li.push((idx, head));
  }
  merge.install_heads(new_head_li);

  let mut out = Vec::with_capacity(limit.min(256));
  while out.len() < limit {
    let Some((idx, _)) = merge.tree.peek_winner() else {
      break;
    };
    let need_next_now = merge.winner_is_dup() || out.len().saturating_add(1) < limit;
    let next = match merge.pop_buffered_or_need_fetch(idx, need_next_now) {
      BufferedNext::Ready(pair) => pair,
      BufferedNext::Fetch => {
        let rem = limit.saturating_sub(out.len());
        let active_cnt = merge.active_stream_count();
        let refill_limit = refill_shard_limit(rem, active_cnt);
        let Some((target, lease)) = bound_li.get(idx).copied() else {
          break;
        };
        let Some(stream) = merge.streams.get(idx) else {
          break;
        };
        let req = ScanFetchReq {
          target,
          lease,
          start: stream.start.clone(),
          end: stream.end.clone(),
          reverse,
          limit: refill_limit,
          key_only: false,
        };
        let resp = fetch_leased_scan(coord, req, budget).await?;
        merge.apply_resp(idx, resp)
      }
    };
    let Some((_, pair)) = merge.tree.replace_winner(next) else {
      break;
    };
    merge.push_unique(pair, &mut out);
  }
  let has_more = merge.has_pending();
  Ok((out, has_more))
}

impl<
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
> LeasedScanCursor<'_, '_, D, S, W, C>
{
  /// Merges the next leased page from retained per-shard buffers, refilling consumed streams only.
  pub(super) async fn next_leased_page(
    &mut self,
    budget: CallBudget,
  ) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    let now_ms = self.reader.coord.now_ms.get();
    let target_li = self.merge.as_ref().map_or_else(Vec::new, |merge| {
      merge.streams.iter().map(|stream| stream.target).collect()
    });
    self
      .reader
      .ensure_targets(target_li, budget, now_ms)
      .await?;

    let stream_cnt = self.merge.as_ref().map_or(0, |merge| merge.streams.len());
    for idx in 0..stream_cnt {
      let target = self
        .merge
        .as_ref()
        .and_then(|merge| merge.streams.get(idx))
        .map(|stream| stream.target);
      let Some(target) = target else {
        continue;
      };
      let (served, _) = self.reader.bound_lease(target.shard)?;
      let mut binding = self.binding;
      if let Some(merge) = self.merge.as_mut()
        && let Some(stream) = merge.streams.get_mut(idx)
      {
        binding
          .observe(&mut stream.target, served)
          .inspect_err(|_| self.reader.invalidated = true)?;
      }
    }
    self.binding = ScanBinding::Bound;

    let limit = self.remaining.limit;
    self.validate_buffered_streams(budget).await?;
    self.fill_missing_streams(limit, budget).await?;

    let mut out = Vec::with_capacity(limit.min(256));
    while out.len() < limit {
      let winner_idx = self
        .merge
        .as_ref()
        .and_then(|merge| merge.tree.peek_winner().map(|(idx, _)| idx));
      let Some(idx) = winner_idx else {
        if !self.has_missing_stream() {
          break;
        }
        let rem = limit.saturating_sub(out.len());
        self.fill_missing_streams(rem, budget).await?;
        if self
          .merge
          .as_ref()
          .is_none_or(|merge| merge.tree.is_empty())
        {
          break;
        }
        continue;
      };

      let (buffered_next, rem, active_cnt) = match self.merge.as_mut() {
        Some(merge) => {
          let need_next_now = merge.winner_is_dup() || out.len().saturating_add(1) < limit;
          (
            merge.pop_buffered_or_need_fetch(idx, need_next_now),
            limit.saturating_sub(out.len()),
            merge.active_stream_count(),
          )
        }
        None => break,
      };
      let next = match buffered_next {
        BufferedNext::Ready(pair) => pair,
        BufferedNext::Fetch => {
          let refill_limit = refill_shard_limit(rem, active_cnt);
          self.fetch_stream_one(idx, refill_limit, budget).await?
        }
      };

      let Some(merge) = self.merge.as_mut() else {
        break;
      };
      let Some((_, pair)) = merge.tree.replace_winner(next) else {
        break;
      };
      merge.push_unique(pair, &mut out);
    }

    let has_more = self
      .merge
      .as_ref()
      .is_some_and(ShardMergeState::has_pending);
    Ok((out, has_more))
  }

  async fn validate_buffered_streams(&mut self, budget: CallBudget) -> Result<(), KvRpcErr> {
    let target_li = self.merge.as_ref().map_or_else(Vec::new, |merge| {
      merge
        .streams
        .iter()
        .filter(|stream| stream.started && stream.has_head)
        .map(|stream| stream.target)
        .collect()
    });
    if target_li.is_empty() {
      return Ok(());
    }
    let mut lease_li = Vec::with_capacity(target_li.len());
    for target in target_li {
      let (_, lease) = self.reader.bound_lease(target.shard)?;
      lease_li.push((target, lease));
    }
    let coord = self.reader.coord;
    let reverse = self.remaining.reverse;
    let key_only = self.key_only;
    let range_start = self.remaining.start.clone();
    let range_end = self.remaining.end.clone();
    let fut_li: Vec<_> = lease_li
      .into_iter()
      .map(|(target, lease)| {
        let start = range_start.clone();
        let end = range_end.clone();
        async move {
          let req = ScanFetchReq {
            target,
            lease,
            start,
            end,
            reverse,
            limit: 0,
            key_only,
          };
          fetch_leased_scan(coord, req, budget).await.map(|_| ())
        }
      })
      .collect();
    let _ = join_bounded(fut_li, SCAN_CONCURRENT_BATCH_MAX).await?;
    Ok(())
  }

  async fn fill_missing_streams(
    &mut self,
    page_remaining: usize,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    let missing_idx_li = self
      .merge
      .as_ref()
      .map_or_else(Vec::new, ShardMergeState::missing_indices);
    if missing_idx_li.is_empty() {
      return Ok(());
    }
    let (reverse, active_cnt) = self.merge.as_ref().map_or((false, 1), |merge| {
      (merge.reverse, merge.active_stream_count())
    });
    let mut req_li = Vec::with_capacity(missing_idx_li.len());
    for idx in missing_idx_li {
      let Some((target, start, end)) = self
        .merge
        .as_ref()
        .and_then(|merge| merge.streams.get(idx))
        .map(|stream| (stream.target, stream.start.clone(), stream.end.clone()))
      else {
        continue;
      };
      let (_, lease) = self.reader.bound_lease(target.shard)?;
      req_li.push((idx, target, lease, start, end));
    }
    if req_li.is_empty() {
      return Ok(());
    }
    let limit = initial_shard_limit(page_remaining, active_cnt.max(req_li.len()));
    let coord = self.reader.coord;
    let key_only = self.key_only;
    let fut_li: Vec<_> = req_li
      .into_iter()
      .map(|(idx, target, lease, start, end)| async move {
        let req = ScanFetchReq {
          target,
          lease,
          start,
          end,
          reverse,
          limit,
          key_only,
        };
        let resp = fetch_leased_scan(coord, req, budget).await?;
        Ok::<_, KvRpcErr>((idx, resp))
      })
      .collect();
    let res_li = join_bounded(fut_li, SCAN_CONCURRENT_BATCH_MAX).await?;
    let mut new_head_li = Vec::with_capacity(res_li.len());
    for (idx, resp) in res_li {
      let Some(merge) = self.merge.as_mut() else {
        return Err(KvRpcErr::Internal("missing scan merge state".into()));
      };
      let head = merge.apply_resp(idx, resp);
      new_head_li.push((idx, head));
    }
    let Some(merge) = self.merge.as_mut() else {
      return Err(KvRpcErr::Internal("missing scan merge state".into()));
    };
    merge.install_heads(new_head_li);
    Ok(())
  }

  async fn fetch_stream_one(
    &mut self,
    idx: usize,
    limit: u32,
    budget: CallBudget,
  ) -> Result<Option<KvPair>, KvRpcErr> {
    let Some((target, start, end, reverse)) = self.merge.as_ref().and_then(|merge| {
      let stream = merge.streams.get(idx)?;
      Some((
        stream.target,
        stream.start.clone(),
        stream.end.clone(),
        merge.reverse,
      ))
    }) else {
      return Ok(None);
    };
    let (_, lease) = self.reader.bound_lease(target.shard)?;
    let coord = self.reader.coord;
    let req = ScanFetchReq {
      target,
      lease,
      start,
      end,
      reverse,
      limit,
      key_only: self.key_only,
    };
    let resp = fetch_leased_scan(coord, req, budget).await?;
    let Some(merge) = self.merge.as_mut() else {
      return Ok(None);
    };
    Ok(merge.apply_resp(idx, resp))
  }

  fn has_missing_stream(&self) -> bool {
    self
      .merge
      .as_ref()
      .is_some_and(ShardMergeState::has_missing)
  }
}
