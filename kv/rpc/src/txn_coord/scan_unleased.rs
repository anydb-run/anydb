//! Unleased streaming multi-shard range scan execution built on [`ShardMergeState`].

use anydb_cluster_route::RouteTarget;
use anydb_spi_kv::KvPair;
use hio_exec::sleep;
use hio_rpc::{CallBudget, RpcConn};
use hio_trait::UdpDriver;
use hlc_clock::{HlcTs, WallClock};

use super::{
  ClusterTxnCoord, INTENT_RESOLVE_MAX_RETRY, IntentLockRef,
  cursor::ScanBinding,
  read_scan::{LOCK_BACKOFF_GUARD, LOCK_BACKOFF_POLICY, LOCK_BACKOFF_RETRY_MAX, ScanPageCtx},
  scan_merge::{
    BufferedNext, SCAN_CONCURRENT_BATCH_MAX, ShardMergeState, initial_shard_limit, join_bounded,
    refill_shard_limit,
  },
};
use crate::{
  proto::{KV_WIRE_VERSION, KvRpcErr, KvTxnScanReq, KvTxnScanResp, TXN_SCAN_LOCKED, TXN_SCAN_OK},
  server::KvLocalStore,
};

struct UnleasedScanReq {
  target: RouteTarget,
  start: Vec<u8>,
  end: Vec<u8>,
  reverse: bool,
  key_only: bool,
  limit: u32,
}

impl<
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
> ClusterTxnCoord<D, S, W, C>
{
  async fn fetch_unleased_scan(
    &self,
    mut req: UnleasedScanReq,
    read_ts: HlcTs,
    mut binding: ScanBinding,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<(RouteTarget, KvTxnScanResp), KvRpcErr> {
    let mut lock_backoff_cnt = 0_u32;
    for _ in 0..INTENT_RESOLVE_MAX_RETRY {
      if budget.is_expired() {
        return Err(KvRpcErr::Timeout);
      }
      let wire_req = KvTxnScanReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: req.target.shard.0,
        epoch: req.target.shard_epoch.map(|e| e.0),
        start: req.start.clone(),
        end: req.end.clone(),
        reverse: req.reverse,
        key_only: req.key_only,
        limit: req.limit,
        read_ms: read_ts.physical_ms,
        read_log: read_ts.logical,
      };
      let (served, resp) = self
        .client
        .txn_scan_routed(req.target, wire_req, budget, now_ms)
        .await?;
      binding.observe(&mut req.target, served)?;
      if resp.state == TXN_SCAN_OK {
        return Ok((req.target, resp));
      }
      if resp.state != TXN_SCAN_LOCKED {
        return Err(KvRpcErr::Internal("unknown txn_scan state".into()));
      }
      match self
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

  async fn validate_unleased_buffered(
    &self,
    merge: &mut ShardMergeState,
    ctx: ScanPageCtx<'_>,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    let now_ms = self.now_ms.get();
    let range_start = ctx.range.start.clone();
    let range_end = ctx.range.end.clone();
    let reverse = ctx.range.reverse;
    let key_only = ctx.key_only;
    let read_ts = ctx.read_ts;
    let binding = ctx.binding;
    let fut_li: Vec<_> = merge
      .streams
      .iter()
      .enumerate()
      .filter(|(_, stream)| stream.started && stream.has_head)
      .map(|(idx, stream)| {
        let req = UnleasedScanReq {
          target: stream.target,
          start: range_start.clone(),
          end: range_end.clone(),
          reverse,
          key_only,
          limit: 0,
        };
        async move {
          let (served, _) = self
            .fetch_unleased_scan(req, read_ts, binding, budget, now_ms)
            .await?;
          Ok::<_, KvRpcErr>((idx, served))
        }
      })
      .collect();
    if fut_li.is_empty() {
      return Ok(());
    }
    let served_li = join_bounded(fut_li, SCAN_CONCURRENT_BATCH_MAX).await?;
    for (idx, served) in served_li {
      if let Some(stream) = merge.streams.get_mut(idx) {
        stream.target = served;
      }
    }
    Ok(())
  }

  async fn fill_unleased_missing(
    &self,
    merge: &mut ShardMergeState,
    ctx: ScanPageCtx<'_>,
    page_remaining: usize,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    let missing = merge.missing_indices();
    if missing.is_empty() {
      return Ok(());
    }
    let active_cnt = merge.active_stream_count().max(missing.len());
    let per_shard_limit = initial_shard_limit(page_remaining, active_cnt);
    let now_ms = self.now_ms.get();
    let reverse = merge.reverse;
    let key_only = ctx.key_only;
    let read_ts = ctx.read_ts;
    let ctx_binding = ctx.binding;
    let fut_li: Vec<_> = missing
      .into_iter()
      .filter_map(|idx| {
        let stream = merge.streams.get(idx)?;
        let binding = if stream.started && ctx_binding == ScanBinding::Acquire {
          ScanBinding::Bound
        } else {
          ctx_binding
        };
        let req = UnleasedScanReq {
          target: stream.target,
          start: stream.start.clone(),
          end: stream.end.clone(),
          reverse,
          key_only,
          limit: per_shard_limit,
        };
        Some(async move {
          let (served, resp) = self
            .fetch_unleased_scan(req, read_ts, binding, budget, now_ms)
            .await?;
          Ok::<_, KvRpcErr>((idx, served, resp))
        })
      })
      .collect();
    let res_li = join_bounded(fut_li, SCAN_CONCURRENT_BATCH_MAX).await?;
    let mut new_head_li = Vec::with_capacity(res_li.len());
    for (idx, served, resp) in res_li {
      if let Some(stream) = merge.streams.get_mut(idx) {
        stream.target = served;
      }
      let head = merge.apply_resp(idx, resp);
      new_head_li.push((idx, head));
    }
    merge.install_heads(new_head_li);
    Ok(())
  }

  /// Advances a persistent unleased multi-shard merge cursor by one bounded page.
  pub(super) async fn next_unleased_merge_page(
    &self,
    merge: &mut ShardMergeState,
    ctx: ScanPageCtx<'_>,
    budget: CallBudget,
  ) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    let limit = ctx.range.limit;
    let now_ms = self.now_ms.get();
    self.validate_unleased_buffered(merge, ctx, budget).await?;
    self
      .fill_unleased_missing(merge, ctx, limit, budget)
      .await?;
    let mut out = Vec::with_capacity(limit.min(256));
    while out.len() < limit {
      let Some((idx, _)) = merge.tree.peek_winner() else {
        if !merge.has_missing() {
          break;
        }
        let rem = limit.saturating_sub(out.len());
        self.fill_unleased_missing(merge, ctx, rem, budget).await?;
        if merge.tree.is_empty() {
          break;
        }
        continue;
      };
      let need_next_now = merge.winner_is_dup() || out.len().saturating_add(1) < limit;
      let next = match merge.pop_buffered_or_need_fetch(idx, need_next_now) {
        BufferedNext::Ready(pair) => pair,
        BufferedNext::Fetch => {
          let rem = limit.saturating_sub(out.len());
          let active_cnt = merge.active_stream_count();
          let limit_u32 = refill_shard_limit(rem, active_cnt);
          let Some(stream) = merge.streams.get(idx) else {
            break;
          };
          let binding = if stream.started && ctx.binding == ScanBinding::Acquire {
            ScanBinding::Bound
          } else {
            ctx.binding
          };
          let req = UnleasedScanReq {
            target: stream.target,
            start: stream.start.clone(),
            end: stream.end.clone(),
            reverse: merge.reverse,
            key_only: ctx.key_only,
            limit: limit_u32,
          };
          let (served, resp) = self
            .fetch_unleased_scan(req, ctx.read_ts, binding, budget, now_ms)
            .await?;
          if let Some(stream) = merge.streams.get_mut(idx) {
            stream.target = served;
          }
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

  /// Executes a single-page unleased streaming merge across `targets`.
  pub(super) async fn scan_target_page(
    &self,
    ctx: ScanPageCtx<'_>,
    budget: CallBudget,
    targets: &mut [RouteTarget],
  ) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    let mut merge = ShardMergeState::new(targets, ctx.range);
    let out = self.next_unleased_merge_page(&mut merge, ctx, budget).await;
    for (slot, stream) in targets.iter_mut().zip(merge.streams.iter()) {
      *slot = stream.target;
    }
    out
  }
}
