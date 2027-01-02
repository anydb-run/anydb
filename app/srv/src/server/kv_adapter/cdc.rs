//! Bounded concurrent multi-shard CDC polling and merge over `RemoteKvStore`.

use core::cmp::Reverse;
use std::{
  collections::{BinaryHeap, VecDeque},
  rc::Rc,
};

use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvLocalStore, KvPollCdcReq, map_rpc_to_kv_err, merge_cdc_pages,
};
use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcOldEvent, CdcOldPage, CdcOldValue, CdcPage, CdcSource, KvErr, KvResult,
  KvStore, prev_cdc_read_ts,
};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hlc_clock::HlcTs;
use ihash::{HashSet, HashSetExt};

use super::{NodeKvBackend, log_kv_err};
use crate::server::kv_remote::{
  MAX_SHARD_CONCURRENCY, RemoteKvStore as GenericRemoteKvStore, check_remote_deadline, run_bounded,
};

impl<S: KvLocalStore + 'static> CdcSource for GenericRemoteKvStore<S> {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    check_remote_deadline(self, deadline)?;
    if limit == 0 {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    let budget = self
      .client
      .call_budget(deadline)
      .map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))?;
    let now_ms = self.now_ms.get();
    let targets = self
      .client
      .scan_targets(b"", b"", now_ms)
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    let mut shard_targets = Vec::with_capacity(targets.len());
    let mut seen_shards: HashSet<ShardId> = HashSet::new();
    for t in targets {
      if seen_shards.insert(t.shard) {
        shard_targets.push(t);
      }
    }
    if shard_targets.is_empty() {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    if shard_targets.len() == 1 {
      let target = shard_targets[0];
      let req = KvPollCdcReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: target.shard.0,
        epoch: target.shard_epoch.map(|e| e.0),
        after_ms: after.commit_ts.physical_ms,
        after_log: after.commit_ts.logical,
        after_seq: after.seq,
        limit: u32::try_from(limit).unwrap_or(u32::MAX),
        include_same_ts: false,
      };
      let ep = target.shard_epoch.unwrap_or_else(|| Epoch::new(0));
      let resp = self
        .client
        .poll_cdc_shard_with_budget(target, req, budget, now_ms)
        .await
        .map_err(|err| log_kv_err("poll_cdc", map_rpc_to_kv_err(err, ep)))?;
      let (page, _) = resp
        .try_into_page_and_resolved()
        .map_err(|err| log_kv_err("poll_cdc", map_rpc_to_kv_err(err, ep)))?;
      return Ok(page);
    }

    let include_same_ts = after > CdcCursor::ZERO && after.seq > 0;
    let chunk = if include_same_ts {
      limit.saturating_add(1).clamp(64, 256)
    } else {
      limit.saturating_add(1)
    };
    let chunk_u32 = u32::try_from(chunk).unwrap_or(u32::MAX);
    let expected_shards = shard_targets.len();
    let client = Rc::clone(&self.client);
    let res_li = run_bounded(shard_targets, MAX_SHARD_CONCURRENCY, move |target| {
      let client = Rc::clone(&client);
      async move {
        let ep = target.shard_epoch.unwrap_or_else(|| Epoch::new(0));
        let req = KvPollCdcReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: target.shard.0,
          epoch: target.shard_epoch.map(|e| e.0),
          after_ms: after.commit_ts.physical_ms,
          after_log: after.commit_ts.logical,
          after_seq: after.seq,
          limit: chunk_u32,
          include_same_ts,
        };
        let resp = client
          .poll_cdc_shard_with_budget(target, req, budget, now_ms)
          .await
          .map_err(|err| log_kv_err("poll_cdc_multi", map_rpc_to_kv_err(err, ep)))?;
        let (page, resolved_ts) = resp
          .try_into_page_and_resolved()
          .map_err(|err| log_kv_err("poll_cdc_multi", map_rpc_to_kv_err(err, ep)))?;
        Ok((target, page, resolved_ts))
      }
    })
    .await
    .map_err(|err| log_kv_err("poll_cdc_multi", err))?;

    if !include_same_ts {
      let shard_pages: Vec<(CdcPage, HlcTs)> = res_li
        .into_iter()
        .map(|(_, page, resolved_ts)| (page, resolved_ts))
        .collect();
      return Ok(merge_cdc_pages(shard_pages, after, limit));
    }

    let mut min_resolved = HlcTs::new(u64::MAX, u32::MAX);
    let mut route_li = Vec::with_capacity(expected_shards);
    let mut bufs: Vec<VecDeque<CdcEvent>> = Vec::with_capacity(expected_shards);
    let mut next_cursors: Vec<CdcCursor> = Vec::with_capacity(expected_shards);
    let mut shard_has_more: Vec<bool> = Vec::with_capacity(expected_shards);
    let mut heap: BinaryHeap<Reverse<(HlcTs, Vec<u8>, usize)>> =
      BinaryHeap::with_capacity(expected_shards);

    for (idx, (target, page, resolved_ts)) in res_li.into_iter().enumerate() {
      min_resolved = min_resolved.min(resolved_ts);
      route_li.push(target);
      next_cursors.push(page.next_cursor);
      shard_has_more.push(page.has_more);
      if let Some(front) = page.event_li.first() {
        heap.push(Reverse((front.commit_ts, front.key.clone(), idx)));
      }
      bufs.push(VecDeque::from(page.event_li));
    }
    if after.commit_ts > min_resolved {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }

    let mut skipped = 0_u32;
    let mut active_ts = after.commit_ts;
    let mut active_ts_seq = after.seq;
    let mut last_key_for_ts: Option<(HlcTs, Vec<u8>)> = None;
    let mut out = Vec::with_capacity(limit.min(256));
    let mut out_has_more = false;

    while let Some(Reverse((head_ts, head_key, shard_idx))) = heap.pop() {
      if head_ts > min_resolved {
        break;
      }
      let is_dup = last_key_for_ts
        .as_ref()
        .is_some_and(|(lts, lk)| *lts == head_ts && *lk == head_key);
      if head_ts < after.commit_ts {
        let _ = bufs[shard_idx].pop_front();
      } else if head_ts == after.commit_ts && skipped < after.seq {
        let Some(popped) = bufs[shard_idx].pop_front() else {
          break;
        };
        if !is_dup {
          skipped = skipped.saturating_add(1);
          last_key_for_ts = Some((popped.commit_ts, popped.key));
        }
      } else if is_dup {
        let _ = bufs[shard_idx].pop_front();
      } else if out.len() >= limit {
        out_has_more = true;
        break;
      } else {
        let Some(mut popped) = bufs[shard_idx].pop_front() else {
          break;
        };
        if popped.commit_ts != active_ts {
          active_ts = popped.commit_ts;
          active_ts_seq = 0;
        }
        active_ts_seq = active_ts_seq.saturating_add(1);
        last_key_for_ts = Some((popped.commit_ts, popped.key.clone()));
        popped.seq = active_ts_seq;
        out.push(popped);
      }

      if bufs[shard_idx].is_empty()
        && shard_has_more[shard_idx]
        && next_cursors[shard_idx].commit_ts <= min_resolved
      {
        let target = route_li[shard_idx];
        let ep = target.shard_epoch.unwrap_or_else(|| Epoch::new(0));
        let cur = next_cursors[shard_idx];
        let cont_req = KvPollCdcReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: target.shard.0,
          epoch: target.shard_epoch.map(|e| e.0),
          after_ms: cur.commit_ts.physical_ms,
          after_log: cur.commit_ts.logical,
          after_seq: cur.seq,
          limit: chunk_u32,
          include_same_ts: false,
        };
        let cont = self
          .client
          .poll_cdc_shard_with_budget(target, cont_req, budget, now_ms)
          .await
          .map_err(|err| log_kv_err("poll_cdc_cont", map_rpc_to_kv_err(err, ep)))?;
        let (next_page, next_res) = cont
          .try_into_page_and_resolved()
          .map_err(|err| log_kv_err("poll_cdc_cont", map_rpc_to_kv_err(err, ep)))?;
        min_resolved = min_resolved.min(next_res);
        next_cursors[shard_idx] = next_page.next_cursor;
        shard_has_more[shard_idx] = next_page.has_more;
        bufs[shard_idx].extend(next_page.event_li);
        if after.commit_ts > min_resolved && out.is_empty() {
          return Ok(CdcPage {
            event_li: Vec::new(),
            next_cursor: after,
            has_more: false,
          });
        }
      }
      if let Some(front) = bufs[shard_idx].front() {
        heap.push(Reverse((front.commit_ts, front.key.clone(), shard_idx)));
      }
    }

    let next_cursor = out.last().map_or(after, CdcEvent::cursor);
    Ok(CdcPage {
      event_li: out,
      next_cursor,
      has_more: out_has_more,
    })
  }
}

impl CdcSource for NodeKvBackend {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }

  async fn poll_cdc_with_old(
    &self,
    after: CdcCursor,
    limit: usize,
    old_value: bool,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcOldPage> {
    let page = self.inner.poll_cdc(after, limit, deadline).await?;
    let mut event_li = Vec::with_capacity(page.event_li.len());
    for event in page.event_li {
      let old = if old_value {
        let read_ts = prev_cdc_read_ts(event.commit_ts);
        match self.get(&event.key, Some(read_ts), deadline).await {
          Ok(historical) => CdcOldValue::from_option(historical),
          Err(KvErr::SnapshotTooOld) => CdcOldValue::Missing,
          Err(err) => return Err(err),
        }
      } else {
        CdcOldValue::NotRequested
      };
      event_li.push(CdcOldEvent {
        event,
        old_value: old,
      });
    }
    Ok(CdcOldPage {
      event_li,
      next_cursor: page.next_cursor,
      has_more: page.has_more,
    })
  }
}
