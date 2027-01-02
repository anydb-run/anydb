//! Multi-shard merged CDC page polling over per-shard WAL caches.

use std::collections::VecDeque;

use anydb_kv_lsm::LsmEngine;
use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcOldEvent, CdcOldPage, CdcOldValue, CdcPage, CdcSource, KvErr, KvResult,
  KvStore, prev_cdc_read_ts,
};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::DeadlineMs;
use hio_exec::join_all;
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};
use loser_tree::LoserTree;

use super::{LsmKvStore, SameTsMergeCache, util::check_deadline};
use crate::cdc::poll_shard_cdc_cached;

impl<O: ObjStore + ObjStreamStore, C: WallClock, D: FsExtDriver> CdcSource for LsmKvStore<O, C, D> {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    check_deadline(deadline)?;
    if limit == 0 {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    let shard_li = &self.shared.shard_li;
    if shard_li.len() == 1 {
      let (s, c) = (&shard_li[0], &self.shared.cdc_cache_li[0]);
      return Ok(poll_shard_cdc_cached(s, c, after, limit, false).await?.page);
    }

    let shard_cnt = shard_li.len();
    let has_seq = after > CdcCursor::ZERO && after.seq > 0;
    let bm_hit = if has_seq {
      self
        .shared
        .same_ts_cache
        .borrow_mut()
        .take()
        .and_then(|bm| {
          let ok = bm.commit_ts == after.commit_ts
            && bm.global_seq == after.seq
            && bm.shard_seqs.len() == shard_cnt
            && shard_li
              .iter()
              .zip(&bm.watermarks)
              .all(|(s, &w)| s.low_watermark_seq() == w)
            && shard_li.iter().all(|s| {
              s.min_in_flight_commit_ts()
                .is_none_or(|(ms, log)| HlcTs::new(ms, log) > bm.commit_ts)
            });
          ok.then_some(bm.shard_seqs)
        })
    } else {
      None
    };

    let skip_target = if bm_hit.is_none() && has_seq {
      after.seq
    } else {
      0
    };
    let chunk = if skip_target > 0 {
      limit.saturating_add(1).clamp(64, 256)
    } else {
      limit.saturating_add(1)
    };
    let watermarks: Vec<u64> = shard_li.iter().map(LsmEngine::low_watermark_seq).collect();
    let fut_li: Vec<_> = shard_li
      .iter()
      .zip(&self.shared.cdc_cache_li)
      .enumerate()
      .map(|(idx, (shard, cache))| {
        let (cur, inc) = match bm_hit.as_ref() {
          Some(seqs) if seqs[idx] > 0 => (CdcCursor::new(after.commit_ts, seqs[idx]), false),
          Some(_) => (CdcCursor::new(after.commit_ts, 1), true),
          None => (after, skip_target > 0),
        };
        async move { poll_shard_cdc_cached(shard, cache, cur, chunk, inc).await }
      })
      .collect();

    struct CdcHead(CdcEvent);

    let mut min_resolved = HlcTs::new(u64::MAX, u32::MAX);
    let mut shards = Vec::with_capacity(shard_cnt);
    let mut init_heads = Vec::with_capacity(shard_cnt);
    for res in join_all(fut_li).await {
      let sp = res?;
      min_resolved = min_resolved.min(sp.resolved_ts);
      let mut queue = VecDeque::from(sp.page.event_li);
      init_heads.push(queue.pop_front().map(CdcHead));
      shards.push((queue, sp.page.next_cursor, sp.page.has_more));
    }

    let mut tree = LoserTree::new(init_heads, |a: &CdcHead, b: &CdcHead| {
      a.0
        .commit_ts
        .cmp(&b.0.commit_ts)
        .then_with(|| a.0.key.cmp(&b.0.key))
    });
    let mut skipped = 0_u32;
    let mut active_ts = after.commit_ts;
    let mut active_ts_seq = if has_seq { after.seq } else { 0 };
    let mut active_seqs = bm_hit.unwrap_or_else(|| vec![0_u32; shard_cnt]);
    let mut last_skipped: Option<(HlcTs, Vec<u8>)> = None;
    let mut out = Vec::with_capacity(limit.min(256));
    let mut out_has_more = false;

    while let Some((idx, head_ref)) = tree.peek_winner() {
      let head_ts = head_ref.0.commit_ts;
      if head_ts > min_resolved {
        break;
      }
      let is_dup = last_skipped
        .as_ref()
        .map_or_else(
          || {
            out
              .last()
              .map(|e: &CdcEvent| (e.commit_ts, e.key.as_slice()))
          },
          |(lts, lk)| Some((*lts, lk.as_slice())),
        )
        .is_some_and(|(lts, lk)| lts == head_ts && lk == head_ref.0.key);
      let skip_row = head_ts < after.commit_ts
        || is_dup
        || (head_ts == after.commit_ts && skipped < skip_target);
      if !skip_row && out.len() >= limit {
        out_has_more = true;
        break;
      }
      if shards[idx].0.is_empty() && shards[idx].2 && shards[idx].1.commit_ts <= min_resolved {
        let (cur, cache) = (shards[idx].1, &self.shared.cdc_cache_li[idx]);
        let next_sp = poll_shard_cdc_cached(&shard_li[idx], cache, cur, chunk, false).await?;
        min_resolved = min_resolved.min(next_sp.resolved_ts);
        shards[idx].1 = next_sp.page.next_cursor;
        shards[idx].2 = next_sp.page.has_more;
        shards[idx].0.extend(next_sp.page.event_li);
        if head_ts > min_resolved {
          break;
        }
      }
      let Some((_, CdcHead(mut p))) = tree.replace_winner(shards[idx].0.pop_front().map(CdcHead))
      else {
        break;
      };
      if skip_row {
        if head_ts == active_ts {
          active_seqs[idx] = active_seqs[idx].saturating_add(1);
        }
        if !is_dup && head_ts == after.commit_ts && skipped < skip_target {
          skipped = skipped.saturating_add(1);
          last_skipped = Some((p.commit_ts, p.key));
        }
      } else {
        if p.commit_ts != active_ts {
          active_ts = p.commit_ts;
          active_ts_seq = 0;
          active_seqs.fill(0);
        }
        active_ts_seq = active_ts_seq.saturating_add(1);
        active_seqs[idx] = active_seqs[idx].saturating_add(1);
        p.seq = active_ts_seq;
        last_skipped = None;
        out.push(p);
      }
    }

    if out.last().is_some_and(|e| e.commit_ts > min_resolved) {
      while out.last().is_some_and(|e| e.commit_ts > min_resolved) {
        out.pop();
      }
      out_has_more = false;
    }

    let next_cursor = out.last().map_or(after, CdcEvent::cursor);
    *self.shared.same_ts_cache.borrow_mut() =
      (out_has_more && !out.is_empty()).then_some(SameTsMergeCache {
        commit_ts: active_ts,
        global_seq: active_ts_seq,
        watermarks,
        shard_seqs: active_seqs,
      });
    Ok(CdcPage {
      event_li: out,
      next_cursor,
      has_more: out_has_more,
    })
  }

  async fn poll_cdc_with_old(
    &self,
    after: CdcCursor,
    limit: usize,
    old_value: bool,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcOldPage> {
    let page = self.poll_cdc(after, limit, deadline).await?;
    let mut event_li = Vec::with_capacity(page.event_li.len());
    for event in page.event_li {
      let old = if old_value {
        check_deadline(deadline)?;
        match self
          .get(
            &event.key,
            Some(prev_cdc_read_ts(event.commit_ts)),
            deadline,
          )
          .await
        {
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
