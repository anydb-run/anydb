//! Bounded concurrent multi-shard CDC polling and merge over `RemoteKvStore`.

use std::{cell::Cell, rc::Rc};

use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvLocalStore, KvPollCdcReq, map_rpc_to_kv_err, merge_cdc_pages,
};
use anydb_spi_kv::{CdcCursor, CdcPage, CdcSource, KvErr, KvResult};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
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
      let resp = self
        .client
        .poll_cdc_shard_with_budget(target, req, budget, now_ms)
        .await
        .map_err(|err| {
          log_kv_err(
            "poll_cdc",
            map_rpc_to_kv_err(err, target.shard_epoch.unwrap_or_else(|| Epoch::new(0))),
          )
        })?;
      return Ok(resp.into_page_and_resolved().0);
    }

    let include_same_ts = after > CdcCursor::ZERO;
    let fetch_limit = u32::try_from(limit.saturating_add(1)).unwrap_or(u32::MAX);
    let client = Rc::clone(&self.client);
    let aborted = Rc::new(Cell::new(false));
    let res_li = run_bounded(shard_targets, MAX_SHARD_CONCURRENCY, move |target| {
      let client = Rc::clone(&client);
      let aborted = Rc::clone(&aborted);
      async move {
        if aborted.get() {
          return Err(KvErr::LockTimeout);
        }
        let ep = target.shard_epoch.unwrap_or_else(|| Epoch::new(0));
        let req = KvPollCdcReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: target.shard.0,
          epoch: target.shard_epoch.map(|e| e.0),
          after_ms: after.commit_ts.physical_ms,
          after_log: after.commit_ts.logical,
          after_seq: after.seq,
          limit: fetch_limit,
          include_same_ts,
        };
        let resp = match client
          .poll_cdc_shard_with_budget(target, req, budget, now_ms)
          .await
        {
          Ok(resp) => resp,
          Err(err) => {
            aborted.set(true);
            return Err(log_kv_err("poll_cdc_multi", map_rpc_to_kv_err(err, ep)));
          }
        };
        let (mut page, mut resolved_ts) = resp.into_page_and_resolved();
        while include_same_ts
          && page.has_more
          && page
            .event_li
            .last()
            .is_some_and(|ev| ev.commit_ts == after.commit_ts)
        {
          let cont_req = KvPollCdcReq {
            wire_ver: KV_WIRE_VERSION,
            shard_id: target.shard.0,
            epoch: target.shard_epoch.map(|e| e.0),
            after_ms: page.next_cursor.commit_ts.physical_ms,
            after_log: page.next_cursor.commit_ts.logical,
            after_seq: page.next_cursor.seq,
            limit: fetch_limit.max(256),
            include_same_ts: false,
          };
          let cont = match client
            .poll_cdc_shard_with_budget(target, cont_req, budget, now_ms)
            .await
          {
            Ok(cont) => cont,
            Err(err) => {
              aborted.set(true);
              return Err(log_kv_err("poll_cdc_cont", map_rpc_to_kv_err(err, ep)));
            }
          };
          let (next_page, next_res) = cont.into_page_and_resolved();
          resolved_ts = resolved_ts.min(next_res);
          page.has_more = next_page.has_more;
          page.next_cursor = next_page.next_cursor;
          page.event_li.extend(next_page.event_li);
        }
        Ok(Some((page, resolved_ts)))
      }
    })
    .await;

    let mut shard_pages = Vec::with_capacity(res_li.len());
    for res in res_li {
      if let Some(pair) = res? {
        shard_pages.push(pair);
      }
    }
    Ok(merge_cdc_pages(shard_pages, after, limit))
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
}
