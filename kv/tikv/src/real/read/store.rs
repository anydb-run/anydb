//! Store safe-timestamp queries and transaction heartbeats.

use std::{cell::RefCell, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv_proto::{kvrpcpb, path, tikvpb};

use super::super::{
  TiKvClient,
  route::{KvRoute, pick_txn_heartbeat},
};
use crate::{
  backend::HeartbeatReq,
  error::KvResult,
  lock::ResolvedLockCache,
  transport::is_conn_gone,
  txn::ReadMode,
};

impl TiKvClient {
  pub(in super::super) async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    let conn = self.transport.store_conn_within(store_id, budget).await?;
    // Always scope the query to the caller's keyspace: an unbounded safe-ts
    // request would leak the cross-keyspace minimum into this handle.
    let packed = self.keyspace.pack_range(start, end);
    let range = Some(kvrpcpb::KeyRange {
      start_key: packed.start,
      end_key: packed.end,
    });
    let req = kvrpcpb::StoreSafeTsRequest { key_range: range };
    let resp: kvrpcpb::StoreSafeTsResponse = match conn
      .channel
      .unary(path::tikv::GET_STORE_SAFE_TS, &req, budget, now)
      .await
    {
      Ok(resp) => resp,
      Err(error) => {
        if is_conn_gone(&error) {
          self.transport.evict_store(store_id);
        }
        return Err(error.into());
      }
    };
    Ok(resp.safe_ts)
  }

  pub(in super::super) async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    let primary = self.keyspace.pack_key(&req.primary);
    let meta = self.region_for_async_with(&primary, req.budget).await?;
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let call = kvrpcpb::TxnHeartBeatRequest {
      context: None,
      primary_lock: primary,
      start_version: req.start_ts,
      advise_lock_ttl: req.ttl,
      min_commit_ts: 0,
      is_txn_file: false,
    };
    let resp: kvrpcpb::TxnHeartBeatResponse = self
      .kv_retry(
        KvRoute::new(&meta, 0, ReadMode::Leader).at(&call.primary_lock),
        req.budget,
        |ctx| {
          let mut attempt = call.clone();
          attempt.context = Some(ctx);
          tikvpb::batch_req::Cmd::TxnHeartBeat(attempt)
        },
        pick_txn_heartbeat,
        &lock_cache,
      )
      .await?;
    if let Some(error) = resp.region_error {
      return Err(self.region_error(&meta, error));
    }
    if let Some(error) = resp.error {
      return Err(Self::key_error(error));
    }
    Ok(resp.lock_ttl)
  }
}
