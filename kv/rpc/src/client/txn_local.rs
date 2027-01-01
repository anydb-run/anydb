//! Local-node multi-shard batch get short-circuit for [`super::KvRpcClient`].

use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_exec::join_all;
use hio_rpc::{CallBudget, CallOpts, RpcConn};
use hio_trait::UdpDriver;

use super::{KvRpcClient, err::client_err_to_kv, refresh::run_with_budget};
use crate::{
  proto::{
    KV_WIRE_VERSION, KvRpcErr, KvTxnBatchGetReq, KvTxnMultiBatchGetReq, KvTxnMultiBatchGetResp,
    KvTxnShardBatchGet, KvTxnShardBatchGetResp, M_TXN_MULTI_BATCH_GET, SVC_KV, encode_err,
    validate_batch_get_len,
  },
  server::KvLocalStore,
};

impl<D: UdpDriver + 'static, S: KvLocalStore, C: RpcConn + 'static> KvRpcClient<D, S, C> {
  /// Snapshot MVCC multi-shard batch read targeting multiple shards hosted by `owner`.
  pub(crate) async fn txn_multi_batch_get_with_budget(
    &self,
    owner: NodeId,
    mut req: KvTxnMultiBatchGetReq,
    budget: CallBudget,
  ) -> Result<KvTxnMultiBatchGetResp, KvRpcErr> {
    if budget.is_expired() {
      return Err(KvRpcErr::Timeout);
    }
    if owner == self.self_node() {
      return self.txn_multi_batch_get_local(req, budget).await;
    }
    req.wire_ver = KV_WIRE_VERSION;
    self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
    self
      .call_peer_read::<KvTxnMultiBatchGetReq, KvTxnMultiBatchGetResp>(
        owner,
        SVC_KV,
        M_TXN_MULTI_BATCH_GET,
        &req,
        CallOpts::default().with_budget(budget),
      )
      .await
      .map_err(client_err_to_kv)
  }

  async fn txn_multi_batch_get_local(
    &self,
    req: KvTxnMultiBatchGetReq,
    budget: CallBudget,
  ) -> Result<KvTxnMultiBatchGetResp, KvRpcErr> {
    if req.wire_ver != KV_WIRE_VERSION {
      return Err(KvRpcErr::Internal(
        format!(
          "unsupported kv wire version {}, expected {}",
          req.wire_ver, KV_WIRE_VERSION
        )
        .into(),
      ));
    }
    let mut total = 0_usize;
    let small = req.shard_li.len() <= 16;
    for (i, sub) in req.shard_li.iter().enumerate() {
      total = total.saturating_add(sub.key_li.len());
      if small && req.shard_li[..i].iter().any(|p| p.shard_id == sub.shard_id) {
        return Err(KvRpcErr::Internal(
          format!("duplicate shard_id {} in multi_batch_get", sub.shard_id).into(),
        ));
      }
    }
    validate_batch_get_len(total)?;
    if !small {
      let mut ids: Vec<u64> = req.shard_li.iter().map(|s| s.shard_id).collect();
      ids.sort_unstable();
      if let Some(pair) = ids.windows(2).find(|w| w[0] == w[1]) {
        return Err(KvRpcErr::Internal(
          format!("duplicate shard_id {} in multi_batch_get", pair[0]).into(),
        ));
      }
    }
    self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
    let (wire_ver, read_ms, read_log) = (req.wire_ver, req.read_ms, req.read_log);
    let exec_one = |sub: KvTxnShardBatchGet| async move {
      let shard = ShardId(sub.shard_id);
      let sub_req = KvTxnBatchGetReq {
        wire_ver,
        shard_id: sub.shard_id,
        epoch: sub.epoch,
        read_ms,
        read_log,
        key_li: sub.key_li,
      };
      let (err_code, err_msg, item_li, lock_li) = match self
        .local_store
        .txn_batch_get_ref(shard, sub.epoch.map(Epoch), &sub_req)
        .await
      {
        Ok(resp) => (0, String::new(), resp.item_li, resp.lock_li),
        Err(err) => {
          match err {
            KvRpcErr::NotHeld(err_shard)
            | KvRpcErr::StaleEpoch {
              shard: err_shard, ..
            } => {
              self.invalidate_shard_route(err_shard);
              if err_shard != shard {
                self.invalidate_shard_route(shard);
              }
            }
            _ => {}
          }
          let (code, msg) = encode_err(&err);
          (code, msg, Vec::new(), Vec::new())
        }
      };
      Ok(KvTxnShardBatchGetResp {
        shard_id: sub.shard_id,
        err_code,
        err_msg,
        item_li,
        lock_li,
      })
    };
    let shard_li = if req.shard_li.len() <= 1 {
      let mut out = Vec::with_capacity(req.shard_li.len());
      for sub in req.shard_li {
        out.push(run_with_budget(budget, exec_one(sub)).await?);
      }
      out
    } else {
      run_with_budget(budget, async move {
        Ok(join_all(req.shard_li.into_iter().map(exec_one)).await)
      })
      .await?
    };
    Ok(KvTxnMultiBatchGetResp { shard_li })
  }
}
