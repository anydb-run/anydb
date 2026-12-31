//! Fenced direct-to-owner 2PC participant, range-delete, and shard-registration RPCs.

use core::future::Future;

use anydb_cluster_route::RouteRetryErr;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_rpc::{CallBudget, CallOpts, RpcConn};
use hio_trait::UdpDriver;
use icode::{Decode, Encode};

use super::{KvRpcClient, err::client_err_to_kv, refresh::run_with_budget};
use crate::{
  proto::{
    KV_WIRE_VERSION, KvAck, KvRpcErr, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
    KvTxnDeleteRangeResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnRegisterShardsReq, M_TXN_COMMIT,
    M_TXN_DELETE_RANGE, M_TXN_PREPARE, M_TXN_REGISTER_SHARDS, SVC_KV,
  },
  server::KvLocalStore,
};

impl<D: UdpDriver + 'static, S: KvLocalStore, C: RpcConn + 'static> KvRpcClient<D, S, C> {
  async fn exec_fenced_unary<Req, Resp, L, Fut>(
    &self,
    target_owner: NodeId,
    shard: ShardId,
    op: (u32, Req),
    budget: CallBudget,
    local: L,
  ) -> Result<Resp, KvRpcErr>
  where
    Req: Encode,
    Resp: for<'a> Decode<'a>,
    L: FnOnce(Req) -> Fut,
    Fut: Future<Output = Result<Resp, KvRpcErr>>,
  {
    let (method_id, req) = op;
    if budget.is_expired() {
      return Err(KvRpcErr::Timeout);
    }
    let res = if target_owner == self.self_node() {
      self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
      run_with_budget(budget, local(req))
        .await
        .map_err(RouteRetryErr::App)
    } else {
      self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
      let idem_key = self.alloc_idem_key();
      self
        .call_peer_unary::<Req, Resp>(
          target_owner,
          SVC_KV,
          method_id,
          &req,
          CallOpts::default()
            .with_budget(budget)
            .with_idem_key(idem_key),
        )
        .await
    };
    self.invalidate_on_route_err(shard, &res);
    res.map_err(client_err_to_kv)
  }

  /// Fenced 2PC `prepare` directly to `target_owner` with exact `(shard, epoch)` and NO leader switch.
  pub async fn txn_prepare_fenced(
    &self,
    target_owner: NodeId,
    shard: ShardId,
    epoch: Epoch,
    mut req: KvTxnPrepareReq,
    budget: CallBudget,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    req.shard_id = shard.0;
    req.epoch = Some(epoch.0);
    self
      .exec_fenced_unary(target_owner, shard, (M_TXN_PREPARE, req), budget, |r| {
        self.local_store.txn_prepare(shard, Some(epoch), r)
      })
      .await
  }

  /// Fenced 2PC `commit` directly to `target_owner` with exact `(shard, epoch)` and NO leader switch.
  pub async fn txn_commit_fenced(
    &self,
    target_owner: NodeId,
    shard: ShardId,
    epoch: Epoch,
    mut req: KvTxnCommitReq,
    budget: CallBudget,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    req.shard_id = shard.0;
    req.epoch = Some(epoch.0);
    self
      .exec_fenced_unary(target_owner, shard, (M_TXN_COMMIT, req), budget, |r| {
        self.local_store.txn_commit(shard, Some(epoch), r)
      })
      .await
  }

  /// Fenced `M_TXN_DELETE_RANGE` directly to `target_owner` with exact `(shard, epoch)` and NO leader switch.
  pub async fn txn_delete_range_fenced(
    &self,
    target_owner: NodeId,
    shard: ShardId,
    epoch: Epoch,
    mut req: KvTxnDeleteRangeReq,
    budget: CallBudget,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    req.wire_ver = KV_WIRE_VERSION;
    req.shard_id = shard.0;
    req.epoch = Some(epoch.0);
    self
      .exec_fenced_unary(
        target_owner,
        shard,
        (M_TXN_DELETE_RANGE, req),
        budget,
        |r| self.local_store.txn_delete_range(shard, Some(epoch), r),
      )
      .await
  }

  /// Fenced participant-shard registration directly to `target_owner` with exact `(shard, epoch)`.
  pub async fn txn_register_shards_fenced(
    &self,
    target_owner: NodeId,
    shard: ShardId,
    epoch: Epoch,
    mut req: KvTxnRegisterShardsReq,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    req.wire_ver = KV_WIRE_VERSION;
    req.shard_id = shard.0;
    req.epoch = Some(epoch.0);
    let _: KvAck = self
      .exec_fenced_unary(
        target_owner,
        shard,
        (M_TXN_REGISTER_SHARDS, req),
        budget,
        |r| async move {
          self
            .local_store
            .txn_register_shards(shard, Some(epoch), r)
            .await
            .map(|()| KvAck { ok: true })
        },
      )
      .await?;
    Ok(())
  }
}
