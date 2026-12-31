//! Cross-request reader lease registration, renewal, release, and leased snapshot RPCs.

use anydb_cluster_route::{RouteRetryErr, RouteTarget};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_rpc::{CallBudget, CallOpts, RpcConn};
use hio_trait::UdpDriver;

use super::{
  KvRpcClient,
  err::{check_budget, client_err_to_kv},
  refresh::run_with_budget,
};
use crate::{
  proto::{
    KV_WIRE_VERSION, KvAck, KvRpcErr, KvTxnGetResp, KvTxnScanResp, M_READER_REGISTER,
    M_READER_RELEASE, M_READER_RENEW, M_READER_REPORT_SAFE, M_TXN_GET_LEASED, M_TXN_SCAN_LEASED,
    SVC_KV,
  },
  proto_reader::{
    KvMemberSafeReportReq, KvMemberSafeReportResp, KvReaderLease, KvReaderRegReq,
    KvReaderReleaseReq, KvReaderRenewReq, KvTxnGetLeasedReq, KvTxnScanLeasedReq,
  },
  server::KvLocalStore,
};

impl<D: UdpDriver + 'static, S: KvLocalStore, C: RpcConn + 'static> KvRpcClient<D, S, C> {
  /// Registers a historical reader lease on an explicit shard with `StaleEpoch` retry.
  pub async fn reader_register_shard_with_budget(
    &self,
    target: RouteTarget,
    req: KvReaderRegReq,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<KvReaderLease, KvRpcErr> {
    self
      .reader_register_routed(target, req, budget, now_ms)
      .await
      .map(|(_, lease)| lease)
  }

  pub(crate) async fn reader_register_routed(
    &self,
    target: RouteTarget,
    mut req: KvReaderRegReq,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<(RouteTarget, KvReaderLease), KvRpcErr> {
    req.wire_ver = KV_WIRE_VERSION;
    let res = self
      .exec_shard_with_retry(target, budget, now_ms, |t| {
        let mut r = req;
        r.shard_id = t.shard.0;
        r.epoch = t.shard_epoch.map(|e| e.0);
        async move {
          check_budget(budget)?;
          if t.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .reader_register(t.shard, t.shard_epoch, r)
              .await
              .map(|lease| (t, lease))
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          self
            .call_peer_unary::<KvReaderRegReq, KvReaderLease>(
              t.owner,
              SVC_KV,
              M_READER_REGISTER,
              &r,
              CallOpts::default().with_budget(budget),
            )
            .await
            .map(|lease| (t, lease))
        }
      })
      .await;
    if self.topo_refresh.is_some()
      && let Ok((ref t, ref lease)) = res
      && lease.epoch > 0
    {
      let lease_shard = ShardId(lease.shard_id);
      let lease_epoch = Epoch(lease.epoch);
      let cur_missing_epoch = self
        .router
        .borrow()
        .route_shard(lease_shard, DeadlineMs(now_ms))
        .is_ok_and(|c| c.shard_epoch.is_none());
      if cur_missing_epoch {
        // Leave `expire_ms` unset: `lease.expire_ms` belongs to the remote shard clock domain.
        let _ = self
          .router
          .borrow_mut()
          .apply_stale_hint(lease_shard, t.owner, lease_epoch, None);
        self.invalidate_scan_cache();
      }
    }
    res.map_err(client_err_to_kv)
  }

  /// Renews an active reader lease bound to `(target.owner, lease.shard_id, lease.epoch)`.
  pub async fn reader_renew_with_budget(
    &self,
    target: RouteTarget,
    mut req: KvReaderRenewReq,
    budget: CallBudget,
  ) -> Result<KvReaderLease, KvRpcErr> {
    if budget.is_expired() {
      return Err(KvRpcErr::Timeout);
    }
    req.wire_ver = KV_WIRE_VERSION;
    let shard = ShardId(req.lease.shard_id);
    let epoch = Epoch(req.lease.epoch);
    let res = if target.is_local {
      self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
      run_with_budget(
        budget,
        self.local_store.reader_renew(shard, Some(epoch), req),
      )
      .await
      .map_err(RouteRetryErr::App)
    } else {
      self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
      self
        .call_peer_unary::<KvReaderRenewReq, KvReaderLease>(
          target.owner,
          SVC_KV,
          M_READER_RENEW,
          &req,
          CallOpts::default().with_budget(budget),
        )
        .await
    };
    self.invalidate_on_route_err(shard, &res);
    res.map_err(client_err_to_kv)
  }

  /// Explicitly releases an active reader lease bound to `(target.owner, lease.shard_id, lease.epoch)`.
  pub async fn reader_release_with_budget(
    &self,
    target: RouteTarget,
    mut req: KvReaderReleaseReq,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    if budget.is_expired() {
      return Err(KvRpcErr::Timeout);
    }
    req.wire_ver = KV_WIRE_VERSION;
    let shard = ShardId(req.lease.shard_id);
    let epoch = Epoch(req.lease.epoch);
    let res = if target.is_local {
      self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
      run_with_budget(
        budget,
        self.local_store.reader_release(shard, Some(epoch), req),
      )
      .await
      .map(|()| KvAck { ok: true })
      .map_err(RouteRetryErr::App)
    } else {
      self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
      self
        .call_peer_unary::<KvReaderReleaseReq, KvAck>(
          target.owner,
          SVC_KV,
          M_READER_RELEASE,
          &req,
          CallOpts::default().with_budget(budget),
        )
        .await
    };
    self.invalidate_on_route_err(shard, &res);
    res.map(|_| ()).map_err(client_err_to_kv)
  }

  /// Reports one member's current safe-point observation to the shard owner.
  pub async fn reader_report_safe_with_budget(
    &self,
    target: RouteTarget,
    mut req: KvMemberSafeReportReq,
    budget: CallBudget,
  ) -> Result<KvMemberSafeReportResp, KvRpcErr> {
    if budget.is_expired() {
      return Err(KvRpcErr::Timeout);
    }
    req.wire_ver = KV_WIRE_VERSION;
    if req.epoch.is_none() {
      req.epoch = target.shard_epoch.map(|epoch| epoch.0);
    }
    let shard = ShardId(req.shard_id);
    let epoch = req.epoch.map(Epoch);
    let res = if target.is_local {
      self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
      run_with_budget(
        budget,
        self.local_store.reader_report_safe(shard, epoch, req),
      )
      .await
      .map_err(RouteRetryErr::App)
    } else {
      self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
      self
        .call_peer_unary::<KvMemberSafeReportReq, KvMemberSafeReportResp>(
          target.owner,
          SVC_KV,
          M_READER_REPORT_SAFE,
          &req,
          CallOpts::default().with_budget(budget),
        )
        .await
    };
    self.invalidate_on_route_err(shard, &res);
    res.map_err(client_err_to_kv)
  }

  /// Snapshot MVCC `M_TXN_GET_LEASED` bound directly to the registered reader lease's epoch.
  pub async fn txn_get_leased_with_budget(
    &self,
    target: RouteTarget,
    mut req: KvTxnGetLeasedReq,
    budget: CallBudget,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    if budget.is_expired() {
      return Err(KvRpcErr::Timeout);
    }
    req.wire_ver = KV_WIRE_VERSION;
    let shard = ShardId(req.lease.shard_id);
    let epoch = Epoch(req.lease.epoch);
    let res = if target.is_local {
      self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
      run_with_budget(
        budget,
        self.local_store.txn_get_leased(shard, Some(epoch), req),
      )
      .await
      .map_err(RouteRetryErr::App)
    } else {
      self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
      self
        .call_peer_read::<KvTxnGetLeasedReq, KvTxnGetResp>(
          target.owner,
          SVC_KV,
          M_TXN_GET_LEASED,
          &req,
          CallOpts::default().with_budget(budget),
        )
        .await
    };
    self.invalidate_on_route_err(shard, &res);
    res.map_err(client_err_to_kv)
  }

  /// Snapshot MVCC `M_TXN_SCAN_LEASED` bound directly to the registered reader lease's epoch.
  pub async fn txn_scan_leased_with_budget(
    &self,
    target: RouteTarget,
    mut req: KvTxnScanLeasedReq,
    budget: CallBudget,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    if budget.is_expired() {
      return Err(KvRpcErr::Timeout);
    }
    req.wire_ver = KV_WIRE_VERSION;
    let shard = ShardId(req.lease.shard_id);
    let epoch = Epoch(req.lease.epoch);
    let res = if target.is_local {
      self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
      run_with_budget(
        budget,
        self.local_store.txn_scan_leased(shard, Some(epoch), req),
      )
      .await
      .map_err(RouteRetryErr::App)
    } else {
      self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
      self
        .call_peer_read::<KvTxnScanLeasedReq, KvTxnScanResp>(
          target.owner,
          SVC_KV,
          M_TXN_SCAN_LEASED,
          &req,
          CallOpts::default().with_budget(budget),
        )
        .await
    };
    self.invalidate_on_route_err(shard, &res);
    res.map_err(client_err_to_kv)
  }
}
