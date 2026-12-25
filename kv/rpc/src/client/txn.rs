//! 2PC, MVCC snapshot, pessimistic lock, and fenced range-delete RPC client methods.

use anydb_cluster_route::{RouteErr, RouteRetryErr, RouteTarget};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_rpc::{CallBudget, CallOpts};
use hio_trait::UdpDriver;
use hlc_clock::HlcTs;

use super::{
  KvRpcClient,
  err::{check_budget, client_err_to_kv, deadline_from_budget},
};
use crate::{
  proto::{
    KV_WIRE_VERSION, KvAck, KvRpcErr, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp,
    KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq,
    KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
    KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, M_POLL_CDC, M_TXN_ABORT, M_TXN_COMMIT,
    M_TXN_DELETE_RANGE, M_TXN_GET, M_TXN_LOCK, M_TXN_PREPARE, M_TXN_SCAN, M_TXN_STATUS,
    M_TXN_UNLOCK, M_TXN_UNLOCK_PESS, SVC_KV,
  },
  proto_cdc::{KvPollCdcReq, KvPollCdcResp},
  server::KvLocalStore,
};

impl<D: UdpDriver + 'static, S: KvLocalStore> KvRpcClient<D, S> {
  /// Fenced 2PC `prepare` directly to `target_owner` with exact `(shard, epoch)` and NO leader switch.
  pub async fn txn_prepare_fenced(
    &self,
    target_owner: NodeId,
    shard: ShardId,
    epoch: Epoch,
    mut req: KvTxnPrepareReq,
    budget: CallBudget,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    if budget.is_expired() {
      return Err(KvRpcErr::Timeout);
    }
    req.shard_id = shard.0;
    req.epoch = Some(epoch.0);
    let self_node = self.self_node();
    if target_owner == self_node {
      self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
      return self.local_store.txn_prepare(shard, Some(epoch), req).await;
    }
    self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
    let idem_key = self.alloc_idem_key();
    let res = self
      .call_peer_unary::<KvTxnPrepareReq, KvTxnPrepareResp>(
        target_owner,
        SVC_KV,
        M_TXN_PREPARE,
        &req,
        CallOpts::default()
          .with_budget(budget)
          .with_idem_key(idem_key),
      )
      .await;
    if let Err(RouteRetryErr::Route(RouteErr::Transport(_))) = &res {
      self.nudge_topo_refresh(shard);
    }
    res.map_err(client_err_to_kv)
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
    if budget.is_expired() {
      return Err(KvRpcErr::Timeout);
    }
    req.shard_id = shard.0;
    req.epoch = Some(epoch.0);
    let self_node = self.self_node();
    if target_owner == self_node {
      self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
      return self.local_store.txn_commit(shard, Some(epoch), req).await;
    }
    self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
    let idem_key = self.alloc_idem_key();
    let res = self
      .call_peer_unary::<KvTxnCommitReq, KvTxnCommitResp>(
        target_owner,
        SVC_KV,
        M_TXN_COMMIT,
        &req,
        CallOpts::default()
          .with_budget(budget)
          .with_idem_key(idem_key),
      )
      .await;
    if let Err(RouteRetryErr::Route(RouteErr::Transport(_))) = &res {
      self.nudge_topo_refresh(shard);
    }
    res.map_err(client_err_to_kv)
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
    if budget.is_expired() {
      return Err(KvRpcErr::Timeout);
    }
    req.wire_ver = KV_WIRE_VERSION;
    req.shard_id = shard.0;
    req.epoch = Some(epoch.0);
    let self_node = self.self_node();
    if target_owner == self_node {
      self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
      return self
        .local_store
        .txn_delete_range(shard, Some(epoch), req)
        .await;
    }
    self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
    let idem_key = self.alloc_idem_key();
    let res = self
      .call_peer_unary::<KvTxnDeleteRangeReq, KvTxnDeleteRangeResp>(
        target_owner,
        SVC_KV,
        M_TXN_DELETE_RANGE,
        &req,
        CallOpts::default()
          .with_budget(budget)
          .with_idem_key(idem_key),
      )
      .await;
    if let Err(RouteRetryErr::Route(RouteErr::Transport(_))) = &res {
      self.nudge_topo_refresh(shard);
    }
    res.map_err(client_err_to_kv)
  }

  /// Routed 2PC `prepare` (prewrite) RPC keyed by `route_key`.
  pub async fn txn_prepare(
    &self,
    route_key: &[u8],
    req: KvTxnPrepareReq,
    now_ms: u64,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    let budget = CallBudget::from_timeout(self.timeout);
    let idem_key = self.alloc_idem_key();
    let res = self
      .exec_routed_with_retry(route_key, now_ms, budget, |target| {
        let mut routed_req = req.clone();
        routed_req.shard_id = target.shard.0;
        routed_req.epoch = target.shard_epoch.map(|e| e.0);
        async move {
          check_budget(budget)?;
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .txn_prepare(target.shard, target.shard_epoch, routed_req)
              .await
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          self
            .call_peer_unary::<KvTxnPrepareReq, KvTxnPrepareResp>(
              target.owner,
              SVC_KV,
              M_TXN_PREPARE,
              &routed_req,
              CallOpts::default()
                .with_budget(budget)
                .with_idem_key(idem_key),
            )
            .await
        }
      })
      .await;
    res.map_err(client_err_to_kv)
  }

  /// Routed 2PC `commit` RPC keyed by `route_key`.
  pub async fn txn_commit(
    &self,
    route_key: &[u8],
    req: KvTxnCommitReq,
    now_ms: u64,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    let budget = CallBudget::from_timeout(self.timeout);
    self
      .txn_commit_with_budget(route_key, req, now_ms, budget)
      .await
  }

  /// Routed 2PC `commit` RPC sharing an explicit monotonic `budget`.
  pub async fn txn_commit_with_budget(
    &self,
    route_key: &[u8],
    req: KvTxnCommitReq,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    let idem_key = self.alloc_idem_key();
    let res = self
      .exec_routed_with_retry(route_key, now_ms, budget, |target| {
        let mut routed_req = req.clone();
        routed_req.shard_id = target.shard.0;
        routed_req.epoch = target.shard_epoch.map(|e| e.0);
        async move {
          check_budget(budget)?;
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .txn_commit(target.shard, target.shard_epoch, routed_req)
              .await
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          self
            .call_peer_unary::<KvTxnCommitReq, KvTxnCommitResp>(
              target.owner,
              SVC_KV,
              M_TXN_COMMIT,
              &routed_req,
              CallOpts::default()
                .with_budget(budget)
                .with_idem_key(idem_key),
            )
            .await
        }
      })
      .await;
    res.map_err(client_err_to_kv)
  }

  /// Routed 2PC `abort` RPC keyed by `route_key`.
  pub async fn txn_abort(
    &self,
    route_key: &[u8],
    req: KvTxnAbortReq,
    now_ms: u64,
  ) -> Result<(), KvRpcErr> {
    let budget = CallBudget::from_timeout(self.timeout);
    self
      .txn_abort_with_budget(route_key, req, now_ms, budget)
      .await
  }

  /// Routed 2PC `abort` RPC sharing an explicit monotonic `budget`.
  pub async fn txn_abort_with_budget(
    &self,
    route_key: &[u8],
    req: KvTxnAbortReq,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    let idem_key = self.alloc_idem_key();
    let res = self
      .exec_routed_with_retry(route_key, now_ms, budget, |target| {
        let mut routed_req = req.clone();
        routed_req.shard_id = target.shard.0;
        routed_req.epoch = target.shard_epoch.map(|e| e.0);
        async move {
          check_budget(budget)?;
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .txn_abort(target.shard, target.shard_epoch, routed_req)
              .await
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let _: KvAck = self
            .call_peer_unary(
              target.owner,
              SVC_KV,
              M_TXN_ABORT,
              &routed_req,
              CallOpts::default()
                .with_budget(budget)
                .with_idem_key(idem_key),
            )
            .await?;
          Ok(())
        }
      })
      .await;
    res.map_err(client_err_to_kv)
  }

  /// Routed 2PC `status` RPC keyed by `primary_key`.
  pub async fn txn_status(
    &self,
    primary_key: &[u8],
    txn_id: u64,
    start_ms: u64,
    start_log: u32,
    now_ms: u64,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    let budget = CallBudget::from_timeout(self.timeout);
    self
      .txn_status_with_budget(
        primary_key,
        txn_id,
        HlcTs::new(start_ms, start_log),
        now_ms,
        budget,
      )
      .await
  }

  /// Routed 2PC `status` RPC sharing an explicit monotonic `budget`.
  pub async fn txn_status_with_budget(
    &self,
    primary_key: &[u8],
    txn_id: u64,
    start_ts: HlcTs,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    let res = self
      .exec_routed_with_retry(primary_key, now_ms, budget, |target| {
        let req = KvTxnStatusReq {
          shard_id: target.shard.0,
          epoch: target.shard_epoch.map(|e| e.0),
          txn_id,
          start_ms: start_ts.physical_ms,
          start_log: start_ts.logical,
        };
        async move {
          check_budget(budget)?;
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .txn_status(target.shard, target.shard_epoch, req)
              .await
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          self
            .call_peer_unary(
              target.owner,
              SVC_KV,
              M_TXN_STATUS,
              &req,
              CallOpts::default().with_budget(budget),
            )
            .await
        }
      })
      .await;
    res.map_err(client_err_to_kv)
  }

  /// Routed 2PC `unlock` RPC keyed by `route_key`.
  pub async fn txn_unlock(
    &self,
    route_key: &[u8],
    req: KvTxnUnlockReq,
    now_ms: u64,
  ) -> Result<(), KvRpcErr> {
    self
      .txn_unlock_with_budget(
        route_key,
        req,
        now_ms,
        CallBudget::from_timeout(self.timeout),
      )
      .await
  }

  /// Routed 2PC `unlock` RPC sharing an explicit monotonic `budget`.
  pub async fn txn_unlock_with_budget(
    &self,
    route_key: &[u8],
    req: KvTxnUnlockReq,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    let idem_key = self.alloc_idem_key();
    let res = self
      .exec_routed_with_retry(route_key, now_ms, budget, |target| {
        let mut routed_req = req.clone();
        routed_req.shard_id = target.shard.0;
        routed_req.epoch = target.shard_epoch.map(|e| e.0);
        async move {
          check_budget(budget)?;
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .txn_unlock(target.shard, target.shard_epoch, routed_req)
              .await
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let _: KvAck = self
            .call_peer_unary(
              target.owner,
              SVC_KV,
              M_TXN_UNLOCK,
              &routed_req,
              CallOpts::default()
                .with_budget(budget)
                .with_idem_key(idem_key),
            )
            .await?;
          Ok(())
        }
      })
      .await;
    res.map_err(client_err_to_kv)
  }

  /// Routed snapshot MVCC `txn_get` RPC keyed by `key`.
  pub async fn txn_get(
    &self,
    key: &[u8],
    read_ms: u64,
    read_log: u32,
    now_ms: u64,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    let budget = CallBudget::from_timeout(self.timeout);
    self
      .txn_get_with_budget(key, read_ms, read_log, now_ms, budget)
      .await
  }

  /// Routed snapshot MVCC `txn_get` RPC sharing an explicit monotonic `budget`.
  pub async fn txn_get_with_budget(
    &self,
    key: &[u8],
    read_ms: u64,
    read_log: u32,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    let res = self
      .exec_routed_with_retry(key, now_ms, budget, |target| {
        let req = KvTxnGetReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: target.shard.0,
          epoch: target.shard_epoch.map(|e| e.0),
          key: key.to_vec(),
          read_ms,
          read_log,
        };
        async move {
          check_budget(budget)?;
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .txn_get(target.shard, target.shard_epoch, req)
              .await
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          self
            .call_peer_unary::<KvTxnGetReq, KvTxnGetResp>(
              target.owner,
              SVC_KV,
              M_TXN_GET,
              &req,
              CallOpts::default().with_budget(budget),
            )
            .await
        }
      })
      .await;
    res.map_err(client_err_to_kv)
  }

  /// Snapshot MVCC `M_TXN_SCAN` targeting an explicit shard with `StaleEpoch` retry under `budget`.
  pub async fn txn_scan_shard_with_budget(
    &self,
    target: RouteTarget,
    mut req: KvTxnScanReq,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    req.wire_ver = KV_WIRE_VERSION;
    let res = self
      .exec_shard_with_retry(target, budget, now_ms, |t| {
        let mut r = req.clone();
        r.shard_id = t.shard.0;
        r.epoch = t.shard_epoch.map(|e| e.0);
        async move {
          check_budget(budget)?;
          if t.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .txn_scan(t.shard, t.shard_epoch, r)
              .await
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          self
            .call_peer_unary::<KvTxnScanReq, KvTxnScanResp>(
              t.owner,
              SVC_KV,
              M_TXN_SCAN,
              &r,
              CallOpts::default().with_budget(budget),
            )
            .await
        }
      })
      .await;
    res.map_err(client_err_to_kv)
  }

  /// Persistent shard CDC `M_POLL_CDC` targeting an explicit shard with `StaleEpoch` retry.
  pub async fn poll_cdc_shard_with_budget(
    &self,
    target: RouteTarget,
    mut req: KvPollCdcReq,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    req.wire_ver = KV_WIRE_VERSION;
    let res = self
      .exec_shard_with_retry(target, budget, now_ms, |t| {
        let mut r = req.clone();
        r.shard_id = t.shard.0;
        r.epoch = t.shard_epoch.map(|e| e.0);
        async move {
          check_budget(budget)?;
          if t.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .poll_cdc(t.shard, t.shard_epoch, r)
              .await
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          self
            .call_peer_unary::<KvPollCdcReq, KvPollCdcResp>(
              t.owner,
              SVC_KV,
              M_POLL_CDC,
              &r,
              CallOpts::default().with_budget(budget),
            )
            .await
        }
      })
      .await;
    res.map_err(client_err_to_kv)
  }

  /// Routed pessimistic `M_TXN_LOCK` RPC sharing an explicit monotonic `budget`.
  pub async fn txn_lock_with_budget(
    &self,
    route_key: &[u8],
    mut req: KvTxnLockReq,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    req.wire_ver = KV_WIRE_VERSION;
    let res = self
      .exec_routed_with_retry(route_key, now_ms, budget, |target| {
        let mut routed_req = req.clone();
        routed_req.shard_id = target.shard.0;
        routed_req.epoch = target.shard_epoch.map(|e| e.0);
        async move {
          check_budget(budget)?;
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            let Some(rem) = budget.remaining() else {
              return Err(RouteRetryErr::App(KvRpcErr::Timeout));
            };
            let dl = deadline_from_budget(budget).map_err(RouteRetryErr::App)?;
            return match hio_exec::timeout(
              rem,
              self
                .local_store
                .txn_lock(target.shard, target.shard_epoch, routed_req, Some(dl)),
            )
            .await
            {
              Ok(res) => res.map_err(RouteRetryErr::App),
              Err(_) => Err(RouteRetryErr::App(KvRpcErr::Timeout)),
            };
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          self
            .call_peer_unary::<KvTxnLockReq, KvTxnLockResp>(
              target.owner,
              SVC_KV,
              M_TXN_LOCK,
              &routed_req,
              CallOpts::default().with_budget(budget),
            )
            .await
        }
      })
      .await;
    res.map_err(client_err_to_kv)
  }

  /// Routed pessimistic `M_TXN_UNLOCK_PESS` RPC sharing an explicit monotonic `budget`.
  pub async fn txn_unlock_pess_with_budget(
    &self,
    route_key: &[u8],
    mut req: KvTxnUnlockPessReq,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    req.wire_ver = KV_WIRE_VERSION;
    let res = self
      .exec_routed_with_retry(route_key, now_ms, budget, |target| {
        let mut routed_req = req.clone();
        routed_req.shard_id = target.shard.0;
        routed_req.epoch = target.shard_epoch.map(|e| e.0);
        async move {
          check_budget(budget)?;
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .txn_unlock_pess(target.shard, target.shard_epoch, routed_req)
              .await
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let _: KvAck = self
            .call_peer_unary(
              target.owner,
              SVC_KV,
              M_TXN_UNLOCK_PESS,
              &routed_req,
              CallOpts::default().with_budget(budget),
            )
            .await?;
          Ok(())
        }
      })
      .await;
    res.map_err(client_err_to_kv)
  }
}
