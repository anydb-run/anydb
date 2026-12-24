//! 2PC, MVCC snapshot, pessimistic lock, and fenced range-delete RPC client methods.

use core::future::Future;

use anydb_cluster_route::{RouteRetryErr, RouteTarget};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_rpc::{CallBudget, CallOpts};
use hio_trait::UdpDriver;
use hlc_clock::HlcTs;

use super::{
  KvRpcClient,
  err::{check_budget, client_err_to_kv, deadline_from_budget},
  refresh::{budget_deadline_ns, check_budget_deadline},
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
      return self
        .local_store
        .txn_prepare(shard, Some(epoch), req)
        .await;
    }
    self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
    let idem_key = self.alloc_idem_key();
    self
      .call_peer_unary::<KvTxnPrepareReq, KvTxnPrepareResp>(
        target_owner,
        SVC_KV,
        M_TXN_PREPARE,
        &req,
        CallOpts::default().with_budget(budget).with_idem_key(idem_key),
      )
      .await
      .map_err(client_err_to_kv)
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
    self
      .call_peer_unary::<KvTxnCommitReq, KvTxnCommitResp>(
        target_owner,
        SVC_KV,
        M_TXN_COMMIT,
        &req,
        CallOpts::default().with_budget(budget).with_idem_key(idem_key),
      )
      .await
      .map_err(client_err_to_kv)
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
    self
      .call_peer_unary::<KvTxnDeleteRangeReq, KvTxnDeleteRangeResp>(
        target_owner,
        SVC_KV,
        M_TXN_DELETE_RANGE,
        &req,
        CallOpts::default().with_budget(budget).with_idem_key(idem_key),
      )
      .await
      .map_err(client_err_to_kv)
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
              CallOpts::default().with_budget(budget).with_idem_key(idem_key),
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
    self.txn_commit_with_budget(route_key, req, now_ms, budget).await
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
              CallOpts::default().with_budget(budget).with_idem_key(idem_key),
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
    self.txn_abort_with_budget(route_key, req, now_ms, budget).await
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
              CallOpts::default().with_budget(budget).with_idem_key(idem_key),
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
  pub async fn txn_unlock(&self, route_key: &[u8], req: KvTxnUnlockReq, now_ms: u64) -> Result<(), KvRpcErr> {
    self.txn_unlock_with_budget(route_key, req, now_ms, CallBudget::from_timeout(self.timeout)).await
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
              CallOpts::default().with_budget(budget).with_idem_key(idem_key),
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

  async fn exec_shard_with_retry<T, F, Fut>(
    &self,
    mut target: RouteTarget,
    budget: CallBudget,
    now_ms: u64,
    mut exec: F,
  ) -> Result<T, KvRpcErr>
  where
    F: FnMut(RouteTarget) -> Fut,
    Fut: Future<Output = Result<T, KvRpcErr>>,
  {
    let deadline_ns = budget_deadline_ns(budget)?;
    let mut attempts = 0_u32;
    let res: Result<T, KvRpcErr> = loop {
      if let Err(err) = check_budget_deadline(budget, deadline_ns) {
        break Err(err);
      }
      match exec(target).await {
        Ok(resp) => break Ok(resp),
        Err(KvRpcErr::StaleEpoch { shard, expected, hint_owner }) => {
          attempts = attempts.saturating_add(1);
          if attempts > self.max_retry {
            break Err(KvRpcErr::StaleEpoch { shard, expected, hint_owner });
          }
          let mut hint_slot = None;
          if let Err(err) = self
            .request_topo_refresh(shard, now_ms, budget, deadline_ns, &mut hint_slot)
            .await
            .map_err(client_err_to_kv)
          {
            break Err(err);
          }
          let mut next = match self.route_shard(shard, now_ms).map_err(|e| client_err_to_kv(e.into())) {
            Ok(n) => n,
            Err(err) => break Err(err),
          };
          if next.owner == target.owner && next.shard_epoch == target.shard_epoch {
            let max_ep = self.router.borrow().topo().shard_max_epoch(shard);
            let is_routable = |owner: NodeId| {
              self.router.borrow().topo().member(owner).is_some_and(|m| m.is_role_routable(NodeRoleMask::DATA))
            };
            let mut adopted = false;
            if let Some((h_shard, h_owner, h_epoch)) = hint_slot
              && h_shard == shard
              && target.shard_epoch.is_none_or(|cur| h_epoch > cur)
              && max_ep.is_none_or(|m| h_epoch > m)
              && is_routable(h_owner)
            {
              next.owner = h_owner;
              next.is_local = h_owner == self.self_node();
              next.shard_epoch = Some(h_epoch);
              adopted = true;
            }
            if !adopted
              && let Some(new_owner) = hint_owner
              && target.shard_epoch.is_none_or(|cur| expected > cur)
              && max_ep.is_none_or(|m| expected > m)
              && is_routable(new_owner)
            {
              next.owner = new_owner;
              next.is_local = new_owner == self.self_node();
              next.shard_epoch = Some(expected);
              adopted = true;
            }
            if !adopted {
              break Err(KvRpcErr::StaleEpoch { shard, expected, hint_owner });
            }
          }
          if next.owner == target.owner && next.shard_epoch == target.shard_epoch {
            break Err(KvRpcErr::StaleEpoch { shard, expected, hint_owner });
          }
          target = next;
        }
        Err(KvRpcErr::NotHeld(shard)) => {
          attempts = attempts.saturating_add(1);
          if attempts > self.max_retry {
            break Err(KvRpcErr::NotHeld(shard));
          }
          let mut hint_slot = None;
          if let Err(err) = self
            .request_topo_refresh(shard, now_ms, budget, deadline_ns, &mut hint_slot)
            .await
            .map_err(client_err_to_kv)
          {
            break Err(err);
          }
          let mut next = match self.route_shard(shard, now_ms).map_err(|e| client_err_to_kv(e.into())) {
            Ok(n) => n,
            Err(err) => break Err(err),
          };
          if next.owner == target.owner
            && next.shard_epoch == target.shard_epoch
            && let Some((h_shard, h_owner, h_epoch)) = hint_slot
            && h_shard == shard
            && target.shard_epoch.is_none_or(|cur| h_epoch > cur)
            && self.router.borrow().topo().member(h_owner).is_some_and(|m| m.is_role_routable(NodeRoleMask::DATA))
          {
            next.owner = h_owner;
            next.is_local = h_owner == self.self_node();
            next.shard_epoch = Some(h_epoch);
          }
          if next.owner == target.owner && next.shard_epoch == target.shard_epoch {
            if self.topo_refresh.is_none() || !self.retry_backoff(budget, attempts).await {
              break Err(KvRpcErr::NotHeld(shard));
            }
          } else {
            target = next;
          }
        }
        Err(KvRpcErr::Unavailable(msg)) if self.topo_refresh.is_some() => {
          attempts = attempts.saturating_add(1);
          if attempts > self.max_retry {
            break Err(KvRpcErr::Unavailable(msg));
          }
          let mut hint_slot = None;
          if let Err(err) = self
            .request_topo_refresh(target.shard, now_ms, budget, deadline_ns, &mut hint_slot)
            .await
            .map_err(client_err_to_kv)
          {
            break Err(err);
          }
          let next = match self.route_shard(target.shard, now_ms).map_err(|e| client_err_to_kv(e.into())) {
            Ok(n) => n,
            Err(err) => break Err(err),
          };
          target = next;
          if !self.retry_backoff(budget, attempts).await {
            break Err(KvRpcErr::Unavailable(msg));
          }
        }
        Err(KvRpcErr::Internal(msg))
          if !target.is_local && self.topo_refresh.is_some() && !self.has_live_peer(target.owner) =>
        {
          attempts = attempts.saturating_add(1);
          if attempts > self.max_retry {
            break Err(KvRpcErr::Internal(msg));
          }
          let mut hint_slot = None;
          let applied_refresh = match self
            .request_topo_refresh(target.shard, now_ms, budget, deadline_ns, &mut hint_slot)
            .await
            .map_err(client_err_to_kv)
          {
            Ok(v) => v,
            Err(err) => break Err(err),
          };
          let next = match self.route_shard(target.shard, now_ms).map_err(|e| client_err_to_kv(e.into())) {
            Ok(n) => n,
            Err(err) => break Err(err),
          };
          let target_changed = next.owner != target.owner || next.shard_epoch != target.shard_epoch;
          let reconnected = next.is_local || self.has_live_peer(next.owner);
          if !applied_refresh && !target_changed && !reconnected {
            break Err(KvRpcErr::Internal(msg));
          }
          target = next;
        }
        Err(err) => break Err(err),
      }
    };
    if let Err(ref err) = res
      && matches!(
        err,
        KvRpcErr::Timeout
          | KvRpcErr::NotHeld(_)
          | KvRpcErr::Unavailable(_)
          | KvRpcErr::StaleEpoch { .. }
          | KvRpcErr::Internal(_)
          | KvRpcErr::NotOwner { .. }
      )
    {
      self.warn(format_args!(
        "kv_rpc exec_shard_with_retry err: shard={} owner={} is_local={} attempts={attempts} topo_ver={} err={err}",
        target.shard.0, target.owner.0, target.is_local, self.topo_ver()
      ));
    }
    res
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
    self
      .exec_shard_with_retry(target, budget, now_ms, |t| {
        let mut r = req.clone();
        r.shard_id = t.shard.0;
        r.epoch = t.shard_epoch.map(|e| e.0);
        async move {
          if t.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self.local_store.txn_scan(t.shard, t.shard_epoch, r).await;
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
            .map_err(client_err_to_kv)
        }
      })
      .await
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
    self
      .exec_shard_with_retry(target, budget, now_ms, |t| {
        let mut r = req.clone();
        r.shard_id = t.shard.0;
        r.epoch = t.shard_epoch.map(|e| e.0);
        async move {
          if t.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self.local_store.poll_cdc(t.shard, t.shard_epoch, r).await;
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
            .map_err(client_err_to_kv)
        }
      })
      .await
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
