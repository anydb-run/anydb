//! 2PC, MVCC snapshot, pessimistic lock, and fenced range-delete RPC client methods.

use anydb_cluster_route::{RouteErr, RouteResult, RouteTarget};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio_rpc::{CallBudget, CallOpts, RpcErr};
use hio_trait::UdpDriver;
use hlc_clock::HlcTs;

use super::{
  KvRpcClient,
  refresh::{budget_deadline_ns, check_budget_deadline},
};
use crate::{
  proto::{
    KV_WIRE_VERSION, KvAck, KvRpcErr, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp,
    KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq,
    KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
    KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, M_TXN_ABORT, M_TXN_COMMIT,
    M_TXN_DELETE_RANGE, M_TXN_GET, M_TXN_LOCK, M_TXN_PREPARE, M_TXN_SCAN, M_TXN_STATUS,
    M_TXN_UNLOCK, M_TXN_UNLOCK_PESS, SVC_KV, decode_err,
  },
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
    let client = self.peer_client(target_owner).map_err(route_to_kv_err)?;
    let idem_key = self.alloc_idem_key();
    client
      .unary_with_opts::<KvTxnPrepareReq, KvTxnPrepareResp>(
        SVC_KV,
        M_TXN_PREPARE,
        &req,
        CallOpts::default().with_budget(budget).with_idem_key(idem_key),
      )
      .await
      .map_err(|err| route_to_kv_err(map_rpc_err(err)))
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
    let client = self.peer_client(target_owner).map_err(route_to_kv_err)?;
    let idem_key = self.alloc_idem_key();
    client
      .unary_with_opts::<KvTxnCommitReq, KvTxnCommitResp>(
        SVC_KV,
        M_TXN_COMMIT,
        &req,
        CallOpts::default().with_budget(budget).with_idem_key(idem_key),
      )
      .await
      .map_err(|err| route_to_kv_err(map_rpc_err(err)))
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
    let client = self.peer_client(target_owner).map_err(route_to_kv_err)?;
    let idem_key = self.alloc_idem_key();
    client
      .unary_with_opts::<KvTxnDeleteRangeReq, KvTxnDeleteRangeResp>(
        SVC_KV,
        M_TXN_DELETE_RANGE,
        &req,
        CallOpts::default().with_budget(budget).with_idem_key(idem_key),
      )
      .await
      .map_err(|err| route_to_kv_err(map_rpc_err(err)))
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
              .map_err(map_kv_err);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let client = self.peer_client(target.owner)?;
          client
            .unary_with_opts::<KvTxnPrepareReq, KvTxnPrepareResp>(
              SVC_KV,
              M_TXN_PREPARE,
              &routed_req,
              CallOpts::default().with_budget(budget).with_idem_key(idem_key),
            )
            .await
            .map_err(map_rpc_err)
        }
      })
      .await;
    res.map_err(route_to_kv_err)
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
              .map_err(map_kv_err);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let client = self.peer_client(target.owner)?;
          client
            .unary_with_opts::<KvTxnCommitReq, KvTxnCommitResp>(
              SVC_KV,
              M_TXN_COMMIT,
              &routed_req,
              CallOpts::default().with_budget(budget).with_idem_key(idem_key),
            )
            .await
            .map_err(map_rpc_err)
        }
      })
      .await;
    res.map_err(route_to_kv_err)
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
              .map_err(map_kv_err);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let client = self.peer_client(target.owner)?;
          let _: KvAck = client
            .unary_with_opts(
              SVC_KV,
              M_TXN_ABORT,
              &routed_req,
              CallOpts::default().with_budget(budget).with_idem_key(idem_key),
            )
            .await
            .map_err(map_rpc_err)?;
          Ok(())
        }
      })
      .await;
    res.map_err(route_to_kv_err)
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
            return self.local_store.txn_status(target.shard, target.shard_epoch, req).await.map_err(map_kv_err);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let client = self.peer_client(target.owner)?;
          client
            .unary_with_opts(SVC_KV, M_TXN_STATUS, &req, CallOpts::default().with_budget(budget))
            .await
            .map_err(map_rpc_err)
        }
      })
      .await;
    res.map_err(route_to_kv_err)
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
              .map_err(map_kv_err);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let client = self.peer_client(target.owner)?;
          let _: KvAck = client
            .unary_with_opts(
              SVC_KV,
              M_TXN_UNLOCK,
              &routed_req,
              CallOpts::default().with_budget(budget).with_idem_key(idem_key),
            )
            .await
            .map_err(map_rpc_err)?;
          Ok(())
        }
      })
      .await;
    res.map_err(route_to_kv_err)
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
              .map_err(map_kv_err);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let client = self.peer_client(target.owner)?;
          client
            .unary_with_opts::<KvTxnGetReq, KvTxnGetResp>(
              SVC_KV,
              M_TXN_GET,
              &req,
              CallOpts::default().with_budget(budget),
            )
            .await
            .map_err(map_rpc_err)
        }
      })
      .await;
    res.map_err(route_to_kv_err)
  }

  /// Snapshot MVCC `M_TXN_SCAN` targeting an explicit shard with `StaleEpoch` retry under `budget`.
  pub async fn txn_scan_shard_with_budget(
    &self,
    mut target: RouteTarget,
    mut req: KvTxnScanReq,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    req.wire_ver = KV_WIRE_VERSION;
    let deadline_ns = budget_deadline_ns(budget)?;
    let mut attempts = 0_u32;
    loop {
      if check_budget_deadline(budget, deadline_ns).is_err() {
        return Err(KvRpcErr::Timeout);
      }
      req.shard_id = target.shard.0;
      req.epoch = target.shard_epoch.map(|e| e.0);
      let res = if target.is_local {
        self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
        self
          .local_store
          .txn_scan(target.shard, target.shard_epoch, req.clone())
          .await
      } else {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let client = self.peer_client(target.owner).map_err(route_to_kv_err)?;
        client
          .unary_with_opts::<KvTxnScanReq, KvTxnScanResp>(
            SVC_KV,
            M_TXN_SCAN,
            &req,
            CallOpts::default().with_budget(budget),
          )
          .await
          .map_err(|err| route_to_kv_err(map_rpc_err(err)))
      };
      match res {
        Ok(resp) => return Ok(resp),
        Err(KvRpcErr::StaleEpoch {
          shard,
          expected,
          hint_owner,
        }) => {
          attempts = attempts.saturating_add(1);
          if attempts > self.max_retry {
            return Err(KvRpcErr::StaleEpoch {
              shard,
              expected,
              hint_owner,
            });
          }
          let mut hint_slot = None;
          let _ = self
            .request_topo_refresh(shard, now_ms, budget, deadline_ns, &mut hint_slot)
            .await
            .map_err(route_to_kv_err)?;
          let fresh = self
            .route_shard(shard, now_ms)
            .map_err(route_to_kv_err)?;
          let mut next = fresh;
          if next.owner == target.owner && next.shard_epoch == target.shard_epoch {
            let max_ep = self.router.borrow().topo().shard_max_epoch(shard);
            let is_routable = |owner: NodeId| {
              self
                .router
                .borrow()
                .topo()
                .member(owner)
                .is_some_and(|m| m.is_role_routable(NodeRoleMask::DATA))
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
              return Err(KvRpcErr::StaleEpoch {
                shard,
                expected,
                hint_owner,
              });
            }
          }
          if next.owner == target.owner && next.shard_epoch == target.shard_epoch {
            return Err(KvRpcErr::StaleEpoch {
              shard,
              expected,
              hint_owner,
            });
          }
          target = next;
        }
        Err(err) => return Err(err),
      }
    }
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
              return Err(map_kv_err(KvRpcErr::Timeout));
            };
            let dl = deadline_from_budget(budget).map_err(map_kv_err)?;
            return match hio_exec::timeout(
              rem,
              self
                .local_store
                .txn_lock(target.shard, target.shard_epoch, routed_req, Some(dl)),
            )
            .await
            {
              Ok(res) => res.map_err(map_kv_err),
              Err(_) => Err(map_kv_err(KvRpcErr::Timeout)),
            };
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let client = self.peer_client(target.owner)?;
          client
            .unary_with_opts::<KvTxnLockReq, KvTxnLockResp>(
              SVC_KV,
              M_TXN_LOCK,
              &routed_req,
              CallOpts::default().with_budget(budget),
            )
            .await
            .map_err(map_rpc_err)
        }
      })
      .await;
    res.map_err(route_to_kv_err)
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
              .map_err(map_kv_err);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let client = self.peer_client(target.owner)?;
          let _: KvAck = client
            .unary_with_opts(
              SVC_KV,
              M_TXN_UNLOCK_PESS,
              &routed_req,
              CallOpts::default().with_budget(budget),
            )
            .await
            .map_err(map_rpc_err)?;
          Ok(())
        }
      })
      .await;
    res.map_err(route_to_kv_err)
  }
}

pub(super) fn check_budget(budget: CallBudget) -> RouteResult<()> {
  if budget.is_expired() {
    return Err(RouteErr::Transport(Box::from("__kv_err:timeout")));
  }
  Ok(())
}

pub(super) fn deadline_from_budget(budget: CallBudget) -> Result<DeadlineMs, KvRpcErr> {
  let rem = budget.remaining().ok_or(KvRpcErr::Timeout)?;
  let now_ms = hio_exec::try_now_ms()
    .map_err(|_| KvRpcErr::Internal("hio runtime monotonic clock unavailable".into()))?;
  let delta_ms = u64::try_from(rem.as_millis()).unwrap_or(u64::MAX).max(1);
  Ok(DeadlineMs::new(now_ms.saturating_add(delta_ms)))
}

pub(super) fn map_kv_err(err: KvRpcErr) -> RouteErr {
  let tag = match err {
    KvRpcErr::StaleEpoch { shard, expected, hint_owner } => {
      return RouteErr::StaleEpoch { shard, expected, hint_owner };
    }
    KvRpcErr::KeyLocked => "__kv_err:key_locked",
    KvRpcErr::Conflict => "__kv_err:conflict",
    KvRpcErr::AlreadyExists => "__kv_err:already_exists",
    KvRpcErr::KeyNotFound => "__kv_err:key_not_found",
    KvRpcErr::VersionMismatch => "__kv_err:version_mismatch",
    KvRpcErr::Timeout => "__kv_err:timeout",
    KvRpcErr::InvalidRange => "__kv_err:invalid_range",
    KvRpcErr::KeyTooLarge => "__kv_err:key_too_large",
    KvRpcErr::NotOwner { expected, actual } => {
      return RouteErr::Transport(format!("__kv_err:not_owner:{}:{}", expected.0, actual.0).into());
    }
    other => return RouteErr::Transport(other.to_string().into()),
  };
  RouteErr::Transport(Box::from(tag))
}

pub(super) fn route_to_kv_err(err: RouteErr) -> KvRpcErr {
  match err {
    RouteErr::StaleEpoch { shard, expected, hint_owner } => {
      KvRpcErr::StaleEpoch { shard, expected, hint_owner }
    }
    RouteErr::Transport(msg) => match msg.as_ref() {
      "__kv_err:key_locked" => KvRpcErr::KeyLocked,
      "__kv_err:conflict" => KvRpcErr::Conflict,
      "__kv_err:already_exists" => KvRpcErr::AlreadyExists,
      "__kv_err:key_not_found" => KvRpcErr::KeyNotFound,
      "__kv_err:version_mismatch" => KvRpcErr::VersionMismatch,
      "__kv_err:timeout" => KvRpcErr::Timeout,
      "__kv_err:invalid_range" => KvRpcErr::InvalidRange,
      "__kv_err:key_too_large" => KvRpcErr::KeyTooLarge,
      s if s.starts_with("__kv_err:not_owner:") => {
        let mut p = s["__kv_err:not_owner:".len()..].split(':');
        match (p.next().and_then(|v| v.parse().ok()), p.next().and_then(|v| v.parse().ok())) {
          (Some(e), Some(a)) => KvRpcErr::NotOwner { expected: NodeId(e), actual: NodeId(a) },
          _ => KvRpcErr::Internal(msg),
        }
      }
      _ => KvRpcErr::Internal(msg),
    },
    other => KvRpcErr::Internal(other.to_string().into()),
  }
}

pub(super) fn map_rpc_err(err: RpcErr) -> RouteErr {
  match err {
    RpcErr::Timeout => RouteErr::Transport(Box::from("__kv_err:timeout")),
    RpcErr::Status { code, msg } => map_kv_err(decode_err(code, &msg)),
    other => RouteErr::Transport(other.to_string().into()),
  }
}
