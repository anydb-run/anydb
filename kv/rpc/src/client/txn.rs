//! 2PC, MVCC snapshot, pessimistic lock, and fenced range-delete RPC client methods.

use core::future::Future;

use anydb_cluster_route::{RetrySelector, RouteRetryErr, RouteTarget};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_exec::join_all;
use hio_rpc::{CallBudget, CallOpts, RpcConn};
use hio_trait::UdpDriver;
use hlc_clock::HlcTs;
use icode::{Decode, Encode};

use super::{
  KvRpcClient,
  err::{ClientErr, check_budget, client_err_to_kv, deadline_from_budget},
  refresh::run_with_budget,
};
use crate::{
  proto::{
    KV_WIRE_VERSION, KvAck, KvRpcErr, KvTxnAbortReq, KvTxnBatchGetReq, KvTxnBatchGetResp,
    KvTxnCleanupReq, KvTxnCleanupResp, KvTxnCommitReq, KvTxnCommitResp, KvTxnConfirmShardsReq,
    KvTxnConfirmShardsResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp,
    KvTxnMultiBatchGetReq, KvTxnMultiBatchGetResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq,
    KvTxnScanResp, KvTxnShardBatchGet, KvTxnShardBatchGetResp, KvTxnStatusReq, KvTxnStatusResp,
    KvTxnUnlockPessReq, KvTxnUnlockReq, M_POLL_CDC, M_TXN_ABORT, M_TXN_BATCH_GET,
    M_TXN_BATCH_GET_LEASED, M_TXN_CLEANUP, M_TXN_COMMIT, M_TXN_CONFIRM_SHARDS, M_TXN_GET,
    M_TXN_LOCK, M_TXN_MULTI_BATCH_GET, M_TXN_PREPARE, M_TXN_SCAN, M_TXN_STATUS, M_TXN_UNLOCK,
    M_TXN_UNLOCK_PESS, SVC_KV, encode_err, validate_batch_get_len,
  },
  proto_cdc::{KvPollCdcReq, KvPollCdcResp},
  proto_reader::{KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp},
  server::KvLocalStore,
};

// A routed write keeps its idempotency key across all attempts, including owner changes.
#[derive(Clone, Copy)]
enum TxnCall {
  Read,
  Unary,
  Idempotent(u64),
}

struct TxnOp<Req> {
  method_id: u32,
  base: Req,
  call: TxnCall,
}

/// Stamps the routed shard identity onto an outbound KV RPC request.
trait ShardFenceReq {
  fn set_shard_fence(&mut self, shard: ShardId, epoch: Option<Epoch>);
}

macro_rules! impl_shard_fence_req {
  ($($req:ty),+ $(,)?) => {$(
    impl ShardFenceReq for $req {
      fn set_shard_fence(&mut self, shard: ShardId, epoch: Option<Epoch>) {
        self.shard_id = shard.0;
        self.epoch = epoch.map(|e| e.0);
      }
    }
  )+};
}

impl_shard_fence_req!(
  KvPollCdcReq,
  KvTxnAbortReq,
  KvTxnBatchGetReq,
  KvTxnCleanupReq,
  KvTxnCommitReq,
  KvTxnConfirmShardsReq,
  KvTxnGetReq,
  KvTxnLockReq,
  KvTxnPrepareReq,
  KvTxnScanReq,
  KvTxnStatusReq,
  KvTxnUnlockPessReq,
  KvTxnUnlockReq,
);

trait RefReadReq: Encode + ShardFenceReq {
  type Resp: for<'a> Decode<'a>;
  const METHOD_ID: u32;
  fn call_local_ref<S: KvLocalStore>(
    &self,
    store: &S,
    shard: ShardId,
    epoch: Option<Epoch>,
  ) -> impl Future<Output = Result<Self::Resp, KvRpcErr>>;
}

macro_rules! impl_ref_read_req {
  ($($req:ty => $resp:ty, $method_id:expr, $local:ident);+ $(;)?) => {$(
    impl RefReadReq for $req {
      type Resp = $resp;
      const METHOD_ID: u32 = $method_id;
      fn call_local_ref<S: KvLocalStore>(
        &self,
        store: &S,
        shard: ShardId,
        epoch: Option<Epoch>,
      ) -> impl Future<Output = Result<Self::Resp, KvRpcErr>> {
        store.$local(shard, epoch, self)
      }
    }
  )+};
}

impl_ref_read_req!(
  KvTxnGetReq => KvTxnGetResp, M_TXN_GET, txn_get_ref;
  KvTxnBatchGetReq => KvTxnBatchGetResp, M_TXN_BATCH_GET, txn_batch_get_ref;
  KvTxnScanReq => KvTxnScanResp, M_TXN_SCAN, txn_scan_ref;
);

impl<D: UdpDriver + 'static, S: KvLocalStore, C: RpcConn + 'static> KvRpcClient<D, S, C> {
  async fn dispatch_remote<Req, Resp>(
    &self,
    target: RouteTarget,
    budget: CallBudget,
    meta: (u32, TxnCall),
    req: &Req,
  ) -> Result<Resp, ClientErr>
  where
    Req: Encode,
    Resp: for<'a> Decode<'a>,
  {
    let (method_id, call) = meta;
    self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
    let mut opts = CallOpts::default().with_budget(budget);
    if let TxnCall::Idempotent(key) = call {
      opts = opts.with_idem_key(key);
    }
    self
      .call_peer_with_mode(
        target.owner,
        (SVC_KV, method_id, matches!(call, TxnCall::Read)),
        req,
        opts,
      )
      .await
  }

  // Moves `slot` directly without cloning for remote hops and no-retry local calls.
  async fn dispatch_slot<Req, Resp, L, Fut>(
    &self,
    mut slot: Option<Req>,
    target: RouteTarget,
    budget: CallBudget,
    meta: (u32, TxnCall),
    local: L,
  ) -> (Option<Req>, Result<Resp, ClientErr>)
  where
    Req: Encode + Clone + ShardFenceReq,
    Resp: for<'a> Decode<'a>,
    L: FnOnce(ShardId, Option<Epoch>, Req) -> Fut,
    Fut: Future<Output = Result<Resp, KvRpcErr>>,
  {
    if let Err(err) = check_budget(budget) {
      return (slot, Err(err));
    }
    let Some(mut req) = slot.take() else {
      return (
        None,
        Err(RouteRetryErr::App(KvRpcErr::Internal(
          "request payload missing".into(),
        ))),
      );
    };
    req.set_shard_fence(target.shard, target.shard_epoch);
    if target.is_local {
      self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
      // Retain a backup only when retries are enabled because `KvLocalStore` consumes `Req`.
      let backup = (self.max_retry > 0).then(|| req.clone());
      let res = local(target.shard, target.shard_epoch, req)
        .await
        .map_err(RouteRetryErr::App);
      return (backup, res);
    }
    let res = self.dispatch_remote(target, budget, meta, &req).await;
    (Some(req), res)
  }

  // Borrows `&Req` on both local hits and remote hops without cloning or `RefCell`.
  async fn dispatch_slot_ref<Req: RefReadReq>(
    &self,
    mut req: Req,
    target: RouteTarget,
    budget: CallBudget,
  ) -> (Req, Result<Req::Resp, ClientErr>) {
    if let Err(err) = check_budget(budget) {
      return (req, Err(err));
    }
    req.set_shard_fence(target.shard, target.shard_epoch);
    let res = if target.is_local {
      self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
      req
        .call_local_ref(&self.local_store, target.shard, target.shard_epoch)
        .await
        .map_err(RouteRetryErr::App)
    } else {
      self
        .dispatch_remote(target, budget, (Req::METHOD_ID, TxnCall::Read), &req)
        .await
    };
    (req, res)
  }

  async fn dispatch_slot_ref_with_target<Req: RefReadReq>(
    &self,
    req: Req,
    target: RouteTarget,
    budget: CallBudget,
  ) -> (Req, Result<(RouteTarget, Req::Resp), ClientErr>) {
    let (req, res) = self.dispatch_slot_ref(req, target, budget).await;
    (req, res.map(|resp| (target, resp)))
  }

  /// Stamps `op.base` with the current target shard and dispatches with retry.
  async fn dispatch_routed<Req, Resp, L, Fut>(
    &self,
    route_key: &[u8],
    now_ms: u64,
    budget: CallBudget,
    op: TxnOp<Req>,
    local: L,
  ) -> Result<Resp, KvRpcErr>
  where
    Req: Encode + Clone + ShardFenceReq,
    Resp: for<'a> Decode<'a>,
    L: Fn(ShardId, Option<Epoch>, Req) -> Fut,
    Fut: Future<Output = Result<Resp, KvRpcErr>>,
  {
    let TxnOp {
      method_id,
      base,
      call,
    } = op;
    let res = self
      .exec_with_state(
        RetrySelector::Key(route_key),
        now_ms,
        budget,
        Some(base),
        |target, slot| self.dispatch_slot(slot, target, budget, (method_id, call), &local),
      )
      .await;
    res.map_err(client_err_to_kv)
  }

  /// Stamps `op.base` with the explicit target shard and dispatches with retry.
  async fn dispatch_shard<Req, Resp, L, Fut>(
    &self,
    target: RouteTarget,
    budget: CallBudget,
    now_ms: u64,
    op: TxnOp<Req>,
    local: L,
  ) -> Result<Resp, KvRpcErr>
  where
    Req: Encode + Clone + ShardFenceReq,
    Resp: for<'a> Decode<'a>,
    L: Fn(ShardId, Option<Epoch>, Req) -> Fut,
    Fut: Future<Output = Result<Resp, KvRpcErr>>,
  {
    let TxnOp {
      method_id,
      base,
      call,
    } = op;
    let sel = RetrySelector::Shard {
      initial: Some(target),
      shard: target.shard,
    };
    let res = self
      .exec_with_state(sel, now_ms, budget, Some(base), |t, slot| {
        self.dispatch_slot(slot, t, budget, (method_id, call), &local)
      })
      .await;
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
    self
      .dispatch_routed(
        route_key,
        now_ms,
        budget,
        TxnOp {
          method_id: M_TXN_PREPARE,
          base: req,
          call: TxnCall::Idempotent(idem_key),
        },
        |shard, epoch, r| self.local_store.txn_prepare(shard, epoch, r),
      )
      .await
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
    self
      .dispatch_routed(
        route_key,
        now_ms,
        budget,
        TxnOp {
          method_id: M_TXN_COMMIT,
          base: req,
          call: TxnCall::Idempotent(idem_key),
        },
        |shard, epoch, r| self.local_store.txn_commit(shard, epoch, r),
      )
      .await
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
    let _: KvAck = self
      .dispatch_routed(
        route_key,
        now_ms,
        budget,
        TxnOp {
          method_id: M_TXN_ABORT,
          base: req,
          call: TxnCall::Idempotent(idem_key),
        },
        |shard, epoch, r| async move {
          self
            .local_store
            .txn_abort(shard, epoch, r)
            .await
            .map(|()| KvAck { ok: true })
        },
      )
      .await?;
    Ok(())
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
    let base = KvTxnStatusReq {
      shard_id: 0,
      epoch: None,
      txn_id,
      start_ms: start_ts.physical_ms,
      start_log: start_ts.logical,
    };
    self
      .dispatch_routed(
        primary_key,
        now_ms,
        budget,
        TxnOp {
          method_id: M_TXN_STATUS,
          base,
          call: TxnCall::Read,
        },
        |shard, epoch, r| self.local_store.txn_status(shard, epoch, r),
      )
      .await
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
    let _: KvAck = self
      .dispatch_routed(
        route_key,
        now_ms,
        budget,
        TxnOp {
          method_id: M_TXN_UNLOCK,
          base: req,
          call: TxnCall::Idempotent(idem_key),
        },
        |shard, epoch, r| async move {
          self
            .local_store
            .txn_unlock(shard, epoch, r)
            .await
            .map(|()| KvAck { ok: true })
        },
      )
      .await?;
    Ok(())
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
    let base = KvTxnGetReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: 0,
      epoch: None,
      key: key.to_vec(),
      read_ms,
      read_log,
    };
    let res = self
      .exec_with_state(RetrySelector::Key(key), now_ms, budget, base, |t, r| {
        self.dispatch_slot_ref(r, t, budget)
      })
      .await;
    res.map_err(client_err_to_kv)
  }

  /// Snapshot MVCC batch point read targeting an explicit shard with `StaleEpoch` retry under `budget`.
  pub async fn txn_batch_get_shard_with_budget(
    &self,
    target: RouteTarget,
    mut req: KvTxnBatchGetReq,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    req.wire_ver = KV_WIRE_VERSION;
    let sel = RetrySelector::Shard {
      initial: Some(target),
      shard: target.shard,
    };
    let res = self
      .exec_with_state(sel, now_ms, budget, req, |t, r| {
        self.dispatch_slot_ref(r, t, budget)
      })
      .await;
    res.map_err(client_err_to_kv)
  }

  pub(crate) fn invalidate_shard_routes(&self, shards: &[ShardId]) {
    for &shard in shards {
      self.invalidate_shard_route(shard);
    }
  }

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
    req.wire_ver = KV_WIRE_VERSION;
    if owner == self.self_node() {
      return self.txn_multi_batch_get_local(req, budget).await;
    }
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

  /// Snapshot MVCC `M_TXN_BATCH_GET_LEASED` bound directly to the registered reader lease's epoch.
  pub async fn txn_batch_get_leased_with_budget(
    &self,
    target: RouteTarget,
    mut req: KvTxnBatchGetLeasedReq,
    budget: CallBudget,
  ) -> Result<KvTxnBatchGetLeasedResp, KvRpcErr> {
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
        self
          .local_store
          .txn_batch_get_leased_ref(shard, Some(epoch), &req),
      )
      .await
      .map_err(RouteRetryErr::App)
    } else {
      self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
      self
        .call_peer_read::<KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp>(
          target.owner,
          SVC_KV,
          M_TXN_BATCH_GET_LEASED,
          &req,
          CallOpts::default().with_budget(budget),
        )
        .await
    };
    self.invalidate_on_route_err(shard, &res);
    res.map_err(client_err_to_kv)
  }

  /// Snapshot MVCC `M_TXN_SCAN` targeting an explicit shard with `StaleEpoch` retry under `budget`.
  pub async fn txn_scan_shard_with_budget(
    &self,
    target: RouteTarget,
    req: KvTxnScanReq,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    self
      .txn_scan_routed(target, req, budget, now_ms)
      .await
      .map(|(_, resp)| resp)
  }

  // The retry may follow a transient epoch hint without updating the router.
  // A cursor must retain the destination that actually served the page.
  pub(crate) async fn txn_scan_routed(
    &self,
    target: RouteTarget,
    mut req: KvTxnScanReq,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<(RouteTarget, KvTxnScanResp), KvRpcErr> {
    req.wire_ver = KV_WIRE_VERSION;
    let sel = RetrySelector::Shard {
      initial: Some(target),
      shard: target.shard,
    };
    let res = self
      .exec_with_state(sel, now_ms, budget, req, |t, r| {
        self.dispatch_slot_ref_with_target(r, t, budget)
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
    self
      .dispatch_shard(
        target,
        budget,
        now_ms,
        TxnOp {
          method_id: M_POLL_CDC,
          base: req,
          call: TxnCall::Read,
        },
        |shard, epoch, r| self.local_store.poll_cdc(shard, epoch, r),
      )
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
    self
      .dispatch_routed(
        route_key,
        now_ms,
        budget,
        TxnOp {
          method_id: M_TXN_LOCK,
          base: req,
          call: TxnCall::Unary,
        },
        |shard, epoch, r| async move {
          let Some(rem) = budget.remaining() else {
            return Err(KvRpcErr::Timeout);
          };
          let dl = deadline_from_budget(budget)?;
          match hio_exec::timeout(rem, self.local_store.txn_lock(shard, epoch, r, Some(dl))).await {
            Ok(res) => res,
            Err(_) => Err(KvRpcErr::Timeout),
          }
        },
      )
      .await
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
    let _: KvAck = self
      .dispatch_routed(
        route_key,
        now_ms,
        budget,
        TxnOp {
          method_id: M_TXN_UNLOCK_PESS,
          base: req,
          call: TxnCall::Unary,
        },
        |shard, epoch, r| async move {
          self
            .local_store
            .txn_unlock_pess(shard, epoch, r)
            .await
            .map(|()| KvAck { ok: true })
        },
      )
      .await?;
    Ok(())
  }

  /// Routed participant-shard confirmation RPC keyed by `primary_key`.
  pub async fn txn_confirm_shards_with_budget(
    &self,
    primary_key: &[u8],
    mut req: KvTxnConfirmShardsReq,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<KvTxnConfirmShardsResp, KvRpcErr> {
    req.wire_ver = KV_WIRE_VERSION;
    let idem_key = self.alloc_idem_key();
    self
      .dispatch_routed(
        primary_key,
        now_ms,
        budget,
        TxnOp {
          method_id: M_TXN_CONFIRM_SHARDS,
          base: req,
          call: TxnCall::Idempotent(idem_key),
        },
        |shard, epoch, r| self.local_store.txn_confirm_shards(shard, epoch, r),
      )
      .await
  }

  /// Shard-targeted 2PC terminal cleanup RPC with `StaleEpoch` retry under `budget`.
  pub async fn txn_cleanup_shard_with_budget(
    &self,
    target: RouteTarget,
    mut req: KvTxnCleanupReq,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<KvTxnCleanupResp, KvRpcErr> {
    req.wire_ver = KV_WIRE_VERSION;
    self
      .dispatch_shard(
        target,
        budget,
        now_ms,
        TxnOp {
          method_id: M_TXN_CLEANUP,
          base: req,
          call: TxnCall::Unary,
        },
        |shard, epoch, r| self.local_store.txn_cleanup_txns(shard, epoch, r),
      )
      .await
  }
}
