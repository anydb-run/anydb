//! Thread-local [`KvLocalStore`] dispatcher across local shards and sibling-core mailboxes (`IF87` + `IF88`).

use core::{cell::RefCell, result::Result as CoreResult, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_cache_hybrid::HybridCache;
use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcErr, KvScanItem, KvScanReq, KvTxnAbortReq,
  KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq,
  KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq,
  KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, ShardKvStore,
};
use anydb_kv_shard::ShardMgr;
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio::{Either, PlatDriver, select, time::sleep};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hlc_clock::HlcTs;
use ihash::HashMap;

use super::super::{node_kv::CoreLeaseCmd, node_topo::NodeTopoCoord, obj_adapter::NodeObjStore};
use super::auth::KvMeshCmd;

pub(super) type CoreKvRes<T> = CoreResult<T, KvRpcErr>;
pub(super) type KvReply<T> = MAsyncTx<mpmc::One<CoreKvRes<T>>>;

/// Bounded per-core general and lock-wait KV operations forwarded across cores (`IF87` + `IF148`).
pub enum CoreKvCmd {
  Get {
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    reply: KvReply<Option<Vec<u8>>>,
  },
  Put {
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
    reply: KvReply<()>,
  },
  Delete {
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    reply: KvReply<()>,
  },
  Scan {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvScanReq,
    reply: KvReply<Vec<KvScanItem>>,
  },
  TxnGet {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
    reply: KvReply<KvTxnGetResp>,
  },
  TxnScan {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanReq,
    reply: KvReply<KvTxnScanResp>,
  },
  TxnPrepare {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    reply: KvReply<KvTxnPrepareResp>,
  },
  TxnSingleCommit {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
    reply: KvReply<KvTxnCommitResp>,
  },
  TxnStatus {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
    reply: KvReply<KvTxnStatusResp>,
  },
  TxnDeleteRange {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
    reply: KvReply<KvTxnDeleteRangeResp>,
  },
  TxnLock {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnLockReq,
    deadline: Option<DeadlineMs>,
    reply: KvReply<KvTxnLockResp>,
  },
  PollCdc {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvPollCdcReq,
    reply: KvReply<KvPollCdcResp>,
  },
}

/// Dedicated release-class fast-lane commands isolated from blocking `TxnLock` queues (`IF148`).
pub enum CoreRelCmd {
  Commit {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
    reply: KvReply<KvTxnCommitResp>,
  },
  Abort {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
    reply: KvReply<()>,
  },
  Unlock {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
    reply: KvReply<()>,
  },
  UnlockPess {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
    reply: KvReply<()>,
  },
}

pub type NodeShardMgr =
  Rc<ShardMgr<NodeObjStore, PlatDriver, HybridCache<NodeObjStore, PlatDriver>>>;

/// Thread-local KV dispatcher routing local shards directly and sibling-core shards via bounded mailboxes (`IF87` + `IF88`).
#[derive(Clone)]
pub struct NodeCoreKvDispatch {
  pub local_core: usize,
  pub total_cores: usize,
  pub self_node: NodeId,
  pub mgr: NodeShardMgr,
  pub local_store: Rc<ShardKvStore<NodeObjStore, PlatDriver>>,
  pub topo: NodeTopoCoord,
  pub mesh_tx: MAsyncTx<mpmc::Ring<KvMeshCmd>>,
  pub mesh_stopped_rx: MAsyncRx<mpmc::Null>,
  pub kv_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreKvCmd>>>,
  pub kv_lock_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreKvCmd>>>,
  pub kv_rel_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreRelCmd>>>,
  pub ctrl_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreLeaseCmd>>>,
  pub remote_core_cache: Rc<RefCell<HashMap<u64, usize>>>,
}

async fn send_stop_aware<T: Send>(
  tx: &MAsyncTx<mpmc::Ring<T>>,
  msg: T,
  stopped_rx: &MAsyncRx<mpmc::Null>,
) -> bool {
  matches!(
    select(stopped_rx.recv(), tx.send(msg)).await,
    Either::Right(Ok(()))
  )
}

async fn recv_stop_aware<T: Send>(
  rx: MAsyncRx<mpmc::One<T>>,
  stopped_rx: &MAsyncRx<mpmc::Null>,
) -> Option<T> {
  match select(stopped_rx.recv(), rx.recv()).await {
    Either::Left(_) => None,
    Either::Right(res) => res.ok(),
  }
}

impl NodeCoreKvDispatch {
  async fn is_shard_drained(&self, shard: ShardId) -> bool {
    let (reply, rx) = mpmc::one_async();
    if !send_stop_aware(
      &self.mesh_tx,
      KvMeshCmd::IsDrained {
        shard_id: shard.0,
        reply,
      },
      &self.mesh_stopped_rx,
    )
    .await
    {
      return true;
    }
    recv_stop_aware(rx, &self.mesh_stopped_rx)
      .await
      .unwrap_or(true)
  }

  async fn resolve_or_acquire_core(&self, shard: ShardId) -> CoreKvRes<usize> {
    if self.total_cores > 1 {
      let (reply_tx, reply_rx) = mpmc::one_async();
      if !send_stop_aware(
        &self.mesh_tx,
        KvMeshCmd::LookupShard {
          shard_id: shard.0,
          reply: reply_tx,
        },
        &self.mesh_stopped_rx,
      )
      .await
      {
        return Err(KvRpcErr::NotHeld(shard));
      }
      if let Some(Some(core)) = recv_stop_aware(reply_rx, &self.mesh_stopped_rx).await {
        if core != self.local_core {
          self.remote_core_cache.borrow_mut().insert(shard.0, core);
        }
        return Ok(core);
      }
    }
    if self.is_shard_drained(shard).await {
      log::warn!(
        "shard {} not held: drained on core {}",
        shard.0,
        self.local_core
      );
      return Err(KvRpcErr::NotHeld(shard));
    }
    let owner_core = usize::try_from(shard.0).unwrap_or(0) % self.total_cores.max(1);
    let Some(ctrl_tx) = self.ctrl_tx_li.get(owner_core) else {
      return Err(KvRpcErr::NotHeld(shard));
    };
    let acq_deadline = Instant::now() + Duration::from_millis(1_500);
    for attempt in 0..8_u8 {
      // Only acquire on demand when authoritative topology assigns `shard` to `self_node` (IF146).
      let (owner, _) = match self.topo.shard_owner(shard).await {
        Ok(Some(pair)) => pair,
        Ok(None) => {
          log::warn!(
            "shard {} not held: no topo owner (self={})",
            shard.0,
            self.self_node
          );
          return Err(KvRpcErr::NotHeld(shard));
        }
        Err(err) => {
          log::warn!("shard {} topo lookup unavailable: {err}", shard.0);
          return Err(KvRpcErr::Unavailable(err.to_string().into()));
        }
      };
      if owner != self.self_node {
        log::warn!(
          "shard {} not held: topo owner={} self={}",
          shard.0,
          owner,
          self.self_node
        );
        return Err(KvRpcErr::NotHeld(shard));
      }
      let (acq_tx, acq_rx) = mpmc::one_async();
      if !send_stop_aware(
        ctrl_tx,
        CoreLeaseCmd::Acquire {
          shard_id: shard.0,
          reply: acq_tx,
        },
        &self.mesh_stopped_rx,
      )
      .await
      {
        log::warn!("shard {} acquire ctrl closed on core {owner_core}", shard.0);
        return Err(KvRpcErr::Unavailable(
          format!("shard {} acquire ctrl closed", shard.0).into(),
        ));
      }
      match recv_stop_aware(acq_rx, &self.mesh_stopped_rx).await {
        Some(Ok(_)) => {
          if owner_core != self.local_core {
            self
              .remote_core_cache
              .borrow_mut()
              .insert(shard.0, owner_core);
          }
          return Ok(owner_core);
        }
        Some(Err(err)) => {
          if err.is_retryable() && attempt + 1 < 8 && Instant::now() < acq_deadline {
            if matches!(
              select(
                self.mesh_stopped_rx.recv(),
                sleep(Duration::from_millis(100))
              )
              .await,
              Either::Left(_)
            ) {
              return Err(KvRpcErr::Unavailable(
                format!("shard {} acquire interrupted", shard.0).into(),
              ));
            }
            continue;
          }
          log::warn!(
            "shard {} acquire failed on core {owner_core} (self={}): {err}",
            shard.0,
            self.self_node
          );
          return Err(err.into_kv_rpc_err(shard));
        }
        None => {
          log::warn!("shard {} acquire interrupted on core {owner_core}", shard.0);
          return Err(KvRpcErr::Unavailable(
            format!("shard {} acquire interrupted", shard.0).into(),
          ));
        }
      }
    }
    Err(KvRpcErr::Unavailable(
      format!("shard {} acquire retries exhausted", shard.0).into(),
    ))
  }

  async fn target_core(&self, shard: ShardId) -> CoreKvRes<usize> {
    if self.total_cores > 1
      && let Some(cached) = self.remote_core_cache.borrow().get(&shard.0).copied()
      && cached != self.local_core
    {
      return Ok(cached);
    }
    self.resolve_or_acquire_core(shard).await
  }

  async fn forward_chan<C: Send, R: Send>(
    &self,
    tx_li: &[MAsyncTx<mpmc::Ring<C>>],
    core: usize,
    shard: ShardId,
    make: impl FnOnce(KvReply<R>) -> C,
  ) -> CoreKvRes<R> {
    let Some(tx) = tx_li.get(core) else {
      return Err(KvRpcErr::NotHeld(shard));
    };
    let (rtx, rrx) = mpmc::one_async();
    if !send_stop_aware(tx, make(rtx), &self.mesh_stopped_rx).await {
      return Err(KvRpcErr::NotHeld(shard));
    }
    let res = recv_stop_aware(rrx, &self.mesh_stopped_rx)
      .await
      .ok_or(KvRpcErr::NotHeld(shard))?;
    if matches!(res, Err(KvRpcErr::NotHeld(_))) {
      self.remote_core_cache.borrow_mut().remove(&shard.0);
      if self.mgr.lease(shard).is_none() {
        let _ = send_stop_aware(
          &self.mesh_tx,
          KvMeshCmd::RemoveShard { shard_id: shard.0 },
          &self.mesh_stopped_rx,
        )
        .await;
        let _ = self.resolve_or_acquire_core(shard).await;
      }
    }
    res
  }
}

macro_rules! dispatch_kv_op {
  ($self:ident, $shard:expr, $local_call:expr, $tx_li:expr, $make_cmd:expr) => {{
    if $self.mgr.lease($shard).is_some() {
      return $local_call.await;
    }
    let core = $self.target_core($shard).await?;
    if core == $self.local_core {
      return $local_call.await;
    }
    $self.forward_chan($tx_li, core, $shard, $make_cmd).await
  }};
}

impl KvLocalStore for NodeCoreKvDispatch {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: &[u8],
  ) -> CoreKvRes<Option<Vec<u8>>> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.get(shard, epoch, key),
      &self.kv_tx_li,
      |reply| CoreKvCmd::Get {
        shard,
        epoch,
        key: key.to_vec(),
        reply
      }
    )
  }
  async fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> CoreKvRes<()> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.put(shard, epoch, key.clone(), val.clone()),
      &self.kv_tx_li,
      |reply| CoreKvCmd::Put {
        shard,
        epoch,
        key,
        val,
        reply
      }
    )
  }
  async fn delete(&self, shard: ShardId, epoch: Option<Epoch>, key: Vec<u8>) -> CoreKvRes<()> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.delete(shard, epoch, key.clone()),
      &self.kv_tx_li,
      |reply| CoreKvCmd::Delete {
        shard,
        epoch,
        key,
        reply
      }
    )
  }
  async fn scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> CoreKvRes<Vec<KvScanItem>> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.scan(shard, epoch, req),
      &self.kv_tx_li,
      |reply| CoreKvCmd::Scan {
        shard,
        epoch,
        req: req.clone(),
        reply
      }
    )
  }
  async fn txn_prepare(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> CoreKvRes<KvTxnPrepareResp> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_prepare(shard, epoch, req.clone()),
      &self.kv_tx_li,
      |reply| CoreKvCmd::TxnPrepare {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
  async fn txn_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> CoreKvRes<KvTxnCommitResp> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_commit(shard, epoch, req.clone()),
      &self.kv_rel_tx_li,
      |reply| CoreRelCmd::Commit {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
  async fn txn_abort(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> CoreKvRes<()> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_abort(shard, epoch, req.clone()),
      &self.kv_rel_tx_li,
      |reply| CoreRelCmd::Abort {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
  async fn txn_status(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> CoreKvRes<KvTxnStatusResp> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_status(shard, epoch, req.clone()),
      &self.kv_tx_li,
      |reply| CoreKvCmd::TxnStatus {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
  async fn txn_unlock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
  ) -> CoreKvRes<()> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_unlock(shard, epoch, req.clone()),
      &self.kv_rel_tx_li,
      |reply| CoreRelCmd::Unlock {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
  async fn txn_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> CoreKvRes<KvTxnGetResp> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_get(shard, epoch, req.clone()),
      &self.kv_tx_li,
      |reply| CoreKvCmd::TxnGet {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
  async fn txn_single_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> CoreKvRes<KvTxnCommitResp> {
    dispatch_kv_op!(
      self,
      shard,
      self
        .local_store
        .txn_single_commit(shard, epoch, req.clone(), commit_ts),
      &self.kv_tx_li,
      |reply| CoreKvCmd::TxnSingleCommit {
        shard,
        epoch,
        req,
        commit_ts,
        reply
      }
    )
  }
  async fn txn_scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> CoreKvRes<KvTxnScanResp> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_scan(shard, epoch, req.clone()),
      &self.kv_tx_li,
      |reply| CoreKvCmd::TxnScan {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
  async fn txn_lock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnLockReq,
    deadline: Option<DeadlineMs>,
  ) -> CoreKvRes<KvTxnLockResp> {
    dispatch_kv_op!(
      self,
      shard,
      self
        .local_store
        .txn_lock(shard, epoch, req.clone(), deadline),
      &self.kv_lock_tx_li,
      |reply| CoreKvCmd::TxnLock {
        shard,
        epoch,
        req,
        deadline,
        reply
      }
    )
  }
  async fn txn_unlock_pess(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
  ) -> CoreKvRes<()> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_unlock_pess(shard, epoch, req.clone()),
      &self.kv_rel_tx_li,
      |reply| CoreRelCmd::UnlockPess {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
  async fn txn_delete_range(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
  ) -> CoreKvRes<KvTxnDeleteRangeResp> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_delete_range(shard, epoch, req.clone()),
      &self.kv_tx_li,
      |reply| CoreKvCmd::TxnDeleteRange {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
  async fn poll_cdc(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvPollCdcReq,
  ) -> CoreKvRes<KvPollCdcResp> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.poll_cdc(shard, epoch, req.clone()),
      &self.kv_tx_li,
      |reply| CoreKvCmd::PollCdc {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
}

