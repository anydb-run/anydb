//! Thread-local [`KvLocalStore`] dispatcher across local shards and sibling-core mailboxes (`IF87` + `IF88`).

use core::{cell::RefCell, result::Result as CoreResult};
use std::rc::Rc;

use anydb_cache_hybrid::HybridCache;
use anydb_kv_rpc::{
  KvLocalStore, KvMemberSafeReportReq, KvMemberSafeReportResp, KvPollCdcReq, KvPollCdcResp,
  KvReaderLease, KvReaderRegReq, KvReaderReleaseReq, KvReaderRenewReq, KvRpcErr, KvScanItem,
  KvScanReq, KvTxnAbortReq, KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp, KvTxnBatchGetReq,
  KvTxnBatchGetResp, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp,
  KvTxnGetLeasedReq, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanLeasedReq, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, ShardKvStore, TXN_DECISION_COMMITTED,
};
use anydb_kv_shard::ShardMgr;
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio::PlatDriver;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_sync::Notify;
use hlc_clock::HlcTs;
use ihash::HashMap;

#[path = "dispatch/routing.rs"]
mod routing;
#[path = "dispatch/stop.rs"]
mod stop;

pub use routing::NotDrainedCache;
pub use stop::KvReply;
pub(crate) use stop::{
  COLD_REPLY_POOL_CAP, HOT_REPLY_POOL_CAP, PooledReply, pooled_raw_reply_channel_with_cap,
  pooled_reply_channel_with_cap,
};
pub(in crate::server) use stop::{MeshStopSignal, is_shard_drained};

pub use super::cmd::{CoreKvCmd, CoreRelCmd};
use super::{
  super::{node_kv::CoreLeaseCmd, node_topo::NodeTopoCoord, obj_adapter::NodeObjStore},
  auth::KvMeshCmd,
};

pub(super) type CoreKvRes<T> = CoreResult<T, KvRpcErr>;

pub type NodeShardMgr = Rc<ShardMgr<NodeObjStore, PlatDriver, HybridCache<PlatDriver>>>;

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
  pub(in crate::server) not_drained_cache: Rc<RefCell<NotDrainedCache>>,
  pub(in crate::server) stop_signal: Rc<MeshStopSignal>,
  pub commit_wake: Option<Rc<Notify>>,
}

macro_rules! dispatch_kv_op {
  ($self:ident, $shard:expr, $local_call:expr, $tx_li:expr, $cap:expr, $make_cmd:expr) => {
    dispatch_kv_op!(
      $self,
      $shard,
      $local_call,
      $tx_li,
      $cap,
      $make_cmd,
      KvRpcErr::NotHeld($shard),
      _ => false
    )
  };
  ($self:ident, $shard:expr, $local_call:expr, $tx_li:expr, $cap:expr, $make_cmd:expr, $missing_reply:expr) => {
    dispatch_kv_op!(
      $self,
      $shard,
      $local_call,
      $tx_li,
      $cap,
      $make_cmd,
      $missing_reply,
      _ => false
    )
  };
  ($self:ident, $shard:expr, $local_call:expr, $tx_li:expr, $cap:expr, $make_cmd:expr, $missing_reply:expr, notify_ok) => {
    dispatch_kv_op!(
      $self,
      $shard,
      $local_call,
      $tx_li,
      $cap,
      $make_cmd,
      $missing_reply,
      _ => true
    )
  };
  ($self:ident, $shard:expr, $local_call:expr, $tx_li:expr, $cap:expr, $make_cmd:expr, $missing_reply:expr, $val:pat => $should_notify:expr) => {{
    let core = if $self.mgr.lease($shard).is_some() {
      $self.local_core
    } else {
      $self.target_core($shard).await?
    };
    let res = if core == $self.local_core {
      let res = $local_call.await;
      if matches!(res, Err(KvRpcErr::NotHeld(_))) {
        $self.on_local_not_held($shard).await;
      } else if res.as_ref().is_ok_and(|$val| $should_notify) {
        $self.notify_commit_wake();
      }
      res
    } else {
      $self
        .forward_chan($tx_li, core, $shard, $cap, $make_cmd, $missing_reply)
        .await
    };
    $self.maybe_request_fenced_reopen($shard, core, &res);
    res
  }};
}

impl KvLocalStore for NodeCoreKvDispatch {
  fn local_commit_floor(&self, shard: ShardId, epoch: Epoch) -> CoreKvRes<HlcTs> {
    if self.mgr.lease(shard).is_some() {
      return self.local_store.local_commit_floor(shard, epoch);
    }
    // The owning core checks its read bound before writing, even after a handoff.
    Ok(HlcTs::ZERO)
  }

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
      HOT_REPLY_POOL_CAP,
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
      self.local_store.put(shard, epoch, key, val),
      &self.kv_tx_li,
      COLD_REPLY_POOL_CAP,
      |reply| CoreKvCmd::Put {
        shard,
        epoch,
        key,
        val,
        reply
      },
      KvRpcErr::Undetermined,
      notify_ok
    )
  }
  async fn delete(&self, shard: ShardId, epoch: Option<Epoch>, key: Vec<u8>) -> CoreKvRes<()> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.delete(shard, epoch, key),
      &self.kv_tx_li,
      COLD_REPLY_POOL_CAP,
      |reply| CoreKvCmd::Delete {
        shard,
        epoch,
        key,
        reply
      },
      KvRpcErr::Undetermined,
      notify_ok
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
      HOT_REPLY_POOL_CAP,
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
      self.local_store.txn_prepare(shard, epoch, req),
      &self.kv_tx_li,
      COLD_REPLY_POOL_CAP,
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
      self.local_store.txn_commit(shard, epoch, req),
      &self.kv_rel_tx_li,
      HOT_REPLY_POOL_CAP,
      |reply| CoreRelCmd::Commit {
        shard,
        epoch,
        req,
        reply
      },
      KvRpcErr::NotHeld(shard),
      notify_ok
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
      self.local_store.txn_abort(shard, epoch, req),
      &self.kv_rel_tx_li,
      COLD_REPLY_POOL_CAP,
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
      self.local_store.txn_status(shard, epoch, req),
      &self.kv_tx_li,
      COLD_REPLY_POOL_CAP,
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
    let committed = req.decision_kind == TXN_DECISION_COMMITTED;
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_unlock(shard, epoch, req),
      &self.kv_rel_tx_li,
      COLD_REPLY_POOL_CAP,
      |reply| CoreRelCmd::Unlock { shard, epoch, req, reply },
      KvRpcErr::NotHeld(shard),
      _ => committed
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
      self.local_store.txn_get(shard, epoch, req),
      &self.kv_tx_li,
      HOT_REPLY_POOL_CAP,
      |reply| CoreKvCmd::TxnGet {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
  async fn txn_batch_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnBatchGetReq,
  ) -> CoreKvRes<KvTxnBatchGetResp> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_batch_get(shard, epoch, req),
      &self.kv_tx_li,
      HOT_REPLY_POOL_CAP,
      |reply| CoreKvCmd::TxnBatchGet {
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
        .txn_single_commit(shard, epoch, req, commit_ts),
      &self.kv_tx_li,
      HOT_REPLY_POOL_CAP,
      |reply| CoreKvCmd::TxnSingleCommit {
        shard,
        epoch,
        req,
        commit_ts,
        reply
      },
      KvRpcErr::Undetermined,
      notify_ok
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
      self.local_store.txn_scan(shard, epoch, req),
      &self.kv_tx_li,
      HOT_REPLY_POOL_CAP,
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
      self.local_store.txn_lock(shard, epoch, req, deadline),
      &self.kv_lock_tx_li,
      HOT_REPLY_POOL_CAP,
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
      self.local_store.txn_unlock_pess(shard, epoch, req),
      &self.kv_rel_tx_li,
      COLD_REPLY_POOL_CAP,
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
      self.local_store.txn_delete_range(shard, epoch, req),
      &self.kv_tx_li,
      COLD_REPLY_POOL_CAP,
      |reply| CoreKvCmd::TxnDeleteRange { shard, epoch, req, reply },
      KvRpcErr::Undetermined,
      resp => resp.deleted > 0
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
      self.local_store.poll_cdc(shard, epoch, req),
      &self.kv_tx_li,
      COLD_REPLY_POOL_CAP,
      |reply| CoreKvCmd::PollCdc {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
  async fn reader_register(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRegReq,
  ) -> CoreKvRes<KvReaderLease> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.reader_register(shard, epoch, req),
      &self.kv_tx_li,
      COLD_REPLY_POOL_CAP,
      |reply| CoreKvCmd::ReaderRegister {
        shard,
        epoch,
        req,
        reply
      },
      KvRpcErr::Undetermined
    )
  }
  async fn reader_renew(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRenewReq,
  ) -> CoreKvRes<KvReaderLease> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.reader_renew(shard, epoch, req),
      &self.kv_tx_li,
      COLD_REPLY_POOL_CAP,
      |reply| CoreKvCmd::ReaderRenew {
        shard,
        epoch,
        req,
        reply
      },
      KvRpcErr::Undetermined
    )
  }
  async fn reader_release(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderReleaseReq,
  ) -> CoreKvRes<()> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.reader_release(shard, epoch, req),
      &self.kv_tx_li,
      COLD_REPLY_POOL_CAP,
      |reply| CoreKvCmd::ReaderRelease {
        shard,
        epoch,
        req,
        reply
      },
      KvRpcErr::Undetermined
    )
  }
  async fn reader_report_safe(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvMemberSafeReportReq,
  ) -> CoreKvRes<KvMemberSafeReportResp> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.reader_report_safe(shard, epoch, req),
      &self.kv_tx_li,
      COLD_REPLY_POOL_CAP,
      |reply| CoreKvCmd::ReaderReportSafe {
        shard,
        epoch,
        req,
        reply
      },
      KvRpcErr::Undetermined
    )
  }

  async fn txn_get_leased(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetLeasedReq,
  ) -> CoreKvRes<KvTxnGetResp> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_get_leased(shard, epoch, req),
      &self.kv_tx_li,
      HOT_REPLY_POOL_CAP,
      |reply| CoreKvCmd::TxnGetLeased {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
  async fn txn_batch_get_leased(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnBatchGetLeasedReq,
  ) -> CoreKvRes<KvTxnBatchGetLeasedResp> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_batch_get_leased(shard, epoch, req),
      &self.kv_tx_li,
      COLD_REPLY_POOL_CAP,
      |reply| CoreKvCmd::TxnBatchGetLeased {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
  async fn txn_scan_leased(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanLeasedReq,
  ) -> CoreKvRes<KvTxnScanResp> {
    dispatch_kv_op!(
      self,
      shard,
      self.local_store.txn_scan_leased(shard, epoch, req),
      &self.kv_tx_li,
      HOT_REPLY_POOL_CAP,
      |reply| CoreKvCmd::TxnScanLeased {
        shard,
        epoch,
        req,
        reply
      }
    )
  }
}
