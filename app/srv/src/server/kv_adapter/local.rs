//! Per-core local KV store wrapper dispatching to `NodeCoreKvDispatch` without `Box::pin` overhead.

use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcErr, KvScanItem, KvScanReq, KvTxnAbortReq,
  KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq,
  KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq,
  KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hlc_clock::HlcTs;

#[cfg(feature = "role-kv")]
use crate::server::node_kv::NodeCoreKvDispatch;

/// Single-variant local dispatch wrapper keeping [`super::NodeKvBackend`] layout compact (`IF87` + `IF153`).
#[derive(Clone, Default)]
pub enum NodeLocalKv {
  /// Absent local KV store on pure-remote / query-only cores.
  #[default]
  Absent,
  /// Core-local shard store + cross-core bounded mailbox router on KV nodes.
  #[cfg(feature = "role-kv")]
  Sharded(NodeCoreKvDispatch),
}

impl KvLocalStore for NodeLocalKv {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, key);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.get(shard, epoch, key).await,
    }
  }

  async fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, key, val);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.put(shard, epoch, key, val).await,
    }
  }

  async fn delete(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, key);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.delete(shard, epoch, key).await,
    }
  }

  async fn scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.scan(shard, epoch, req).await,
    }
  }

  async fn txn_prepare(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.txn_prepare(shard, epoch, req).await,
    }
  }

  async fn txn_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.txn_commit(shard, epoch, req).await,
    }
  }

  async fn txn_abort(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.txn_abort(shard, epoch, req).await,
    }
  }

  async fn txn_status(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.txn_status(shard, epoch, req).await,
    }
  }

  async fn txn_unlock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.txn_unlock(shard, epoch, req).await,
    }
  }

  async fn txn_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.txn_get(shard, epoch, req).await,
    }
  }

  async fn txn_single_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req, commit_ts);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.txn_single_commit(shard, epoch, req, commit_ts).await,
    }
  }

  async fn txn_scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.txn_scan(shard, epoch, req).await,
    }
  }

  async fn txn_lock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnLockReq,
    deadline: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req, deadline);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.txn_lock(shard, epoch, req, deadline).await,
    }
  }

  async fn txn_unlock_pess(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.txn_unlock_pess(shard, epoch, req).await,
    }
  }

  async fn txn_delete_range(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.txn_delete_range(shard, epoch, req).await,
    }
  }

  async fn poll_cdc(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => s.poll_cdc(shard, epoch, req).await,
    }
  }
}
