//! Transport-erased client, scan cursor, and 2PC coordinator handles for [`super::RemoteKvStore`].

use core::time::Duration;
use std::rc::Rc;

use anydb_cluster_route::{RouteResult, RouteTarget};
#[cfg(feature = "role-kv")]
use anydb_kv_rpc::KvTxnCleanupResp;
use anydb_kv_rpc::{
  ClusterTxnCoord, KvLocalStore, KvMemberSafeReportReq, KvMemberSafeReportResp, KvPollCdcReq,
  KvPollCdcResp, KvRpcClient, KvRpcErr, KvTxnLockReq, KvTxnLockResp, KvTxnUnlockPessReq,
  ReaderLeaseSnapshot, ScanCursor, TxnCommitCtx,
};
use anydb_spi_kv::{CommitRes, KeyRange, KvPair, VersionedVal};
use anydb_spi_type::{DeadlineMs, NodeId, ShardId};
use hio::PlatDriver;
use hio_rpc::CallBudget;
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcConn;
use hlc_clock::{HlcTs, SysWallClock};

use super::reader::ResumedReader;

macro_rules! dispatch_handle {
  ($self:expr, |$c:ident| $body:expr) => {
    match $self {
      Self::Plain($c) => $body,
      #[cfg(feature = "quic-mtls")]
      Self::Peer($c) => $body,
    }
  };
}

/// Transport-erased client handle supporting plaintext and mixed mTLS peer pools.
pub(in crate::server) enum KvClientHandle<S: KvLocalStore + 'static> {
  Plain(Rc<KvRpcClient<PlatDriver, S>>),
  #[cfg(feature = "quic-mtls")]
  Peer(Rc<KvRpcClient<PlatDriver, S, PeerRpcConn<PlatDriver>>>),
}

impl<S: KvLocalStore + 'static> KvClientHandle<S> {
  #[cfg(feature = "role-kv")]
  pub(in crate::server) fn local_store(&self) -> &S {
    match self {
      Self::Plain(c) => c.local_store(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.local_store(),
    }
  }

  #[cfg(feature = "role-kv")]
  pub(in crate::server) fn record_local_hit(&self) {
    match self {
      Self::Plain(c) => c.record_local_hit(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.record_local_hit(),
    }
  }

  #[cfg(feature = "role-kv")]
  pub(in crate::server) fn invalidate_shard_route(&self, shard: ShardId) {
    match self {
      Self::Plain(c) => c.invalidate_shard_route(shard),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.invalidate_shard_route(shard),
    }
  }

  pub(in crate::server) fn self_node(&self) -> NodeId {
    match self {
      Self::Plain(c) => c.self_node(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.self_node(),
    }
  }

  pub(in crate::server) fn call_budget(
    &self,
    deadline: Option<DeadlineMs>,
  ) -> Result<CallBudget, KvRpcErr> {
    match self {
      Self::Plain(c) => c.call_budget(deadline),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.call_budget(deadline),
    }
  }

  pub(in crate::server) fn shard_count(&self) -> u32 {
    match self {
      Self::Plain(c) => c.shard_count(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.shard_count(),
    }
  }

  pub(in crate::server) fn route_shard(
    &self,
    shard: ShardId,
    now_ms: u64,
  ) -> RouteResult<RouteTarget> {
    match self {
      Self::Plain(c) => c.route_shard(shard, now_ms),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.route_shard(shard, now_ms),
    }
  }

  pub(in crate::server) fn route_key(&self, key: &[u8], now_ms: u64) -> RouteResult<RouteTarget> {
    match self {
      Self::Plain(c) => c.route_key(key, now_ms),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.route_key(key, now_ms),
    }
  }

  pub(in crate::server) fn scan_targets(
    &self,
    start: &[u8],
    end: &[u8],
    now_ms: u64,
  ) -> RouteResult<Vec<RouteTarget>> {
    match self {
      Self::Plain(c) => c.scan_targets(start, end, now_ms),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.scan_targets(start, end, now_ms),
    }
  }

  pub(in crate::server) fn nudge_topo_refresh(&self, shard: ShardId) {
    match self {
      Self::Plain(c) => c.nudge_topo_refresh(shard),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.nudge_topo_refresh(shard),
    }
  }

  pub(in crate::server) fn has_live_peer(&self, node: NodeId) -> bool {
    match self {
      Self::Plain(c) => c.has_live_peer(node),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.has_live_peer(node),
    }
  }

  pub(super) fn has_open_peer(&self, node: NodeId) -> bool {
    match self {
      Self::Plain(c) => c.has_open_peer(node),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.has_open_peer(node),
    }
  }

  pub(super) fn timeout(&self) -> Duration {
    match self {
      Self::Plain(c) => c.timeout(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.timeout(),
    }
  }

  pub(in crate::server) async fn poll_cdc_shard_with_budget(
    &self,
    target: RouteTarget,
    req: KvPollCdcReq,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    dispatch_handle!(self, |c| {
      c.poll_cdc_shard_with_budget(target, req, budget, now_ms)
        .await
    })
  }

  pub(super) async fn txn_lock_with_budget(
    &self,
    route_key: &[u8],
    req: KvTxnLockReq,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    dispatch_handle!(self, |c| {
      c.txn_lock_with_budget(route_key, req, now_ms, budget).await
    })
  }

  pub(super) async fn txn_unlock_pess_with_budget(
    &self,
    route_key: &[u8],
    req: KvTxnUnlockPessReq,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    dispatch_handle!(self, |c| {
      c.txn_unlock_pess_with_budget(route_key, req, now_ms, budget)
        .await
    })
  }

  pub(in crate::server) async fn reader_report_safe_with_budget(
    &self,
    target: RouteTarget,
    req: KvMemberSafeReportReq,
    budget: CallBudget,
  ) -> Result<KvMemberSafeReportResp, KvRpcErr> {
    dispatch_handle!(self, |c| {
      c.reader_report_safe_with_budget(target, req, budget).await
    })
  }
}

/// Transport-erased scan cursor wrapper for latest-timestamp remote scans.
pub(in crate::server) enum KvScanCursor<'a, S: KvLocalStore + 'static> {
  Plain(ScanCursor<'a, PlatDriver, S, SysWallClock>),
  #[cfg(feature = "quic-mtls")]
  Peer(ScanCursor<'a, PlatDriver, S, SysWallClock, PeerRpcConn<PlatDriver>>),
}

impl<S: KvLocalStore + 'static> KvScanCursor<'_, S> {
  pub(in crate::server) async fn next_page(&mut self) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    match self {
      Self::Plain(cursor) => cursor.next_page().await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(cursor) => cursor.next_page().await,
    }
  }
}

/// Transport-erased 2PC transaction coordinator handle.
pub(in crate::server) enum KvCoordHandle<S: KvLocalStore + 'static> {
  Plain(Rc<ClusterTxnCoord<PlatDriver, S, SysWallClock>>),
  #[cfg(feature = "quic-mtls")]
  Peer(Rc<ClusterTxnCoord<PlatDriver, S, SysWallClock, PeerRpcConn<PlatDriver>>>),
}

impl<S: KvLocalStore + 'static> KvCoordHandle<S> {
  #[cfg(feature = "role-kv")]
  pub(in crate::server) fn alloc_reader_id(&self) -> u64 {
    match self {
      Self::Plain(c) => c.alloc_reader_id(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.alloc_reader_id(),
    }
  }

  pub(in crate::server) async fn batch_get_unpinned_fast(
    &self,
    key_li: &[&[u8]],
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    match self {
      Self::Plain(c) => c.batch_get_unpinned_fast(key_li, read_ts, deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.batch_get_unpinned_fast(key_li, read_ts, deadline).await,
    }
  }

  pub(in crate::server) fn alloc_txn_id(&self) -> u64 {
    match self {
      Self::Plain(c) => c.alloc_txn_id(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.alloc_txn_id(),
    }
  }

  pub(in crate::server) async fn commit_items(
    &self,
    ctx: TxnCommitCtx,
  ) -> Result<CommitRes, KvRpcErr> {
    match self {
      Self::Plain(c) => c.commit_items(ctx).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.commit_items(ctx).await,
    }
  }

  #[cfg(feature = "role-kv")]
  pub(in crate::server) async fn flush_pending_confirmations(
    &self,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    dispatch_handle!(self, |c| c.flush_pending_confirmations(budget).await)
  }

  #[cfg(feature = "role-kv")]
  pub(in crate::server) async fn cleanup_txns_on_shard(
    &self,
    shard: ShardId,
    safe_ts: HlcTs,
    absorbed_seq: Option<u64>,
    batch_limit: u32,
    budget: CallBudget,
  ) -> Result<KvTxnCleanupResp, KvRpcErr> {
    dispatch_handle!(self, |c| {
      c.cleanup_txns_on_shard(shard, safe_ts, absorbed_seq, batch_limit, budget)
        .await
    })
  }

  pub(in crate::server) fn scan_keys_cursor(
    &self,
    range: KeyRange,
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<KvScanCursor<'_, S>, KvRpcErr> {
    match self {
      Self::Plain(c) => c
        .scan_keys_cursor(range, read_ts, deadline)
        .map(KvScanCursor::Plain),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c
        .scan_keys_cursor(range, read_ts, deadline)
        .map(KvScanCursor::Peer),
    }
  }

  pub(in crate::server) async fn get_versioned_at(
    &self,
    key: &[u8],
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<VersionedVal>, KvRpcErr> {
    match self {
      Self::Plain(c) => c.get_versioned_at(key, read_ts, deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.get_versioned_at(key, read_ts, deadline).await,
    }
  }

  pub(in crate::server) async fn batch_get_at(
    &self,
    key_li: &[&[u8]],
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    match self {
      Self::Plain(c) => c.batch_get_at(key_li, read_ts, deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.batch_get_at(key_li, read_ts, deadline).await,
    }
  }

  pub(in crate::server) async fn scan_page(
    &self,
    range: &KeyRange,
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    match self {
      Self::Plain(c) => c.scan_page(range, read_ts, deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.scan_page(range, read_ts, deadline).await,
    }
  }

  pub(super) fn open_reader_resumed(
    &self,
    snapshot: ReaderLeaseSnapshot,
  ) -> Result<ResumedReader<'_, S>, KvRpcErr> {
    match self {
      Self::Plain(c) => c.open_reader_resumed(snapshot).map(ResumedReader::Plain),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.open_reader_resumed(snapshot).map(ResumedReader::Peer),
    }
  }
}
