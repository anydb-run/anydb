//! `G11` `node_topo_sync` control-plane test fixtures.

#[path = "support/common.rs"]
mod common;

use std::{
  error::Error,
  net::{IpAddr, Ipv6Addr, SocketAddr, UdpSocket},
};

use anydb_cluster_topo::TopoSnapshot;
use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcErr, KvScanItem, KvScanReq, KvTxnAbortReq,
  KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq,
  KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq,
  KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
};
use anydb_spi_cluster::MemberInfo;
use anydb_spi_type::{DeadlineMs, Epoch, ShardId, TopoVer};
pub(super) use common::*;

pub(super) fn v6_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
}

pub(super) fn ipv6_loopback_available() -> bool {
  UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).is_ok()
}

pub(super) fn free_udp_addr(ip: IpAddr) -> Result<SocketAddr, Box<dyn Error>> {
  let sock = UdpSocket::bind(SocketAddr::new(ip, 0))?;
  Ok(sock.local_addr()?)
}

#[derive(Clone, Default)]
pub(super) struct DummyKvLocalStore;

impl KvLocalStore for DummyKvLocalStore {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Ok(None)
  }
  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: Vec<u8>,
    _val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }
  async fn delete(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }
  async fn scan(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    Ok(Vec::new())
  }
  async fn txn_prepare(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_abort(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_status(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_unlock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_get(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_single_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnPrepareReq,
    _ts: hlc_clock::HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_scan(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_lock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnLockReq,
    _d: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_unlock_pess(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_delete_range(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn poll_cdc(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
}

pub(super) fn snap_with(ver: u64, member_li: Vec<MemberInfo>) -> TopoSnapshot {
  TopoSnapshot {
    ver: TopoVer(ver),
    tombstone_gc_ver: TopoVer(0),
    ring: None,
    member_li,
    shard_override_li: Vec::new(),
    shard_tombstone_li: Vec::new(),
    prefix_override_li: Vec::new(),
    prefix_tombstone_li: Vec::new(),
    shard_max_epoch_li: Vec::new(),
  }
}
