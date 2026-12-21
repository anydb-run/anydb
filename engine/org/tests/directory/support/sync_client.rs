//! Minimal `Send + Sync` backend used only by compile-time threading checks.
//!
//! The production and simulator clients are deliberately single-core handles
//! that own `Rc`, so neither can prove the store's conditional `Send + Sync`
//! guarantee. This zero-sized backend never performs I/O; it only satisfies the
//! trait bounds needed to name a concrete `TiKvOrgStore` type.

use std::{rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};

/// Backend type that is `Send + Sync` without performing any work.
#[derive(Clone, Copy, Default)]
pub struct SyncClient;

impl KvIdentity for SyncClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    unimplemented!("compile-time threading check")
  }

  fn cluster_id(&self) -> u64 {
    unimplemented!("compile-time threading check")
  }
}

impl KvTxnRpc for SyncClient {
  async fn prewrite(&self, _req: PrewriteReq) -> KvResult<PrewriteResp> {
    unimplemented!("compile-time threading check")
  }

  async fn commit(&self, _req: CommitReq) -> KvResult<CommitResp> {
    unimplemented!("compile-time threading check")
  }

  async fn rollback(&self, _req: RollbackReq) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }

  async fn pessimistic_lock(&self, _req: PessimisticReq) -> KvResult<PessimisticResp> {
    unimplemented!("compile-time threading check")
  }

  async fn pessimistic_rollback(&self, _req: RollbackReq) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }

  async fn check_secondary_lock(&self, _req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    unimplemented!("compile-time threading check")
  }

  async fn check_txn_status(&self, _req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    unimplemented!("compile-time threading check")
  }

  async fn resolve_lock(&self, _req: ResolveLockReq) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }

  async fn heartbeat(&self, _req: HeartbeatReq) -> KvResult<u64> {
    unimplemented!("compile-time threading check")
  }

  async fn flush(&self, _req: FlushReq) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }

  async fn buffer_get(&self, _req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unimplemented!("compile-time threading check")
  }
}

impl KvClient for SyncClient {
  async fn tso(&self) -> KvResult<u64> {
    unimplemented!("compile-time threading check")
  }

  async fn get(&self, _req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unimplemented!("compile-time threading check")
  }

  async fn scan(&self, _req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    unimplemented!("compile-time threading check")
  }

  async fn scan_reverse(&self, _req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    unimplemented!("compile-time threading check")
  }

  async fn get_store_safe_ts(
    &self,
    _store_id: u64,
    _start: &[u8],
    _end: &[u8],
    _budget: TimeoutBudget,
    _now: Instant,
  ) -> KvResult<u64> {
    unimplemented!("compile-time threading check")
  }

  async fn coprocessor(&self, _req: CoprReq) -> KvResult<CoprBatch> {
    unimplemented!("compile-time threading check")
  }

  async fn destroy_range(&self, _req: DestroyReq) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }

  fn route(&self, _start: &[u8], _end: &[u8]) -> Vec<Route> {
    unimplemented!("compile-time threading check")
  }

  fn window(&self, _store_id: u64) -> Rc<AdaptiveWindow> {
    unimplemented!("compile-time threading check")
  }

  fn route_prefix(&self, _start: &[u8], _end: &[u8], _max_region: usize) -> Vec<Route> {
    unimplemented!("compile-time threading check")
  }

  fn route_suffix(&self, _lower: &[u8], _upper: &[u8], _max_region: usize) -> Vec<Route> {
    unimplemented!("compile-time threading check")
  }

  async fn warm_prefix(
    &self,
    _start: &[u8],
    _end: &[u8],
    _max_region: usize,
    __budget: TimeoutBudget,
  ) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }

  async fn warm_suffix(
    &self,
    _lower: &[u8],
    _upper: &[u8],
    _max_region: usize,
    __budget: TimeoutBudget,
  ) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }

  fn region_cnt(&self, _key_li: &[&[u8]]) -> Option<usize> {
    unimplemented!("compile-time threading check")
  }

  async fn warm_region_cnt(&self, _key_li: &[&[u8]]) -> KvResult<usize> {
    unimplemented!("compile-time threading check")
  }
}
