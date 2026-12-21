//! Low-level two-phase-commit RPC implementations of the real client.

use super::TiKvClient;
use crate::{
  backend::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq, ValueLi,
  },
  error::KvResult,
};

impl KvTxnRpc for TiKvClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    TiKvClient::prewrite(self, req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    TiKvClient::commit(self, req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    TiKvClient::rollback(self, req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    TiKvClient::pessimistic_lock(self, req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    TiKvClient::pessimistic_rollback(self, req).await
  }

  async fn pessimistic_rollback_physical(&self, req: RollbackReq) -> KvResult<()> {
    TiKvClient::pessimistic_rollback_physical(self, req).await
  }

  async fn pessimistic_lock_at(
    &self,
    req: PessimisticReq,
    now_phys: u64,
  ) -> KvResult<PessimisticResp> {
    TiKvClient::pessimistic_lock_at(self, req, now_phys).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    TiKvClient::check_secondary_lock(self, req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    TiKvClient::check_txn_status(self, req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    TiKvClient::resolve_lock(self, req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    TiKvClient::heartbeat(self, req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    TiKvClient::flush(self, req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    TiKvClient::buffer_get(self, req).await
  }
}
