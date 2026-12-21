//! PD GC barrier interface for one client.

use super::*;

impl GcPd for PdClient {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    let req = pdpb::GetGcStateRequest {
      header: Some(self.header()),
      keyspace_scope: Some(keyspace_scope(keyspace_id)?),
    };
    let resp: pdpb::GetGcStateResponse = self.call(path::pd::GET_GC_STATE, &req).await?;
    let state = resp
      .gc_state
      .ok_or(KvError::RegionError("pd gc state is missing"))?;
    GcState::from_pd(keyspace_id, state)
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    let req = pdpb::AdvanceTxnSafePointRequest {
      header: Some(self.header()),
      keyspace_scope: Some(keyspace_scope(keyspace_id)?),
      target,
    };
    let resp: pdpb::AdvanceTxnSafePointResponse =
      self.call(path::pd::ADVANCE_TXN_SAFE_POINT, &req).await?;
    Ok(TxnSafePointAdvance {
      old_txn_safe_point: resp.old_txn_safe_point,
      new_txn_safe_point: resp.new_txn_safe_point,
      blocker_description: resp.blocker_description,
    })
  }

  async fn advance_gc_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<GcSafePointAdvance> {
    let req = pdpb::AdvanceGcSafePointRequest {
      header: Some(self.header()),
      keyspace_scope: Some(keyspace_scope(keyspace_id)?),
      target,
    };
    let resp: pdpb::AdvanceGcSafePointResponse =
      self.call(path::pd::ADVANCE_GC_SAFE_POINT, &req).await?;
    Ok(GcSafePointAdvance {
      old_gc_safe_point: resp.old_gc_safe_point,
      new_gc_safe_point: resp.new_gc_safe_point,
    })
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    GcCoordinator::validate_service_id(keyspace_id, barrier_id)?;
    let req = pdpb::SetGcBarrierRequest {
      header: Some(self.header()),
      keyspace_scope: Some(keyspace_scope(keyspace_id)?),
      barrier_id: barrier_id.to_owned(),
      barrier_ts,
      ttl_second,
    };
    let resp: pdpb::SetGcBarrierResponse = self.call(path::pd::SET_GC_BARRIER, &req).await?;
    resp
      .new_barrier_info
      .map(GcBarrier::from)
      .ok_or(KvError::RegionError(
        "pd set gc barrier returned no barrier",
      ))
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    GcCoordinator::validate_service_id(keyspace_id, barrier_id)?;
    let req = pdpb::DeleteGcBarrierRequest {
      header: Some(self.header()),
      keyspace_scope: Some(keyspace_scope(keyspace_id)?),
      barrier_id: barrier_id.to_owned(),
    };
    let resp: pdpb::DeleteGcBarrierResponse = self.call(path::pd::DELETE_GC_BARRIER, &req).await?;
    // PD omits deleted_barrier_info when a lease expired or a retry won the race.
    if resp.header.is_none() {
      return Err(KvError::RegionError("pd delete gc barrier missing header"));
    }
    Ok(())
  }
}
