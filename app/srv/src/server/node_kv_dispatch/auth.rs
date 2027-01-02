//! Remote witness lease RPC authority and KV mesh readiness actor (`IF145` + `IF146`).

mod peer_rpc;

#[cfg(not(feature = "role-consensus"))]
use core::time::Duration;
#[cfg(feature = "role-consensus")]
use core::{cell::Cell, time::Duration};
#[cfg(feature = "role-consensus")]
use std::rc::Rc;

#[cfg(feature = "role-consensus")]
use anydb_kv_shard::lease_rpc::WireLeaseErr;
use anydb_kv_shard::{
  LeaseAuthority, ShardAuthView,
  lease_rpc::{
    LeaseBeginHandoffReq, LeasePublishReq, LeaseRenewReq, LeaseRevokeReq, LeaseRpcResp,
    LeaseViewReq, M_LEASE_BEGIN_HANDOFF, M_LEASE_PUBLISH, M_LEASE_RENEW, M_LEASE_REVOKE,
    M_LEASE_VIEW,
  },
};
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
#[cfg(feature = "role-consensus")]
use hio_exec::try_now_ns;

pub use self::peer_rpc::RpcWitnessLeaseAuthority;
#[cfg(feature = "role-consensus")]
use super::super::node_witness::{WitnessLeaseOp, WitnessRelayMesh};
pub use super::router::{KvMeshCmd, spawn_kv_mesh_actor};

#[cfg(feature = "role-consensus")]
const LOCAL_LEADER_PEER_PREFER: Duration = Duration::from_secs(30);

#[cfg(feature = "role-consensus")]
fn local_leader_peer_prefer_until() -> Option<u64> {
  let prefer_ns = u64::try_from(LOCAL_LEADER_PEER_PREFER.as_nanos()).unwrap_or(u64::MAX);
  try_now_ns().ok().map(|n| n.saturating_add(prefer_ns))
}

#[derive(Clone)]
pub enum NodeLeaseAuthority {
  #[cfg(feature = "role-consensus")]
  Local(
    WitnessRelayMesh,
    Option<RpcWitnessLeaseAuthority>,
    Rc<Cell<Option<u64>>>,
  ),
  Rpc(RpcWitnessLeaseAuthority),
}

#[cfg(feature = "role-consensus")]
fn is_failover_wire_err(err: &WireLeaseErr) -> bool {
  matches!(
    err,
    WireLeaseErr::NotLeader { .. } | WireLeaseErr::NoQuorum | WireLeaseErr::Fenced
  )
}

impl NodeLeaseAuthority {
  /// Constructs a local-consensus-first lease authority with peer RPC failover.
  #[cfg(feature = "role-consensus")]
  #[must_use]
  pub fn local(relay: WitnessRelayMesh, rpc: Option<RpcWitnessLeaseAuthority>) -> Self {
    Self::Local(relay, rpc, Rc::new(Cell::new(None)))
  }

  async fn call_raw<Req: icode::Encode>(
    &self,
    method: u32,
    req: &Req,
    failover_sent: bool,
    rpc_timeout_override: Option<Duration>,
    #[cfg(feature = "role-consensus")] local_op: WitnessLeaseOp,
  ) -> DriverResult<LeaseRpcResp> {
    match self {
      #[cfg(feature = "role-consensus")]
      Self::Local(relay, rpc_opt, prefer_peer_until) => {
        if let Some(rpc) = rpc_opt
          && prefer_peer_until
            .get()
            .is_some_and(|dl| try_now_ns().is_ok_and(|now_ns| now_ns < dl))
        {
          match rpc
            .call_peer(method, req, failover_sent, rpc_timeout_override)
            .await
          {
            Ok(LeaseRpcResp::Err(ref e)) if is_failover_wire_err(e) => prefer_peer_until.set(None),
            Err(DriverErr::NoQuorum | DriverErr::Fenced | DriverErr::NotLeader { .. }) => {
              prefer_peer_until.set(None);
            }
            Ok(resp) => {
              prefer_peer_until.set(local_leader_peer_prefer_until());
              return Ok(resp);
            }
            Err(err) => return Err(err),
          }
        }
        let resp = relay.call_lease(local_op).await;
        if let LeaseRpcResp::Err(ref e) = resp
          && is_failover_wire_err(e)
          && let Some(rpc) = rpc_opt
        {
          let peer_res = rpc
            .call_peer(method, req, failover_sent, rpc_timeout_override)
            .await;
          if let Ok(ref pr) = peer_res
            && !matches!(pr, LeaseRpcResp::Err(e) if is_failover_wire_err(e))
          {
            prefer_peer_until.set(local_leader_peer_prefer_until());
          }
          return peer_res;
        }
        Ok(resp)
      }
      Self::Rpc(rpc) => {
        rpc
          .call_peer(method, req, failover_sent, rpc_timeout_override)
          .await
      }
    }
  }
  async fn dispatch_grant<Req: icode::Encode>(
    &self,
    shard: ShardId,
    method: u32,
    req: &Req,
    failover_sent: bool,
    rpc_timeout_override: Option<Duration>,
    #[cfg(feature = "role-consensus")] local_op: WitnessLeaseOp,
  ) -> DriverResult<LeaseGrant> {
    match self
      .call_raw(
        method,
        req,
        failover_sent,
        rpc_timeout_override,
        #[cfg(feature = "role-consensus")]
        local_op,
      )
      .await?
    {
      LeaseRpcResp::Grant { owner, epoch, .. } => Ok(LeaseGrant {
        shard,
        owner: NodeId(owner),
        epoch: Epoch(epoch),
        expire_ms: DeadlineMs(0),
      }),
      LeaseRpcResp::Err(e) => Err(DriverErr::from(e)),
      _ => Err(DriverErr::Internal(
        "unexpected lease grant rpc response".into(),
      )),
    }
  }
}

impl LeaseAuthority for NodeLeaseAuthority {
  async fn begin_handoff(&mut self, shard: ShardId, owner: NodeId) -> DriverResult<LeaseGrant> {
    let req = LeaseBeginHandoffReq {
      shard: shard.0,
      owner: owner.0,
    };
    self
      .dispatch_grant(
        shard,
        M_LEASE_BEGIN_HANDOFF,
        &req,
        true,
        None,
        #[cfg(feature = "role-consensus")]
        WitnessLeaseOp::BeginHandoff {
          shard: shard.0,
          owner: owner.0,
        },
      )
      .await
  }
  async fn publish(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    let req = LeasePublishReq {
      shard: shard.0,
      owner: owner.0,
      epoch: epoch.0,
      ttl_ms,
    };
    self
      .dispatch_grant(
        shard,
        M_LEASE_PUBLISH,
        &req,
        true,
        None,
        #[cfg(feature = "role-consensus")]
        WitnessLeaseOp::Publish {
          shard: shard.0,
          owner: owner.0,
          epoch: epoch.0,
          ttl_ms,
        },
      )
      .await
  }
  async fn renew(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    prev_gen: u64,
    ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    let req = LeaseRenewReq {
      shard: shard.0,
      owner: owner.0,
      epoch: epoch.0,
      prev_gen,
      ttl_ms,
    };
    // Keep per-peer renewal failover well under the lease TTL so a dead peer never stalls recovery past expiry.
    let renew_timeout = Some(Duration::from_millis((ttl_ms / 4).clamp(250, 2_500)));
    self
      .dispatch_grant(
        shard,
        M_LEASE_RENEW,
        &req,
        true,
        renew_timeout,
        #[cfg(feature = "role-consensus")]
        WitnessLeaseOp::Renew {
          shard: shard.0,
          owner: owner.0,
          epoch: epoch.0,
          prev_gen,
          ttl_ms,
        },
      )
      .await
  }
  async fn revoke(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    seq: u64,
  ) -> DriverResult<()> {
    let req = LeaseRevokeReq {
      shard: shard.0,
      owner: owner.0,
      epoch: epoch.0,
      seq,
    };
    match self
      .call_raw(
        M_LEASE_REVOKE,
        &req,
        true,
        None,
        #[cfg(feature = "role-consensus")]
        WitnessLeaseOp::Revoke {
          shard: shard.0,
          owner: owner.0,
          epoch: epoch.0,
          seq,
        },
      )
      .await?
    {
      LeaseRpcResp::Unit => Ok(()),
      LeaseRpcResp::Err(e) => Err(DriverErr::from(e)),
      _ => Err(DriverErr::Internal(
        "unexpected lease revoke rpc response".into(),
      )),
    }
  }
  async fn sync_view(&self, shard: ShardId) -> DriverResult<Option<(ShardAuthView, u64)>> {
    let req = LeaseViewReq {
      shard: shard.0,
      sync: true,
    };
    match self
      .call_raw(
        M_LEASE_VIEW,
        &req,
        true,
        None,
        #[cfg(feature = "role-consensus")]
        WitnessLeaseOp::View {
          shard: shard.0,
          sync: true,
        },
      )
      .await?
    {
      LeaseRpcResp::View(opt) => Ok(opt.map(|v| {
        let serviceable = v.owner.map(|o| LeaseGrant {
          shard,
          owner: NodeId(o),
          epoch: Epoch(v.epoch),
          expire_ms: DeadlineMs(v.ttl_ms),
        });
        (
          ShardAuthView {
            fenced_epoch: Epoch(v.fenced_epoch),
            serviceable,
          },
          v.seq,
        )
      })),
      LeaseRpcResp::Err(e) => Err(DriverErr::from(e)),
      _ => Err(DriverErr::Internal(
        "unexpected lease view rpc response".into(),
      )),
    }
  }
}
