//! Shared `SVC_TOPO` write-request decoding and structural validation.

use core::result::Result as CoreResult;

use anydb_cluster_topo::from_wire_endpoint_li;
use anydb_spi_type::{Locality, NodeEndpointSet};
use hio_rpc::decode_msg;

use super::{
  ERR_TOPO_BAD_REQ, M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_LIFECYCLE, M_TOPO_REDIRECT_GRANT,
  M_TOPO_REMOVE_GRANT_AT_EPOCH, M_TOPO_SHARD_OP, M_TOPO_UPDATE_ENDPOINTS, ROUTE_ALG_MEMENTO_V1,
  WireAllocIncReq, WireAnnounceReq, WireLifecycleReq, WireRedirectGrantReq, WireShardGrant,
  WireShardOpReq, WireUpdateEndpointsReq, format::validate_shard_format, wire_net_to_domain,
};

/// Validated `SVC_TOPO` write command shared between witness and peer RPC dispatchers.
pub(in crate::server) enum DecodedTopoWrite {
  Announce {
    id: u64,
    incarnation: u64,
    locality: Locality,
    endpoint_li: NodeEndpointSet,
    roles: u16,
    ready_roles: u16,
    active: bool,
    grant_li: Vec<WireShardGrant>,
  },
  AllocInc {
    id: u64,
    locality: Locality,
    endpoint_li: NodeEndpointSet,
    roles: u16,
    ready_roles: u16,
    active: bool,
  },
  UpdateEndpoints {
    id: u64,
    incarnation: u64,
    endpoint_li: NodeEndpointSet,
    expected_ver: u64,
  },
  BeginDrain {
    node_id: u64,
    incarnation: u64,
  },
  MarkDown {
    node_id: u64,
    incarnation: u64,
  },
  UpsertGrant {
    shard_id: u64,
    owner: u64,
    epoch: u64,
  },
  SetShardCount {
    shard_count: u32,
  },
  ShardOp(WireShardOpReq),
  RedirectGrant(WireRedirectGrantReq),
}

fn bad_req(msg: impl Into<String>) -> (u16, String) {
  (ERR_TOPO_BAD_REQ, msg.into())
}

/// Decodes and validates one `SVC_TOPO` write request payload once without cloning endpoints.
pub(in crate::server) fn decode_topo_write_req(
  method_id: u32,
  payload: &[u8],
) -> CoreResult<Option<DecodedTopoWrite>, (u16, String)> {
  match method_id {
    M_TOPO_ANNOUNCE => {
      let req = decode_msg::<WireAnnounceReq>(payload).map_err(|_| bad_req("bad announce req"))?;
      let (locality, endpoint_li) = wire_net_to_domain(req.locality, req.endpoint_li)
        .map_err(|_| bad_req("invalid announce net"))?;
      Ok(Some(DecodedTopoWrite::Announce {
        id: req.id,
        incarnation: req.incarnation,
        locality,
        endpoint_li,
        roles: req.roles,
        ready_roles: req.ready_roles,
        active: req.active,
        grant_li: req.grant_li,
      }))
    }
    M_TOPO_ALLOC_INC => {
      let req = decode_msg::<WireAllocIncReq>(payload).map_err(|_| bad_req("bad alloc_inc req"))?;
      let (locality, endpoint_li) = wire_net_to_domain(req.locality, req.endpoint_li)
        .map_err(|_| bad_req("invalid alloc_inc net"))?;
      Ok(Some(DecodedTopoWrite::AllocInc {
        id: req.id,
        locality,
        endpoint_li,
        roles: req.roles,
        ready_roles: req.ready_roles,
        active: req.active,
      }))
    }
    M_TOPO_UPDATE_ENDPOINTS => {
      let req = decode_msg::<WireUpdateEndpointsReq>(payload)
        .map_err(|_| bad_req("bad update_endpoints req"))?;
      let endpoint_li = from_wire_endpoint_li(req.endpoint_li)
        .map_err(|_| bad_req("invalid update_endpoints net"))?;
      Ok(Some(DecodedTopoWrite::UpdateEndpoints {
        id: req.id,
        incarnation: req.incarnation,
        endpoint_li,
        expected_ver: req.expected_ver,
      }))
    }
    M_TOPO_LIFECYCLE => {
      let req =
        decode_msg::<WireLifecycleReq>(payload).map_err(|_| bad_req("bad lifecycle req"))?;
      match req {
        WireLifecycleReq::BeginDrain {
          node_id,
          incarnation,
          ..
        } => Ok(Some(DecodedTopoWrite::BeginDrain {
          node_id,
          incarnation,
        })),
        WireLifecycleReq::MarkDown {
          node_id,
          incarnation,
          ..
        } => Ok(Some(DecodedTopoWrite::MarkDown {
          node_id,
          incarnation,
        })),
        WireLifecycleReq::UpsertGrant {
          shard_id,
          owner,
          epoch,
        } => Ok(Some(DecodedTopoWrite::UpsertGrant {
          shard_id,
          owner,
          epoch,
        })),
        WireLifecycleReq::SetShardCount { shard_count } => {
          validate_shard_format(shard_count, ROUTE_ALG_MEMENTO_V1)
            .map_err(|err| bad_req(err.to_string()))?;
          Ok(Some(DecodedTopoWrite::SetShardCount { shard_count }))
        }
      }
    }
    M_TOPO_SHARD_OP | M_TOPO_REMOVE_GRANT_AT_EPOCH => {
      let Ok(req) = decode_msg::<WireShardOpReq>(payload) else {
        return Err(bad_req("bad shard op req"));
      };
      if !req.valid_for(method_id) {
        return Err(bad_req("bad shard op req"));
      }
      Ok(Some(DecodedTopoWrite::ShardOp(req)))
    }
    M_TOPO_REDIRECT_GRANT => {
      let Ok(req) = decode_msg::<WireRedirectGrantReq>(payload) else {
        return Err(bad_req("bad redirect grant req"));
      };
      if req.owner == 0 || req.epoch == 0 {
        return Err(bad_req("bad redirect grant req"));
      }
      Ok(Some(DecodedTopoWrite::RedirectGrant(req)))
    }
    _ => Ok(None),
  }
}
