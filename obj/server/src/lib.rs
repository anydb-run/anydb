//! Peer object-storage RPC server and local short-circuit client over `hio_rpc`.

mod client;
mod proto;
mod server;

pub use client::PeerObjClient;
pub use proto::{
  ERR_CORRUPT, ERR_PAYLOAD_TOO_LARGE, ERR_PROTOCOL, ERR_STALE_EPOCH, M_DELETE, M_FENCE_EPOCH,
  M_GET, M_GET_STREAM, M_HEAD, M_LIST_PAGE, M_LIST_PREFIX, M_PUT, M_PUT_STREAM, M_RANGE_READ,
  MetaMsg, PutReq, SVC_OBJ, decode_obj_err, encode_obj_err,
};
pub use server::{ObjRpcHandler, ObjRpcServer};
