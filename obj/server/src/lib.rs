//! Peer object-storage RPC server and local short-circuit client over `hio_rpc`.

mod client;
mod proto;
mod server;

pub use client::PeerObjClient;
pub use proto::{
  M_DELETE, M_FENCE_EPOCH, M_GET, M_HEAD, M_LIST_PREFIX, M_PUT, M_RANGE_READ, SVC_OBJ,
};
pub use server::{ObjRpcHandler, ObjRpcServer};
