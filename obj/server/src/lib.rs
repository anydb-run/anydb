//! Peer object-storage RPC server and local short-circuit client over `hio_rpc`.

#![forbid(unsafe_code)]

mod client;
mod client_pack;
mod client_stream;
mod conn;
mod proto;
mod proto_pack;
mod server;
mod server_ep;
mod server_pack;
mod slot;
mod stream;

pub use client::{PeerObjClient, RemoteOnly};
pub use client_pack::CompactVolumeArgs;
pub use conn::{BulkClient, ObjPeerConn, PeerDialer, PlainDualDialer};
pub use proto::{
  DeleteReq, DescribeDrivesResp, DriveInfoMsg, ERR_CHECKSUM_ALG_MISMATCH, ERR_CORRUPT,
  ERR_PAYLOAD_TOO_LARGE, ERR_PROTOCOL, ERR_STALE_EPOCH, ERR_UNKNOWN_CHECKSUM_ALG,
  ERR_VERSION_CONFLICT, FreshGroup, IDEM_DONE_ERR, IDEM_DONE_OK, IDEM_IN_FLIGHT, IDEM_UNKNOWN,
  M_DELETE, M_DESCRIBE_DRIVES, M_FENCE_EPOCH, M_FRESH_DRIVES, M_GET, M_GET_STREAM, M_HEAD,
  M_LIST_PAGE, M_PUT, M_PUT_STREAM, M_QUERY_IDEM, M_RANGE_READ, MetaMsg, OBJ_WIRE_VERSION,
  ObjIdemQueryReq, ObjIdemQueryResp, POOL_DRIVE_ID, PutCommitMsg, PutReq, PutStreamInitMsg,
  SVC_OBJ, decode_obj_err, encode_obj_err,
};
pub use proto_pack::{
  M_COMPACT_PACKED_VOLUME, M_GET_PACKED_NEEDLE, M_PUT_PACKED_BATCH, M_PUT_PACKED_STREAM,
  M_RANGE_READ_PACKED_NEEDLE,
};
pub use server::ObjRpcHandler;
pub use server_ep::ObjRpcServer;
pub use slot::PoolSlotHandle;
