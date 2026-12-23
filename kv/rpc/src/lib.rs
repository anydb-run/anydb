#![forbid(unsafe_code)]
//! Sharded KV internal RPC server and auto-routing client over `hio_rpc` and `ClusterRouter`.

mod client;
mod proto;
mod server;

pub use client::KvRpcClient;
pub use proto::{
  ERR_INTERNAL, ERR_NOT_HELD, ERR_STALE_EPOCH, IDEM_DONE_ERR, IDEM_DONE_OK, IDEM_IN_FLIGHT,
  IDEM_UNKNOWN, KvAck, KvDeleteReq, KvGetReq, KvGetResp, KvIdemQueryReq, KvIdemQueryResp, KvPutReq,
  KvRpcErr, KvScanItem, KvScanReq, KvScanResp, M_DELETE, M_GET, M_PUT, M_QUERY_IDEM, M_SCAN,
  SVC_KV, decode_err, encode_err,
};
pub use server::{KvLocalStore, KvRpcHandler, KvRpcServer, ShardKvStore};
