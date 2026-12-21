//! Sharded KV internal RPC server and auto-routing client over `hio_rpc` and `ClusterRouter`.

mod client;
mod proto;
mod server;

pub use client::KvRpcClient;
pub use proto::{
  ERR_INTERNAL, ERR_NOT_HELD, ERR_STALE_EPOCH, KvAck, KvDeleteReq, KvGetReq, KvGetResp, KvPutReq,
  KvRpcErr, KvScanItem, KvScanReq, KvScanResp, M_DELETE, M_GET, M_PUT, M_SCAN, SVC_KV, decode_err,
  encode_err,
};
pub use server::{KvLocalStore, KvRpcHandler, KvRpcServer, ShardKvStore};
