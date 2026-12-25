#![forbid(unsafe_code)]
//! Sharded KV internal RPC server and auto-routing client over `hio_rpc` and `ClusterRouter`.

mod client;
#[cfg(feature = "server")]
mod pess_lock;
mod proto;
mod proto_cdc;
mod proto_err;
mod server;
#[cfg(feature = "server")]
mod server_shard;
#[cfg(feature = "server")]
mod server_shard_ops;
mod txn_coord;
mod util;

pub use client::KvRpcClient;
pub use proto::{
  ERR_ALREADY_EXISTS, ERR_CDC_CURSOR_EXPIRED, ERR_CONFLICT, ERR_INTERNAL, ERR_INVALID_RANGE,
  ERR_KEY_LOCKED, ERR_KEY_NOT_FOUND, ERR_KEY_TOO_LARGE, ERR_LOCK_TIMEOUT, ERR_NOT_HELD,
  ERR_NOT_OWNER, ERR_STALE_EPOCH, ERR_UNAVAILABLE, ERR_VERSION_MISMATCH, IDEM_DONE_ERR,
  IDEM_DONE_OK, IDEM_IN_FLIGHT, IDEM_UNKNOWN, KV_WIRE_VERSION, KvAck, KvDeleteReq, KvGetReq,
  KvGetResp, KvIdemQueryReq, KvIdemQueryResp, KvPutReq, KvRpcErr, KvScanItem, KvScanReq,
  KvScanResp, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareItem,
  KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq, LOCK_MODE_EXCLUSIVE, LOCK_MODE_SHARED, LOCK_WAIT_BLOCK,
  LOCK_WAIT_NO_WAIT, M_DELETE, M_GET, M_POLL_CDC, M_PUT, M_QUERY_IDEM, M_SCAN, M_TXN_ABORT,
  M_TXN_COMMIT, M_TXN_DELETE_RANGE, M_TXN_GET, M_TXN_LOCK, M_TXN_PREPARE, M_TXN_SCAN, M_TXN_STATUS,
  M_TXN_UNLOCK, M_TXN_UNLOCK_PESS, SVC_KV, TXN_DECISION_ABORTED, TXN_DECISION_COMMITTED,
  TXN_DECISION_NONE, TXN_DECISION_PENDING, TXN_GET_LOCKED, TXN_GET_OK, TXN_SCAN_LOCKED,
  TXN_SCAN_OK, TXN_STATUS_ABORTED, TXN_STATUS_COMMITTED, TXN_STATUS_PENDING, TXN_STATUS_UNKNOWN,
  decode_err, encode_err, map_kv_to_rpc_err,
};
pub use proto_cdc::{
  CDC_OP_DELETE, CDC_OP_PUT, KvCdcEvent, KvPollCdcReq, KvPollCdcResp, merge_cdc_pages,
};
pub use server::{KvLocalStore, KvRpcHandler, KvRpcServer};
#[cfg(feature = "server")]
pub use server_shard::ShardKvStore;
pub use txn_coord::{
  ClusterTxnCoord, CoordFault, TxnCommitCtx, map_rpc_to_kv_err, merge_write_cond,
  scan_map_into_batch,
};
