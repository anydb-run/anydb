//! TiKV service messages mirrored from `tikvpb.proto` of kvproto
//! `08fddd37b0f5526219ac9730c51d4689cf3b6d33`.

use prost::Message;

use crate::kvrpcpb;

/// Empty test-only command.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct BatchCommandsEmptyRequest {
  /// Test identifier echoed by the response.
  #[prost(uint64, tag = "1")]
  pub test_id: u64,
  /// Server side delay before replying.
  #[prost(uint64, tag = "2")]
  pub delay_time: u64,
}

/// Result of [`BatchCommandsEmptyRequest`].
#[derive(Clone, Copy, PartialEq, Message)]
pub struct BatchCommandsEmptyResponse {
  /// Test identifier from the request.
  #[prost(uint64, tag = "1")]
  pub test_id: u64,
}

/// One command of a multiplexed batch.
#[derive(Clone, PartialEq, Message)]
pub struct BatchReq {
  /// Command payload.
  #[prost(
    oneof = "kvrpcpb::BatchCmd",
    tags = "1, 2, 3, 4, 6, 7, 8, 9, 10, 12, 22, 23, 24, 25, 26, 33, 35, 36, 37, 38, 39, 40, 255"
  )]
  pub cmd: Option<kvrpcpb::BatchCmd>,
}

/// One command batch sent over `tikvpb.Tikv/BatchCommands`.
#[derive(Clone, PartialEq, Message)]
pub struct BatchCommandsRequest {
  /// Commands in this batch.
  #[prost(message, repeated, tag = "1")]
  pub request_li: Vec<BatchReq>,
  /// Client identifiers echoed by the response.
  #[prost(uint64, repeated, tag = "2")]
  pub request_id_li: Vec<u64>,
}

/// One response of a multiplexed batch.
#[derive(Clone, PartialEq, Message)]
pub struct BatchResp {
  /// Response payload.
  #[prost(
    oneof = "batch_resp::Cmd",
    tags = "1, 2, 3, 4, 6, 7, 8, 9, 10, 12, 22, 23, 24, 25, 26, 33, 35, 36, 37, 38, 39, 40, 255"
  )]
  pub cmd: Option<batch_resp::Cmd>,
}

/// Response payload variants of [`BatchResp`].
pub mod batch_resp {
  use prost::Oneof;

  use crate::{coprocessor, kvrpcpb, tikvpb};

  /// Response payload.
  #[derive(Clone, PartialEq, Oneof)]
  pub enum Cmd {
    /// Point read.
    #[prost(message, tag = "1")]
    Get(kvrpcpb::GetResponse),
    /// Range scan.
    #[prost(message, tag = "2")]
    Scan(kvrpcpb::ScanResponse),
    /// Prewrite.
    #[prost(message, tag = "3")]
    Prewrite(kvrpcpb::PrewriteResponse),
    /// Commit.
    #[prost(message, tag = "4")]
    Commit(kvrpcpb::CommitResponse),
    /// Cleanup.
    #[prost(message, tag = "6")]
    Cleanup(kvrpcpb::CleanupResponse),
    /// Batch read.
    #[prost(message, tag = "7")]
    BatchGet(kvrpcpb::BatchGetResponse),
    /// Batch rollback.
    #[prost(message, tag = "8")]
    BatchRollback(kvrpcpb::BatchRollbackResponse),
    /// Lock scan.
    #[prost(message, tag = "9")]
    ScanLock(kvrpcpb::ScanLockResponse),
    /// Lock resolution.
    #[prost(message, tag = "10")]
    ResolveLock(kvrpcpb::ResolveLockResponse),
    /// Range deletion.
    #[prost(message, tag = "12")]
    DeleteRange(kvrpcpb::DeleteRangeResponse),
    /// Coprocessor response.
    #[prost(message, tag = "22")]
    Coprocessor(coprocessor::Response),
    /// Pessimistic lock.
    #[prost(message, tag = "23")]
    PessimisticLock(kvrpcpb::PessimisticLockResponse),
    /// Pessimistic rollback.
    #[prost(message, tag = "24")]
    PessimisticRollback(kvrpcpb::PessimisticRollbackResponse),
    /// Transaction status check.
    #[prost(message, tag = "25")]
    CheckTxnStatus(kvrpcpb::CheckTxnStatusResponse),
    /// Transaction heartbeat.
    #[prost(message, tag = "26")]
    TxnHeartBeat(kvrpcpb::TxnHeartBeatResponse),
    /// Secondary lock check.
    #[prost(message, tag = "33")]
    CheckSecondaryLocks(kvrpcpb::CheckSecondaryLocksResponse),
    /// Flashback phase two.
    #[prost(message, tag = "35")]
    FlashbackToVersion(kvrpcpb::FlashbackToVersionResponse),
    /// Flashback phase one.
    #[prost(message, tag = "36")]
    PrepareFlashbackToVersion(kvrpcpb::PrepareFlashbackToVersionResponse),
    /// Pipelined flush.
    #[prost(message, tag = "37")]
    Flush(kvrpcpb::FlushResponse),
    /// Buffer batch read.
    #[prost(message, tag = "38")]
    BufferBatchGet(kvrpcpb::BufferBatchGetResponse),
    /// Health feedback.
    #[prost(message, tag = "39")]
    GetHealthFeedback(kvrpcpb::GetHealthFeedbackResponse),
    /// Transaction status broadcast.
    #[prost(message, tag = "40")]
    BroadcastTxnStatus(kvrpcpb::BroadcastTxnStatusResponse),
    /// Test-only empty response.
    #[prost(message, tag = "255")]
    Empty(tikvpb::BatchCommandsEmptyResponse),
  }
}

/// One batch of responses over `tikvpb.Tikv/BatchCommands`.
#[derive(Clone, PartialEq, Message)]
pub struct BatchCommandsResponse {
  /// Responses in request order.
  #[prost(message, repeated, tag = "1")]
  pub response_li: Vec<BatchResp>,
  /// Client identifiers copied from the request.
  #[prost(uint64, repeated, tag = "2")]
  pub request_id_li: Vec<u64>,
  /// Current gRPC CPU usage of the store.
  #[prost(uint64, tag = "3")]
  pub transport_layer_load: u64,
  /// Store health signal.
  #[prost(message, optional, tag = "4")]
  pub health_feedback: Option<kvrpcpb::HealthFeedback>,
}
