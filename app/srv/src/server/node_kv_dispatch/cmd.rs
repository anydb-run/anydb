//! Cross-core KV and release-lane mailbox command vocabulary (`IF87` + `IF148`).

use anydb_kv_rpc::{
  KvMemberSafeReportReq, KvMemberSafeReportResp, KvPollCdcReq, KvPollCdcResp, KvReaderLease,
  KvReaderRegReq, KvReaderReleaseReq, KvReaderRenewReq, KvScanItem, KvScanReq, KvTxnAbortReq,
  KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp, KvTxnBatchGetReq, KvTxnBatchGetResp,
  KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetLeasedReq,
  KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp,
  KvTxnScanLeasedReq, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq,
};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hlc_clock::HlcTs;

use super::dispatch::KvReply;

/// Bounded per-core general and lock-wait KV operations forwarded across cores (`IF87` + `IF148`).
pub enum CoreKvCmd {
  Wake,
  Get {
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    reply: KvReply<Option<Vec<u8>>>,
  },
  Put {
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
    reply: KvReply<()>,
  },
  Delete {
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    reply: KvReply<()>,
  },
  Scan {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvScanReq,
    reply: KvReply<Vec<KvScanItem>>,
  },
  TxnGet {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
    reply: KvReply<KvTxnGetResp>,
  },
  TxnBatchGet {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnBatchGetReq,
    reply: KvReply<KvTxnBatchGetResp>,
  },
  TxnScan {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanReq,
    reply: KvReply<KvTxnScanResp>,
  },
  TxnPrepare {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    reply: KvReply<KvTxnPrepareResp>,
  },
  TxnSingleCommit {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
    reply: KvReply<KvTxnCommitResp>,
  },
  TxnStatus {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
    reply: KvReply<KvTxnStatusResp>,
  },
  TxnDeleteRange {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
    reply: KvReply<KvTxnDeleteRangeResp>,
  },
  TxnLock {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnLockReq,
    deadline: Option<DeadlineMs>,
    reply: KvReply<KvTxnLockResp>,
  },
  PollCdc {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvPollCdcReq,
    reply: KvReply<KvPollCdcResp>,
  },
  ReaderRegister {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRegReq,
    reply: KvReply<KvReaderLease>,
  },
  ReaderRenew {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRenewReq,
    reply: KvReply<KvReaderLease>,
  },
  ReaderRelease {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderReleaseReq,
    reply: KvReply<()>,
  },
  ReaderReportSafe {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvMemberSafeReportReq,
    reply: KvReply<KvMemberSafeReportResp>,
  },
  TxnGetLeased {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetLeasedReq,
    reply: KvReply<KvTxnGetResp>,
  },
  TxnBatchGetLeased {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnBatchGetLeasedReq,
    reply: KvReply<KvTxnBatchGetLeasedResp>,
  },
  TxnScanLeased {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanLeasedReq,
    reply: KvReply<KvTxnScanResp>,
  },
}

/// Dedicated release-class fast-lane commands isolated from blocking `TxnLock` queues (`IF148`).
pub enum CoreRelCmd {
  Commit {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
    reply: KvReply<KvTxnCommitResp>,
  },
  Abort {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
    reply: KvReply<()>,
  },
  Unlock {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
    reply: KvReply<()>,
  },
  UnlockPess {
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
    reply: KvReply<()>,
  },
}
