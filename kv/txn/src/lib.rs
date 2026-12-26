//! HLC-based single-shard zero-network MVCC and cross-shard on-demand 2PC engine.

mod cdc;
mod mvcc;
mod participant;
mod participant_codec;
mod participant_resolve;
mod store;

pub use cdc::{
  CdcPollErr, SegSummary, ShardCdcPage, ShardWalCdcCache, merge_shard_cdc_pages,
  poll_shard_cdc_cached, poll_shard_cdc_raw,
};
pub use mvcc::{
  MVCC_KIND_DATA, MVCC_KIND_INTENT, MVCC_KIND_TXN, MVCC_TRAILER_LEN, TXN_KEY_PREFIX,
  decode_intent_key, decode_mvcc_key, decode_mvcc_ts_only, decode_mvcc_val,
  decode_mvcc_val_with_source, encode_intent_key, encode_mvcc_key, encode_mvcc_put_owned,
  encode_mvcc_val, encode_mvcc_val_owned, encode_mvcc_val_with_source, encode_txn_key,
  encode_user_end, encode_user_prefix, is_meta_key,
};
pub use participant::{
  IntentOp, IntentReadAction, IntentRecord, PrepareItem, PrepareReq, SingleCommitSpec, TxnDecision,
  TxnRecord, TxnStatus, bound_intent_window, check_intent_for_read, find_blocking_intent_in_window,
  participant_prepare_with_gate, participant_prepare_with_guard, scan_intents_in_range,
  scan_intents_page,
};
pub use participant_codec::{
  decode_intent_record, decode_txn_record, encode_intent_record, encode_txn_record,
};
pub use participant_resolve::{
  UnlockGateReq, participant_abort_with_gate, participant_commit_with_gate, participant_status,
  participant_unlock_with_gate,
};
pub use store::{
  CommitUsageMeter, GatePermit, KeyGateMgr, KvNamespace, LsmKvStore, LsmKvTxn, NamespaceUsageDelta,
  PessAcquireCtx, PessBatchGuard, PessLockClock, PessLockMgr, PessTryAcquire, PessWaitCtx,
  PessWaiterGuard, scan_shard_mvcc_page,
};
