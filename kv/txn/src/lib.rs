//! HLC-based single-shard zero-network MVCC and cross-shard on-demand 2PC engine.

mod cdc;
mod mvcc;
mod participant;
mod participant_cleanup;
mod participant_codec;
mod participant_read;
mod participant_resolve;
mod single_commit;
mod store;
mod ts;

#[doc(hidden)]
pub use cdc::resolved_ts_from_bounds;
pub use cdc::{
  CdcPollErr, SegSummary, ShardCdcPage, ShardWalCdcCache, merge_shard_cdc_pages,
  poll_shard_cdc_cached, poll_shard_cdc_raw,
};
pub use mvcc::{
  MVCC_KIND_DATA, MVCC_KIND_INTENT, MVCC_KIND_TXN, MVCC_KIND_TXN_FLOOR, MVCC_KIND_TXN_TRACK,
  MVCC_TRAILER_LEN, MVCC_VAL_INCOMPAT_TXN_SOURCE, MvccKeyBuf, TXN_FLOOR_KEY, TXN_KEY_PREFIX,
  TXN_TRACK_PREFIX, decode_intent_key, decode_mvcc_key, decode_mvcc_ts_only, decode_mvcc_val,
  decode_mvcc_val_with_source, decode_txn_key, decode_txn_track_key, encode_intent_key,
  encode_mvcc_key, encode_mvcc_put_owned, encode_mvcc_val, encode_mvcc_val_owned,
  encode_mvcc_val_with_source, encode_txn_key, encode_txn_track_key, encode_user_end,
  encode_user_prefix, is_meta_key,
};
pub use participant::{
  AsyncCommitSpec, IntentOp, IntentReadAction, IntentRecord, PrepareItem, PrepareReq, TxnDecision,
  TxnRecord, TxnStatus, check_intent_for_read, participant_prepare_tracked_with_gate,
  participant_prepare_tracked_with_guard, participant_prepare_with_gate,
};
pub use participant_cleanup::{
  ConfirmStatus, TxnCleanupSafePoint, TxnCleanupStats, participant_cleanup_floor,
  participant_cleanup_txns_with_gate, participant_confirm_shards_with_gate,
  participant_pending_shards, participant_register_shards_with_gate,
};
pub use participant_codec::{
  INTENT_INCOMPAT_ASYNC_COMMIT, INTENT_INCOMPAT_TXN_SOURCE, TXN_INCOMPAT_ASYNC_COMMIT,
  TxnCleanupFloor, TxnTrackRecord, decode_intent_record, decode_txn_cleanup_floor,
  decode_txn_record, decode_txn_track, encode_intent_record, encode_txn_cleanup_floor,
  encode_txn_record, encode_txn_track,
};
pub use participant_read::{
  bound_intent_window, find_blocking_intent_in_window, scan_intents_in_range, scan_intents_page,
};
pub use participant_resolve::{
  UnlockGateReq, participant_abort_with_gate, participant_commit_with_gate,
  participant_commit_with_gate_metered, participant_status, participant_unlock_with_gate,
  participant_unlock_with_gate_metered,
};
pub use single_commit::SingleCommitSpec;
pub use store::{
  CommitUsageMeter, KeyGateMgr, KvNamespace, LsmKvStore, LsmKvTxn, NamespaceUsageDelta,
  PessAcquireCtx, PessBatchGuard, PessLockClock, PessLockMgr, PessTryAcquire, PessWaitCtx,
  PessWaiterGuard, ScanProjection, ScanWindow, scan_shard_mvcc_page, scan_shard_mvcc_window,
};
pub use ts::prev_ts;
