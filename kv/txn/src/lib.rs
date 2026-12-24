//! HLC-based single-shard zero-network MVCC and cross-shard on-demand 2PC engine.

mod mvcc;
mod participant;
mod participant_codec;
mod store;

pub use mvcc::{
  INTENT_KEY_PREFIX, INTENT_KEY_PREFIX_END, TXN_KEY_PREFIX, decode_intent_key, decode_mvcc_key,
  decode_mvcc_val, decode_mvcc_val_with_source, encode_intent_key, encode_mvcc_key,
  encode_mvcc_val, encode_mvcc_val_with_source, encode_txn_key, encode_user_end,
  encode_user_prefix, is_meta_key,
};
pub use participant::{
  IntentOp, IntentReadAction, IntentRecord, PrepareItem, PrepareReq, TxnDecision, TxnRecord,
  TxnStatus, check_intent_for_read, participant_abort, participant_commit, participant_prepare,
  participant_status, participant_unlock, scan_intents_in_range,
};
pub use participant_codec::{
  decode_intent_record, decode_txn_record, encode_intent_record, encode_txn_record,
};
pub use store::{LsmKvStore, LsmKvTxn};
