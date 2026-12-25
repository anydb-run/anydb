//! Optimistic CAS `.compactions` store, binary framing, and subcompaction coordination.

mod codec;
mod store;
mod store_subtask;
mod subtask;

pub use codec::{
  COMPACTIONS_MAGIC, COMPACTIONS_VER, CompactionsRecord, HEADER_LEN, decode_record, decode_state,
  encode_record, encode_state,
};
pub use store::{ClaimedJob, CompactionsStore, map_obj_err};
pub use store_subtask::PlanJobOpts;
pub use subtask::{
  CompactionRange, JobCompressionKind, JobExtMeta, JobFilterKind, JobKeyDomain, JobTierSpec,
  SubcompactionCheckpoint, SubcompactionPlanSpec,
};
