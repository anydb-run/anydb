//! Optimistic CAS `.compactions` store, binary framing, and subcompaction coordination.

mod codec;
mod store;
mod store_subtask;
mod subtask;

pub use codec::{
  AcmpCorruptKind, COMPACTIONS_MAGIC, COMPACTIONS_VER, CheckpointWire, CompactionsBodyWire,
  CompactionsRecord, HEADER_LEN, JobExtWire, JobWire, KeyRangeWire, LevelSstWire, TierSpecWire,
  decode_record, decode_record_detailed, decode_state, encode_record, encode_state,
};
pub use store::{ClaimedJob, CompactionsStore, map_obj_err};
pub use store_subtask::PlanJobOpts;
pub use subtask::{
  CompactionRange, JobCompressionKind, JobExtMeta, JobFilterKind, JobKeyDomain, JobTierSpec,
  SubcompactionCheckpoint, SubcompactionPlanSpec,
};
