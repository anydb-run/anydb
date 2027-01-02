//! Optimistic CAS `.compactions` store, binary framing, and subcompaction coordination.

mod codec;
mod frame;
mod store;
mod store_subtask;
mod subtask;

pub use codec::{
  AcmpCorruptKind, COMPACTIONS_MAGIC, COMPACTIONS_VER, CheckpointWire, CompactionsBodyWire,
  CompactionsRecord, HEADER_LEN, JobExtWire, JobWire, KeyRangeWire, LevelSstWire,
  OutputSstStatsMeta, OutputSstStatsWire, TierSpecWire, decode_record, decode_record_detailed,
  decode_state, encode_record, encode_state,
};
pub use frame::{
  ANYFRAME_HDR_LEN, AnyFrameHdr, AnyFrameRef, FrameError, INCOMPAT_CANONICAL_STRICT,
  INCOMPAT_COMPRESSED, INCOMPAT_DETACHED_PAYLOAD, INCOMPAT_ENCRYPTED, INCOMPAT_HAS_EXT_HDR,
  INCOMPAT_HAS_TLV_TAIL, INCOMPAT_KNOWN_MASK, decode_anyframe, encode_anyframe,
};
pub use store::{ClaimedJob, CompactionsStore, map_obj_err};
pub use store_subtask::PlanJobOpts;
pub use subtask::{
  CompactionRange, JobExtMeta, JobTierSpec, SubcompactionCheckpoint, SubcompactionPlanSpec,
};
