//! Remote compaction coordination protocol and optimistic CAS `.compactions` store.

#![forbid(unsafe_code)]

mod codec;
mod store;

pub use codec::{
  COMPACTIONS_MAGIC, COMPACTIONS_VER, CompactionsRecord, HEADER_LEN, decode_record, decode_state,
  encode_record, encode_state,
};
pub use store::{CompactionsStore, map_obj_err};
