//! Remote compaction coordination protocol and optimistic CAS `.compactions` store.

mod codec;
mod error;
mod spi;
mod store;
mod types;

pub use codec::{COMPACTIONS_MAGIC, COMPACTIONS_VER, decode_state, encode_state};
pub use error::{CompactErr, CompactResult};
pub use spi::SpiCompactionsStore;
pub use store::CompactionsStore;
pub use types::{
  CompactionId, CompactionJob, CompactionStatus, CompactionsState, GcWatermark, SstId,
};
