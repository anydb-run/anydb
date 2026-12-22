//! Per-core `!Send` object storage traits and validation types.

mod checksum;
mod error;
mod store;
mod types;

pub use checksum::{Checksum, ChecksumAlg, ChecksumHasher};
pub use error::{ObjErr, ObjResult};
pub use store::{ObjAlignedStore, ObjPoolStatSpi, ObjStore, ObjStreamStore};
pub use types::{
  DEFAULT_CHUNK_BYTE, Epoch, ListCursor, ListPage, ListPageReq, MAX_INFLIGHT_CHUNKS,
  MAX_SMALL_OBJ_BYTE, ObjKey, ObjMeta, ObjPoolStat, ObjPoolState, PoolId, PutMode, RangeSpec,
  SetId, StreamGetReq, StreamPutInit,
};
