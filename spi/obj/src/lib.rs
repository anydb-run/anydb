//! Per-core `!Send` object storage traits and validation types.

mod checksum;
mod error;
mod store;
mod types;

pub use checksum::{Checksum, ChecksumAlg, ChecksumHasher};
pub use error::{ObjErr, ObjResult, VolErr, VolResult};
pub use store::{ObjAlignedStore, ObjPoolStatSpi, ObjStore, ObjStreamStore, VolStore};
pub use types::{
  CodecKind, DEFAULT_CHUNK_BYTE, FenceReq, ListCursor, ListPage, ListPageReq, MAX_INFLIGHT_CHUNKS,
  MAX_SMALL_OBJ_BYTE, ObjKey, ObjMeta, ObjPoolStat, ObjPoolState, PutCond, PutMatch, RangeSpec,
  StreamClass, StreamGetReq, StreamPutInit, VolKind,
};
