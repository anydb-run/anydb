//! Per-core `!Send` object storage traits and validation types.

mod checksum;
mod direct;
mod error;
mod store;
mod types;

pub use checksum::{Checksum, ChecksumAlg, ChecksumHasher};
pub use direct::{
  BitrotSpanMeta, DirectBypassReason, DirectTransferProbe, ObjReadSession, PinnedDirectFile,
};
pub use error::{ObjErr, ObjResult, VolErr, VolResult};
pub use store::{ObjStore, ObjStreamStore, VolStore};
pub use types::{
  CodecKind, CodecTier, DEFAULT_CHUNK_BYTE, DeleteCond, DeleteMatch, FenceReq, ListCursor,
  ListPage, ListPageReq, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE, ObjData, ObjKey, ObjMeta,
  PutCond, PutMatch, RangeSpec, StreamClass, StreamGetReq, StreamPutInit, VolKind,
};
