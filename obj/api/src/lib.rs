//! Per-core `!Send` object storage traits, validation types and in-memory simulator.

mod checksum;
mod error;
mod mem;
mod store;
mod types;

pub use checksum::{Checksum, ChecksumAlg, ChecksumHasher};
pub use error::{ObjErr, ObjResult};
pub use mem::MemObjStore;
pub use store::{ObjListPaginated, ObjStore, ObjStreamStore};
pub use types::{
  DEFAULT_CHUNK_BYTE, Epoch, ListCursor, ListPage, ListPageReq, MAX_INFLIGHT_CHUNKS,
  MAX_SMALL_OBJ_BYTE, ObjKey, ObjMeta, PoolId, PutMode, RangeSpec, SetId, StreamGetReq,
  StreamPutInit,
};
