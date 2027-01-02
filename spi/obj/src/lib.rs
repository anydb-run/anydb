//! Per-core `!Send` object storage traits and validation types.

mod checksum;
mod direct;
mod error;
mod page;
mod s3_bucket;
mod store;
mod types;

pub use checksum::{Checksum, ChecksumAlg, ChecksumHasher};
pub use direct::{
  BitrotSpanMeta, DirectBypassReason, DirectTransferProbe, GuardedPinnedSource, ObjReadSession,
  PinnedClone, PinnedDirectFile, PinnedFileSpan, PinnedSource, UnsupportedPinned,
};
pub use error::{ObjErr, ObjResult, VolErr, VolResult};
pub use page::{PageBudget, ReadPage, ReadPageReq};
pub use s3_bucket::{
  S3_CLEANUP_KIND_BUCKET, S3_OBJ_CLEANUP_PENDING, S3_OBJ_PREFIX, S3BucketAdapter,
  is_valid_s3_bucket_name, s3_cleanup_bucket_key,
};
pub use store::{ObjStore, ObjStreamStore, VolStore};
pub use types::{
  CodecKind, CodecTier, DEFAULT_CHUNK_BYTE, DeleteCond, DeleteMatch, FenceReq, ListCursor,
  ListPage, ListPageReq, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE, ObjData, ObjKey, ObjMeta,
  ObjStorageStats, PackSealResult, PackWriteItem, PackedNeedleRef, PutCond, PutMatch, RangeSpec,
  StreamClass, StreamGetReq, StreamPutInit, VolKind,
};
