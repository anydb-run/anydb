//! Billion-bucket ordered object metadata layout, three-tier placement, and
//! bucket notification control-plane projection.

#![forbid(unsafe_code)]

mod error;
pub mod key;
mod model;
mod notify;

pub use error::{Error, Result};
pub use model::{
  BlobRef, BucketRecord, INLINE_MAX_BYTE, ObjectCurrentRecord, ObjectVersionRecord, PACK_MAX_BYTE,
  PackBackRefRecord, PackCatalogRecord, Placement, placement_for,
};
pub use notify::{
  BucketEventReq, BucketNotificationConfig, BucketNotificationRule, BucketRegisterCtx,
  EVENT_MASK_COMPLETE_MULTIPART, EVENT_MASK_DELETE, EVENT_MASK_PUT, EVENT_OBJECT_CREATED,
  EVENT_OBJECT_CREATED_COMPLETE_MULTIPART, EVENT_OBJECT_CREATED_PUT, EVENT_OBJECT_REMOVED,
  EVENT_OBJECT_REMOVED_DELETE, ensure_bucket_resource, is_valid_bucket_name,
  lookup_bucket_resource, stage_bucket_event,
};
