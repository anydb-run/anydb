//! Billion-bucket ordered object metadata layout, three-tier placement and
//! delimiter skip-scan listing.

#![forbid(unsafe_code)]

mod error;
pub mod key;
mod list;
mod model;
mod notify;
mod pack;

pub use error::{Error, Result};
pub use list::{ListItem, ListPage, ListReq, ObjectMetaIndex, is_current_key};
pub use model::{
  BlobRef, BlobRefRecord, BucketRecord, INLINE_MAX_BYTE, LifecycleExpireRecord,
  ObjectCurrentRecord, ObjectVersionRecord, PACK_MAX_BYTE, PackBackRefRecord, PackCatalogRecord,
  Placement, placement_for,
};
pub use notify::{
  BucketEventReq, BucketNotificationConfig, BucketNotificationRule, BucketRegisterCtx,
  EVENT_MASK_COMPLETE_MULTIPART, EVENT_MASK_DELETE, EVENT_MASK_PUT, EVENT_OBJECT_CREATED,
  EVENT_OBJECT_CREATED_COMPLETE_MULTIPART, EVENT_OBJECT_CREATED_PUT, EVENT_OBJECT_REMOVED,
  EVENT_OBJECT_REMOVED_DELETE, ensure_bucket_resource, lookup_bucket_resource, stage_bucket_event,
};
pub use pack::{DualViewSummary, PackRefIndex};
