//! Billion-bucket ordered object metadata layout, three-tier placement and
//! delimiter skip-scan listing.

#![forbid(unsafe_code)]

mod error;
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
  BucketNotificationConfig, BucketNotificationRule, EVENT_OBJECT_CREATED,
  EVENT_OBJECT_CREATED_COMPLETE_MULTIPART, EVENT_OBJECT_CREATED_PUT, EVENT_OBJECT_REMOVED,
  EVENT_OBJECT_REMOVED_DELETE,
};
pub use pack::PackRefIndex;
