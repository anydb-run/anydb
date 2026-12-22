//! Billion-bucket ordered object metadata layout, three-tier placement and
//! delimiter skip-scan listing.

#![forbid(unsafe_code)]

mod error;
mod list;
mod model;
mod pack;

pub use error::{Error, Result};
pub use list::{ListItem, ListPage, ListReq, ObjectMetaIndex, is_current_key};
pub use model::{
  BlobRef, BlobRefRecord, BucketRecord, INLINE_MAX_BYTE, LifecycleExpireRecord,
  ObjectCurrentRecord, ObjectVersionRecord, PACK_MAX_BYTE, PackBackRefRecord, PackCatalogRecord,
  Placement, placement_for,
};
pub use pack::PackRefIndex;
