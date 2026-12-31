//! Billion-bucket ordered object metadata layout, three-tier placement, and
//! bucket notification control-plane projection.

#![forbid(unsafe_code)]

mod error;
pub mod key;
mod model;
mod notify;

pub use anydb_spi_obj::S3BucketAdapter;
pub use error::{Error, Result};
pub use key::{OBJ_PACK_CATALOG, pack_backref_pack_range, pack_catalog_key, pack_catalog_range};
pub use model::{
  BlobRef, BucketRecord, INLINE_MAX_BYTE, ObjectCurrentRecord, ObjectVersionRecord, PACK_MAX_BYTE,
  PackBackRefRecord, PackCatalogRecord, Placement, placement_for,
};
pub use notify::{
  BucketEventReq, BucketNotifyDecl, BucketNotifyDeclConfig, BucketRegisterCtx,
  EVENT_MASK_COMPLETE_MULTIPART, EVENT_MASK_COPY, EVENT_MASK_DELETE,
  EVENT_MASK_DELETE_MARKER_CREATED, EVENT_MASK_POST, EVENT_MASK_PUT, EVENT_OBJECT_CREATED,
  EVENT_OBJECT_CREATED_COMPLETE_MULTIPART, EVENT_OBJECT_CREATED_COPY, EVENT_OBJECT_CREATED_POST,
  EVENT_OBJECT_CREATED_PUT, EVENT_OBJECT_REMOVED, EVENT_OBJECT_REMOVED_DELETE,
  EVENT_OBJECT_REMOVED_DELETE_MARKER_CREATED, NotifyTargetKind, S3_LITERAL_RULE_PREFIX,
  S3KeyFilter, encode_s3_literal_pattern, ensure_bucket_resource, lookup_bucket_resource,
  stage_bucket_event, unregister_bucket_rules,
};
