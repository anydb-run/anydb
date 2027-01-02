//! Tenant- and bucket-scoped per-core asynchronous S3 HTTP/1.1 gateway.

#![forbid(unsafe_code)]

pub mod auth;
mod bucket;
mod bucket_cfg;
mod bucket_cleanup;
mod bucket_cleanup_obj;
mod bucket_cors;
pub mod checksum;
mod direct_file;
mod epoch_alloc;
pub mod error;
mod keys;
mod lifecycle;
pub mod meta;
mod meta_bin;
mod meta_types;
mod multipart;
mod multipart_complete;
mod multipart_copy;
mod multipart_list;
mod object;
mod object_copy;
mod object_delete;
mod object_get;
mod object_list;
mod object_meta_ops;
mod object_stream;
mod object_version;
mod pack;
mod pack_ingest;
mod pack_ops;
mod policy;
mod policy_cache;
mod policy_eval;
mod post_object;
mod post_policy;
pub mod server;
mod sha256_stream;
pub mod sigv4;
mod sigv4_cache;
mod sigv4_chunked;
mod sigv4_sign;
mod sse_crypto;
mod ssec_copy;
mod ssec_mp;
mod staged_stream;
mod usage_acc;
mod usage_ops;
pub mod usage_quota;
mod version_id;
mod writer_lifecycle;
pub mod xml;
pub mod xml_config;
pub mod xml_version;

pub use anydb_spi_obj::is_valid_s3_bucket_name;
pub use auth::{
  CAP_S3_ADMIN, CAP_S3_ALL, CAP_S3_DELETE, CAP_S3_READ, CAP_S3_WRITE, S3AccessKeyId,
  decode_s3_access_key, encode_s3_access_key, encode_s3_access_key_u64, parse_s3_target,
  percent_decode, provision_s3_credential,
};
pub use aws_sigv4::uri_encode;
#[doc(hidden)]
pub use bucket_cfg::LifecycleRule;
pub use direct_file::{DirectFileBody, DirectFileDuplicate};
pub use error::{S3ErrCode, S3Error, S3Result};
#[doc(hidden)]
pub use lifecycle::{
  day_expiry_ms, is_current_expired, is_multipart_expired, is_noncurrent_expired,
  wants_expired_dm_cleanup,
};
pub use meta::S3Store;
pub use pack::PackSubmitResult;
pub use server::{
  BoundS3Server, S3Gateway, S3GatewayCfg, S3GatewayHooks, bind_s3_gateway,
  bind_s3_gateway_with_hooks, serve_s3,
};
pub use sigv4::{
  SigV4PresignOpts, SigV4SignReq, presign_sigv4_query, presign_sigv4_query_with, sign_sigv4_headers,
};
pub use sigv4_cache::{
  SIGNING_KEY_CACHE_CAP, SigningKeyCache, cached_signing_key, verify_request_with_cache,
};
pub use usage_quota::{
  DEFAULT_USAGE_FLUSH_THRESHOLD, DEFAULT_USAGE_HARD_CAP, KvQuotaLease, NoopQuotaLease,
  NoopUsageSink, OBJ_QUOTA_LEASE, QUOTA_LEASE_TTL_MS, QuotaLeaseGrant, QuotaScopeKey,
  S3BucketQuotaCfg, S3QuotaLeaseSpi, S3QuotaLedger, S3UsageAccumulator, S3UsageBucketKey,
  S3UsageCounters, S3UsageFlushEntry, S3UsageKvRow, S3UsageSink, USAGE_HOUR_MS,
  encode_s3_usage_kv_rows, write_s3_usage_kv_rows,
};
#[doc(hidden)]
pub use writer_lifecycle::WriterLifecycleTracker;
