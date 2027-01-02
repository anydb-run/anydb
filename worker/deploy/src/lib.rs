//! Multi-chunk ESM worker bundle manifest validation, atomic deploy, and cron reconciliation.

mod codec;
mod cron_map;
mod deployer;
mod manifest;

pub use codec::{decode_chunk, encode_chunk};
pub use deployer::{CurrentPointer, DeployJob, WorkerDeployer};
pub use manifest::{
  BucketBundleBinding, BundleBinding, BundleChunk, BundleEnvVar, BundleManifest, ChunkEncoding,
  ChunkKind, DEFAULT_COMPAT_DATE, DeployErr, DeployResult, EmailBundleBinding, JOB_MAGIC_VER,
  MANIFEST_MAGIC_VER, POINTER_MAGIC_VER, ValkeyBundleBinding, chunk_crc32, chunk_kind_name,
  decode_etag, encode_etag, is_text_chunk, is_valid_secret_key, parse_chunk_encoding,
  parse_chunk_kind, validate_version,
};
