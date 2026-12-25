//! Multi-chunk ESM worker bundle manifest validation, atomic deploy, and cron reconciliation.

mod codec;
mod deployer;
mod manifest;

pub use codec::{decode_chunk, encode_chunk};
pub use deployer::WorkerDeployer;
pub use manifest::{
  BUNDLE_SCHEMA_VER, BucketBundleBinding, BundleBinding, BundleChunk, BundleManifest,
  DEFAULT_COMPAT_DATE, DeployErr, DeployResult, ENCODING_IDENTITY, ENCODING_LZ4, chunk_crc32_hex,
  chunk_kind_name, is_text_chunk, parse_chunk_kind, validate_version,
};
