//! Pure-Rust MD5 and SHA-1 accumulators shared by `plugin/builtin` and `plugin/pg_abi`,
//! re-exported from the single authoritative implementation in `anydb_base::crypto`.

pub use anydb_base::crypto::{
  Md5, Sha1, ct_eq, hmac_md5, hmac_sha1, md5, random_fill, sha1, wipe_bytes,
};
