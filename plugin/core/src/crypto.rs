//! Pure-Rust MD5 and SHA-1 accumulators shared by `plugin/builtin` and `plugin/pg_abi`,
//! re-exported from the single authoritative implementation in `anydb_base::crypto`.

pub use anydb_base::crypto::{MD5_LEN, Md5, SHA1_LEN, Sha1, hmac_md5, hmac_sha1, md5, sha1};
