//! Minimal `#![no_std]` ASN.1 DER, PEM, X.509 validity/SAN/fingerprint, and TLS host helpers.

#![no_std]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

#[cfg(feature = "alloc")]
extern crate alloc;

pub mod cert;
pub mod der;
pub mod host;
pub mod pem;
pub mod time;

#[cfg(feature = "alloc")]
pub use cert::extract_san_dns;
pub use cert::{
  SanEntry, cert_sha256, parse_not_after_ms, parse_not_after_secs, parse_validity_ms,
  parse_validity_secs, visit_san,
};
pub use der::{
  DerCursor, TAG_BIT_STRING, TAG_BOOLEAN, TAG_EXTENSIONS, TAG_GENERALIZED_TIME, TAG_INTEGER,
  TAG_OCTET_STRING, TAG_OID, TAG_SEQUENCE, TAG_UTC_TIME, TAG_VERSION, der_len,
};
pub use host::{is_valid_dns_host, is_valid_tls_host, wildcard_suffix};
#[cfg(feature = "alloc")]
pub use host::{norm_host, normalize_tls_host, wildcard_host_for};
pub use pem::{PemBlockIter, pem_block_body};
#[cfg(feature = "alloc")]
pub use pem::{
  PemDecodeError, PemDecodeOptions, decode_pem_block, decode_pem_blocks, decode_pem_certs,
  extract_pem_leaf_sha256, extract_pem_validity_ms,
};
pub use time::{parse_x509_time_ms, parse_x509_time_secs};
