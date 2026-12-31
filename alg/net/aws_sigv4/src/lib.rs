//! Pure no-IO AWS SigV4 signing, verification, presigned URLs, POST policy, and `aws-chunked` decoder.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod chunked;
mod crypto;
mod date;
mod error;
mod sign;
mod sigv4;
mod uri;

pub use chunked::{
  ChecksumAlg, ChunkedConfig, ChunkedDecoder, Step, StreamingKind, VerifiedTrailers,
};
pub use crypto::{
  EMPTY_SHA256_HEX, ct_eq, derive_signing_key, hmac_sha256, parse_sha256_hex, sha256, sha256_hex,
};
pub use date::{format_amz_date, parse_amz_date, unix_secs_from_utc, utc_components_from_secs};
pub use error::{Error, Result};
pub use sign::{
  PresignReq, SignReq, SignedHeaders, presign_query, sign_headers, sign_post_policy,
  verify_post_policy,
};
pub use sigv4::{
  CanonicalInput, HeaderLookup, MAX_PRESIGN_EXPIRES_SEC, MAX_SIGNED_HEADERS_BYTES,
  MAX_SIGNED_HEADERS_COUNT, ParsedSigV4, STREAMING_SIGNED, STREAMING_SIGNED_TRAILER,
  STREAMING_UNSIGNED_TRAILER, UNSIGNED_PAYLOAD, parse_request, verify_request,
};
pub use uri::{
  canonical_query_string, canonical_uri, collapse_ows, percent_decode, split_raw_query, uri_encode,
};
