use core::result;

use thiserror::Error;

/// Errors returned by AWS SigV4 parsing, signing, verification, and `aws-chunked` decoding.
#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum Error {
  /// Invalid percent-encoding or non-UTF-8 URI component.
  #[error("invalid URI: {0}")]
  InvalidUri(&'static str),

  /// Malformed Authorization header, credential scope, signed headers, or presign parameters.
  #[error("malformed SigV4 authorization: {0}")]
  MalformedAuth(&'static str),

  /// Missing required security header such as `x-amz-date`.
  #[error("missing security header: {0}")]
  MissingSecurityHeader(&'static str),

  /// Request contains neither presigned query parameters nor an Authorization header.
  #[error("missing SigV4 authentication credentials")]
  Anonymous,

  /// Request timestamp exceeds allowed clock skew.
  #[error("request time too skewed: {0}")]
  RequestTimeTooSkewed(&'static str),

  /// Presigned request has expired.
  #[error("presigned request has expired")]
  Expired,

  /// Signature, chunk signature, trailer signature, or signed header mismatch.
  #[error("signature does not match: {0}")]
  SignatureDoesNotMatch(&'static str),

  /// `x-amz-content-sha256` is invalid or mismatches payload digest.
  #[error("x-amz-content-sha256 does not match body digest")]
  ContentSha256Mismatch,

  /// Malformed `aws-chunked` framing, header, or trailer syntax.
  #[error("invalid aws-chunked stream: {0}")]
  InvalidChunked(&'static str),

  /// Trailer checksum digest failed verification.
  #[error("aws-chunked trailer digest mismatch: {0}")]
  TrailerDigestMismatch(&'static str),
}

/// Crate result alias.
pub type Result<T> = result::Result<T, Error>;
