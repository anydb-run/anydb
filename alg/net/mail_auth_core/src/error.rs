use std::result;

use thiserror::Error;

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum Error {
  #[error("invalid RSA prime")]
  InvalidRsaPrime,
  #[error("invalid key size")]
  InvalidKeySize,
  #[error("weak RSA modulus below minimum bit length")]
  WeakKey,
  #[error("invalid RSA key")]
  InvalidRsaKey,
  #[error("invalid public key")]
  InvalidPublicKey,
  #[error("invalid Ed25519 key")]
  InvalidEd25519Key,
  #[error("invalid base64 encoding")]
  InvalidBase64,
  #[error("invalid signature")]
  InvalidSignature,
  #[error("DKIM signature expired or invalid timestamp window")]
  SignatureExpired,
  #[error("DKIM identity tag does not align with signing domain")]
  IdentityMismatch,
  #[error("DKIM body length limit invalid or truncated")]
  BodyLimitInvalid,
  #[error("invalid DKIM tag")]
  InvalidDkimTag,
  #[error("unsupported DKIM algorithm")]
  UnsupportedAlg,
  #[error("unsupported DKIM canonicalization")]
  UnsupportedCanon,
  #[error("body hash mismatch")]
  BodyHashMismatch,
  #[error("signature mismatch")]
  SignatureMismatch,
  #[error("missing required header")]
  HeaderMissing,
  #[error("random generator failure")]
  Rng,
  #[error("invalid SPF record")]
  SpfSyntax,
  #[error("invalid DMARC syntax")]
  DmarcSyntax,
  #[error("duplicate DMARC tag")]
  DmarcDuplicateTag,
  #[error("missing required DMARC tag")]
  DmarcMissingTag,
  #[error("invalid DMARC version")]
  DmarcInvalidVersion,
  #[error("invalid DMARC tag value")]
  DmarcInvalidValue,
  #[error("multiple DMARC DNS records found")]
  DmarcMultipleRecords,
  #[error("invalid ARC chain: {0}")]
  ArcInvalid(&'static str),
  #[error("invalid SRS address: {0}")]
  SrsInvalid(&'static str),
  #[error("cryptographic envelope error: {0}")]
  Crypto(&'static str),
}

pub type Result<T> = result::Result<T, Error>;
