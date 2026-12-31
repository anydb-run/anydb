//! `TLSA` record representation, usability validation, and digest matching.

use sha2::{Digest as _, Sha256, Sha512};

use crate::extract_spki_der;

/// Certificate usage: `DANE-TA` (trust anchor assertion, RFC 6698).
pub const TLSA_USAGE_DANE_TA: u8 = 2;
/// Certificate usage: `DANE-EE` (domain-issued end-entity certificate, RFC 6698).
pub const TLSA_USAGE_DANE_EE: u8 = 3;

/// Selector: full X.509 certificate in DER format (`Cert`).
pub const TLSA_SELECTOR_CERT: u8 = 0;
/// Selector: `SubjectPublicKeyInfo` in DER format (`SPKI`).
pub const TLSA_SELECTOR_SPKI: u8 = 1;

/// Matching type: exact match on the selected bytes (`Full`).
pub const TLSA_MATCH_EXACT: u8 = 0;
/// Matching type: SHA-256 digest of the selected bytes (`SHA2-256`).
pub const TLSA_MATCH_SHA256: u8 = 1;
/// Matching type: SHA-512 digest of the selected bytes (`SHA2-512`).
pub const TLSA_MATCH_SHA512: u8 = 2;

/// Minimum wire length of a `TLSA` RDATA payload: 3 header octets + >= 1 association octet.
const TLSA_WIRE_MIN_LEN: usize = 4;
/// Byte length of a SHA-256 digest.
const SHA256_DIGEST_LEN: usize = 32;
/// Byte length of a SHA-512 digest.
const SHA512_DIGEST_LEN: usize = 64;

/// Parsed RFC 6698 `TLSA` record parameters and certificate association data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsaEntry {
  /// Certificate usage (`2` = `DANE-TA`, `3` = `DANE-EE`; `0`/`1` are `PKIX-*`).
  pub usage: u8,
  /// Selector (`0` = full certificate DER, `1` = `SubjectPublicKeyInfo` DER).
  pub selector: u8,
  /// Matching type (`0` = exact bytes, `1` = SHA-256, `2` = SHA-512).
  pub matching_type: u8,
  /// Raw certificate association data bytes.
  pub cert_data: Vec<u8>,
}

impl TlsaEntry {
  /// Creates a [`TlsaEntry`] from raw `TLSA` fields.
  #[inline]
  #[must_use]
  pub const fn new(usage: u8, selector: u8, matching_type: u8, cert_data: Vec<u8>) -> Self {
    Self {
      usage,
      selector,
      matching_type,
      cert_data,
    }
  }

  /// Parses one raw wire-encoded `TLSA` RDATA slice (`[usage, selector, matching_type, data...]`).
  ///
  /// Returns `None` when the slice has fewer than 4 octets (empty association data).
  #[inline]
  #[must_use]
  pub fn parse_wire(rdata: &[u8]) -> Option<Self> {
    if rdata.len() < TLSA_WIRE_MIN_LEN {
      return None;
    }
    Some(Self {
      usage: rdata[0],
      selector: rdata[1],
      matching_type: rdata[2],
      cert_data: rdata[3..].to_vec(),
    })
  }

  /// Converts a decoded [`dns_wire::RData`] into [`Self`] when it carries a `TLSA` record.
  ///
  /// Returns `None` for non-`TLSA` records or empty association data.
  #[cfg(feature = "dns_wire")]
  #[cfg_attr(docsrs, doc(cfg(feature = "dns_wire")))]
  #[must_use]
  pub fn from_rdata(rdata: &dns_wire::RData) -> Option<Self> {
    match rdata {
      dns_wire::RData::Tlsa {
        usage,
        selector,
        matching_type,
        data,
      } => (!data.is_empty()).then(|| Self {
        usage: *usage,
        selector: *selector,
        matching_type: *matching_type,
        cert_data: data.clone(),
      }),
      dns_wire::RData::Raw { rtype, data } if *rtype == dns_wire::QType::Tlsa.code() => {
        Self::parse_wire(data)
      }
      _ => None,
    }
  }

  /// Reports whether `cert_data` has the expected octet length for `matching_type`.
  ///
  /// Exact (`0`) requires non-empty data, SHA-256 (`1`) requires 32 octets, and
  /// SHA-512 (`2`) requires 64 octets. Unsupported matching types return `false`.
  #[inline]
  #[must_use]
  pub fn is_valid_digest_len(&self) -> bool {
    match self.matching_type {
      TLSA_MATCH_EXACT => !self.cert_data.is_empty(),
      TLSA_MATCH_SHA256 => self.cert_data.len() == SHA256_DIGEST_LEN,
      TLSA_MATCH_SHA512 => self.cert_data.len() == SHA512_DIGEST_LEN,
      _ => false,
    }
  }

  /// Reports whether this entry is a usable RFC 7672 / DANE record (`DANE-TA`/`DANE-EE`).
  ///
  /// Requires `usage` in `{2, 3}`, `selector` in `{0, 1}`, `matching_type` in `{0, 1, 2}`,
  /// and matching `cert_data` length (`> 0`, `32`, or `64`).
  #[inline]
  #[must_use]
  pub fn is_usable(&self) -> bool {
    matches!(self.usage, TLSA_USAGE_DANE_TA | TLSA_USAGE_DANE_EE)
      && self.selector <= TLSA_SELECTOR_SPKI
      && self.is_valid_digest_len()
  }
}

/// Checks whether DER certificate `cert_der` satisfies a single `TLSA` entry.
#[must_use]
pub fn matches_tlsa(entry: &TlsaEntry, cert_der: &[u8]) -> bool {
  let selected = match entry.selector {
    TLSA_SELECTOR_CERT => cert_der,
    TLSA_SELECTOR_SPKI => match extract_spki_der(cert_der) {
      Some(spki) => spki,
      None => return false,
    },
    _ => return false,
  };
  match entry.matching_type {
    TLSA_MATCH_EXACT => !entry.cert_data.is_empty() && selected == entry.cert_data.as_slice(),
    TLSA_MATCH_SHA256 => {
      entry.cert_data.len() == SHA256_DIGEST_LEN
        && Sha256::digest(selected).as_slice() == entry.cert_data.as_slice()
    }
    TLSA_MATCH_SHA512 => {
      entry.cert_data.len() == SHA512_DIGEST_LEN
        && Sha512::digest(selected).as_slice() == entry.cert_data.as_slice()
    }
    _ => false,
  }
}

/// Per-certificate lazy cache avoiding repeated SPKI extraction and SHA-256/SHA-512
/// hashing when multiple `TLSA` entries are evaluated against the same certificate.
pub(crate) struct CertDigestCache<'a> {
  cert_der: &'a [u8],
  spki: Option<Option<&'a [u8]>>,
  cert_sha256: Option<[u8; SHA256_DIGEST_LEN]>,
  cert_sha512: Option<[u8; SHA512_DIGEST_LEN]>,
  spki_sha256: Option<Option<[u8; SHA256_DIGEST_LEN]>>,
  spki_sha512: Option<Option<[u8; SHA512_DIGEST_LEN]>>,
}

impl<'a> CertDigestCache<'a> {
  #[inline]
  pub(crate) const fn new(cert_der: &'a [u8]) -> Self {
    Self {
      cert_der,
      spki: None,
      cert_sha256: None,
      cert_sha512: None,
      spki_sha256: None,
      spki_sha512: None,
    }
  }

  fn spki_der(&mut self) -> Option<&'a [u8]> {
    if let Some(cached) = self.spki {
      return cached;
    }
    let extracted = extract_spki_der(self.cert_der);
    self.spki = Some(extracted);
    extracted
  }

  pub(crate) fn matches(&mut self, entry: &TlsaEntry) -> bool {
    match (entry.selector, entry.matching_type) {
      (TLSA_SELECTOR_CERT, TLSA_MATCH_EXACT) => {
        !entry.cert_data.is_empty() && self.cert_der == entry.cert_data.as_slice()
      }
      (TLSA_SELECTOR_CERT, TLSA_MATCH_SHA256) => {
        if entry.cert_data.len() != SHA256_DIGEST_LEN {
          return false;
        }
        let digest = self
          .cert_sha256
          .get_or_insert_with(|| Sha256::digest(self.cert_der).into());
        digest.as_slice() == entry.cert_data.as_slice()
      }
      (TLSA_SELECTOR_CERT, TLSA_MATCH_SHA512) => {
        if entry.cert_data.len() != SHA512_DIGEST_LEN {
          return false;
        }
        let digest = self
          .cert_sha512
          .get_or_insert_with(|| Sha512::digest(self.cert_der).into());
        digest.as_slice() == entry.cert_data.as_slice()
      }
      (TLSA_SELECTOR_SPKI, TLSA_MATCH_EXACT) => {
        if entry.cert_data.is_empty() {
          return false;
        }
        let Some(spki) = self.spki_der() else {
          return false;
        };
        spki == entry.cert_data.as_slice()
      }
      (TLSA_SELECTOR_SPKI, TLSA_MATCH_SHA256) => {
        if entry.cert_data.len() != SHA256_DIGEST_LEN {
          return false;
        }
        let cached = if let Some(cached) = self.spki_sha256 {
          cached
        } else {
          let computed = self.spki_der().map(|spki| Sha256::digest(spki).into());
          self.spki_sha256 = Some(computed);
          computed
        };
        let Some(digest) = cached else {
          return false;
        };
        digest.as_slice() == entry.cert_data.as_slice()
      }
      (TLSA_SELECTOR_SPKI, TLSA_MATCH_SHA512) => {
        if entry.cert_data.len() != SHA512_DIGEST_LEN {
          return false;
        }
        let cached = if let Some(cached) = self.spki_sha512 {
          cached
        } else {
          let computed = self.spki_der().map(|spki| Sha512::digest(spki).into());
          self.spki_sha512 = Some(computed);
          computed
        };
        let Some(digest) = cached else {
          return false;
        };
        digest.as_slice() == entry.cert_data.as_slice()
      }
      _ => false,
    }
  }
}
