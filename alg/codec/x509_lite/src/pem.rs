//! Zero-allocation PEM block scanner and Base64 DER decoder.

#[cfg(feature = "alloc")]
use alloc::string::String;
#[cfg(feature = "alloc")]
use alloc::vec::Vec;
#[cfg(feature = "alloc")]
use core::fmt;

#[cfg(feature = "alloc")]
use crate::cert::{cert_sha256, parse_validity_ms};

const PEM_BEGIN_PREFIX: &str = "-----BEGIN ";
const PEM_END_PREFIX: &str = "-----END ";
const PEM_SUFFIX: &str = "-----";

/// Options controlling multi-block PEM decoding.
#[cfg(feature = "alloc")]
#[derive(Debug, Clone, Copy)]
pub struct PemDecodeOptions<'a> {
  /// Labels accepted in `-----BEGIN {label}-----` boundaries.
  pub allowed_labels: &'a [&'a str],
  /// Whether a `BEGIN` encountered inside an active block is rejected.
  pub reject_nested: bool,
}

/// Error returned by [`decode_pem_blocks`].
#[cfg(feature = "alloc")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PemDecodeError<'a> {
  /// A `BEGIN` boundary used a label outside [`PemDecodeOptions::allowed_labels`].
  UnexpectedLabel(&'a str),
  /// A `BEGIN` boundary appeared while another block was still open.
  NestedBegin,
  /// An `END` boundary appeared without an active `BEGIN` boundary.
  UnmatchedEnd,
  /// An `END` boundary label did not match the active block label.
  MismatchedEnd(&'a str),
  /// The Base64 body could not be decoded.
  InvalidBase64,
  /// A PEM block decoded to an empty payload.
  EmptyPayload,
  /// The input ended before an active block was closed.
  Unterminated,
}

#[cfg(feature = "alloc")]
impl fmt::Display for PemDecodeError<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::UnexpectedLabel(label) => write!(f, "unexpected PEM label {label}"),
      Self::NestedBegin => f.write_str("nested BEGIN block in PEM"),
      Self::UnmatchedEnd => f.write_str("unmatched END block in PEM"),
      Self::MismatchedEnd(label) => write!(f, "mismatched PEM END label {label}"),
      Self::InvalidBase64 => f.write_str("invalid base64 in PEM"),
      Self::EmptyPayload => f.write_str("empty PEM payload"),
      Self::Unterminated => f.write_str("unterminated PEM block"),
    }
  }
}

/// Iterator yielding base64 body slices for all PEM blocks matching `label`.
#[derive(Debug, Clone)]
pub struct PemBlockIter<'a> {
  rem: &'a str,
  label: &'a str,
}

impl<'a> PemBlockIter<'a> {
  /// Scans `pem` for blocks delimited by `-----BEGIN {label}-----` and `-----END {label}-----`.
  #[inline]
  #[must_use]
  pub const fn new(pem: &'a str, label: &'a str) -> Self {
    Self { rem: pem, label }
  }
}

impl<'a> Iterator for PemBlockIter<'a> {
  type Item = &'a str;

  fn next(&mut self) -> Option<Self::Item> {
    let mut body_start: Option<usize> = None;
    let mut offset = 0_usize;
    let src = self.rem;
    for raw_line in src.split('\n') {
      let line_end = offset + raw_line.len();
      let next_offset = if line_end < src.len() {
        line_end + 1
      } else {
        line_end
      };
      let trimmed = raw_line.trim();
      if body_start.is_none() {
        if is_boundary(trimmed, PEM_BEGIN_PREFIX, self.label) {
          body_start = Some(next_offset);
        }
      } else if is_boundary(trimmed, PEM_END_PREFIX, self.label) {
        let start = body_start?;
        let body = src.get(start..offset)?;
        self.rem = src.get(next_offset..).unwrap_or("");
        return Some(body);
      }
      offset = next_offset;
    }
    self.rem = "";
    None
  }
}

/// Returns the raw base64 body of the first PEM block matching `label`.
#[must_use]
pub fn pem_block_body<'a>(pem: &'a str, label: &'a str) -> Option<&'a str> {
  PemBlockIter::new(pem, label).next()
}

/// Decodes the first PEM block matching `label` into DER bytes.
#[cfg(feature = "alloc")]
#[must_use]
pub fn decode_pem_block(pem: &str, label: &str) -> Option<Vec<u8>> {
  let body = pem_block_body(pem, label)?;
  let der = byte_b64::decode_ascii_ws(body.as_bytes()).ok()?;
  if der.is_empty() { None } else { Some(der) }
}

/// Decodes all `CERTIFICATE` PEM blocks into DER byte vectors.
#[cfg(feature = "alloc")]
#[must_use]
pub fn decode_pem_certs(pem: &str) -> Option<Vec<Vec<u8>>> {
  let mut certs = Vec::new();
  for body in PemBlockIter::new(pem, "CERTIFICATE") {
    let der = byte_b64::decode_ascii_ws(body.as_bytes()).ok()?;
    if der.is_empty() {
      return None;
    }
    certs.push(der);
  }
  if certs.is_empty() { None } else { Some(certs) }
}

/// Decodes all PEM blocks whose labels are allowed by `options` into DER bytes.
///
/// Unlike [`PemBlockIter`], this validates every `BEGIN`/`END` boundary in the
/// input: unmatched or mismatched boundaries, disallowed labels, invalid Base64
/// payloads, and unterminated blocks are rejected. When
/// [`PemDecodeOptions::reject_nested`] is set, an inner `BEGIN` before the active
/// block is closed is also rejected; otherwise it restarts the active block.
#[cfg(feature = "alloc")]
pub fn decode_pem_blocks<'a, 'o>(
  pem: &'a str,
  options: PemDecodeOptions<'o>,
) -> Result<Vec<Vec<u8>>, PemDecodeError<'a>> {
  let mut blocks = Vec::new();
  let mut active_label: Option<&str> = None;
  let mut b64_buf = String::new();
  for raw_line in pem.lines() {
    let line = raw_line.trim();
    if line.is_empty() {
      continue;
    }
    if let Some(rest) = line.strip_prefix(PEM_BEGIN_PREFIX)
      && let Some(label) = rest.strip_suffix(PEM_SUFFIX)
    {
      if active_label.is_some() {
        if options.reject_nested {
          return Err(PemDecodeError::NestedBegin);
        }
        b64_buf.clear();
      }
      if !options.allowed_labels.contains(&label) {
        return Err(PemDecodeError::UnexpectedLabel(label));
      }
      active_label = Some(label);
      continue;
    }
    if let Some(rest) = line.strip_prefix(PEM_END_PREFIX)
      && let Some(label) = rest.strip_suffix(PEM_SUFFIX)
    {
      let Some(expected) = active_label.take() else {
        return Err(PemDecodeError::UnmatchedEnd);
      };
      if expected != label {
        return Err(PemDecodeError::MismatchedEnd(label));
      }
      let der =
        byte_b64::decode_ascii_ws(b64_buf.as_bytes()).map_err(|_| PemDecodeError::InvalidBase64)?;
      if der.is_empty() {
        return Err(PemDecodeError::EmptyPayload);
      }
      blocks.push(der);
      b64_buf.clear();
      continue;
    }
    if active_label.is_some() {
      b64_buf.push_str(line);
    }
  }
  if active_label.is_some() {
    return Err(PemDecodeError::Unterminated);
  }
  Ok(blocks)
}

/// Extracts `(not_before_ms, not_after_ms)` from the first `CERTIFICATE` PEM block.
#[cfg(feature = "alloc")]
#[must_use]
pub fn extract_pem_validity_ms(cert_pem: &str) -> Option<(u64, u64)> {
  let der = decode_pem_block(cert_pem, "CERTIFICATE")?;
  parse_validity_ms(&der)
}

/// Computes the SHA-256 fingerprint of the first `CERTIFICATE` PEM block.
#[cfg(feature = "alloc")]
#[must_use]
pub fn extract_pem_leaf_sha256(cert_pem: &str) -> Option<[u8; 32]> {
  let der = decode_pem_block(cert_pem, "CERTIFICATE")?;
  Some(cert_sha256(&der))
}

#[inline]
fn is_boundary(line: &str, prefix: &str, label: &str) -> bool {
  let Some(rest) = line.strip_prefix(prefix) else {
    return false;
  };
  let Some(mid) = rest.strip_suffix(PEM_SUFFIX) else {
    return false;
  };
  mid == label
}
