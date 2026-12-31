//! Minimal zero-copy ASN.1 DER reader for X.509 `SubjectPublicKeyInfo` extraction.

use x509_lite::{DerCursor, TAG_BIT_STRING, TAG_INTEGER, TAG_SEQUENCE, TAG_VERSION};

/// Extracts the full `SubjectPublicKeyInfo` DER TLV slice from an X.509 certificate.
///
/// Validates the outer `Certificate` sequence (`tbsCertificate`, `signatureAlgorithm`
/// `SEQUENCE`, non-empty `signatureValue` `BIT STRING`, and no trailing bytes), the
/// required `TBSCertificate` prefix tags (`version` `[0]` wrapping `INTEGER` when
/// present, `serialNumber` `INTEGER`, and `signature`/`issuer`/`validity`/`subject`
/// `SEQUENCE`s), and canonical DER lengths.
///
/// Returns `None` if `cert_der` is truncated, malformed, or fails any tag or framing
/// check.
#[must_use]
pub fn extract_spki_der(cert_der: &[u8]) -> Option<&[u8]> {
  let mut outer = DerCursor::new(cert_der);
  let (tag, cert_seq) = outer.tlv()?;
  if tag != TAG_SEQUENCE || !outer.is_empty() {
    return None;
  }

  let mut cert = DerCursor::new(cert_seq);
  let (tbs_tag, tbs) = cert.tlv()?;
  if tbs_tag != TAG_SEQUENCE {
    return None;
  }
  let (sig_alg_tag, _) = cert.tlv()?;
  if sig_alg_tag != TAG_SEQUENCE {
    return None;
  }
  let (sig_val_tag, sig_val) = cert.tlv()?;
  if sig_val_tag != TAG_BIT_STRING || sig_val.is_empty() || !cert.is_empty() {
    return None;
  }

  let mut reader = DerCursor::new(tbs);
  let (first_tag, first_val) = reader.tlv()?;
  if first_tag == TAG_VERSION {
    let mut ver = DerCursor::new(first_val);
    let (ver_tag, ver_val) = ver.tlv()?;
    if ver_tag != TAG_INTEGER || ver_val.is_empty() || !ver.is_empty() {
      return None;
    }
    let (ser_tag, ser_val) = reader.tlv()?;
    if ser_tag != TAG_INTEGER || ser_val.is_empty() {
      return None;
    }
  } else if first_tag != TAG_INTEGER || first_val.is_empty() {
    return None;
  }

  for _ in 0..4 {
    let (field_tag, _) = reader.tlv()?;
    if field_tag != TAG_SEQUENCE {
      return None;
    }
  }

  let (spki_tag, spki_tlv) = reader.tlv_with_header()?;
  (spki_tag == TAG_SEQUENCE).then_some(spki_tlv)
}
