//! X.509 DER certificate validity, Subject Alternative Name, and SHA-256 fingerprint helpers.

#[cfg(feature = "alloc")]
use alloc::{string::String, vec::Vec};
use core::str;

use crate::{
  der::{
    DerCursor, TAG_BOOLEAN, TAG_EXTENSIONS, TAG_INTEGER, TAG_OCTET_STRING, TAG_OID, TAG_SEQUENCE,
    TAG_VERSION,
  },
  time::{parse_x509_time_ms, parse_x509_time_secs},
};

/// DER OID bytes for `id-ce-subjectAltName` (`2.5.29.17`).
const OID_SUBJECT_ALT_NAME: &[u8] = &[0x55, 0x1d, 0x11];
/// Implicit `[2] IA5String` tag for `GeneralName.dNSName`.
const TAG_GN_DNS: u8 = 0x82;
/// Implicit `[7] OCTET STRING` tag for `GeneralName.iPAddress`.
const TAG_GN_IP: u8 = 0x87;

/// Decoded Subject Alternative Name entry borrowed from DER bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SanEntry<'a> {
  /// `dNSName` entry (`[2] IA5String`).
  Dns(&'a str),
  /// `iPAddress` entry (`[7] OCTET STRING`, 4 or 16 bytes).
  Ip(&'a [u8]),
}

/// Parses `(not_before_secs, not_after_secs)` from a DER-encoded X.509 certificate.
#[must_use]
pub fn parse_validity_secs(cert_der: &[u8]) -> Option<(i64, i64)> {
  let mut tbs = tbs_cursor(cert_der)?;
  skip_to_validity(&mut tbs)?;
  let (tag, validity) = tbs.tlv()?;
  if tag != TAG_SEQUENCE {
    return None;
  }
  let mut validity = DerCursor::new(validity);
  let (nb_tag, nb_raw) = validity.tlv()?;
  let (na_tag, na_raw) = validity.tlv()?;
  if !validity.is_empty() {
    return None;
  }
  let not_before = parse_x509_time_secs(nb_tag, nb_raw)?;
  let not_after = parse_x509_time_secs(na_tag, na_raw)?;
  Some((not_before, not_after))
}

/// Parses `(not_before_ms, not_after_ms)` from a DER-encoded X.509 certificate.
#[must_use]
pub fn parse_validity_ms(cert_der: &[u8]) -> Option<(u64, u64)> {
  let mut tbs = tbs_cursor(cert_der)?;
  skip_to_validity(&mut tbs)?;
  let (tag, validity) = tbs.tlv()?;
  if tag != TAG_SEQUENCE {
    return None;
  }
  let mut validity = DerCursor::new(validity);
  let (nb_tag, nb_raw) = validity.tlv()?;
  let (na_tag, na_raw) = validity.tlv()?;
  if !validity.is_empty() {
    return None;
  }
  let not_before = parse_x509_time_ms(nb_tag, nb_raw)?;
  let not_after = parse_x509_time_ms(na_tag, na_raw)?;
  Some((not_before, not_after))
}

/// Parses `notAfter` in Unix epoch seconds from a DER-encoded X.509 certificate.
#[must_use]
pub fn parse_not_after_secs(cert_der: &[u8]) -> Option<i64> {
  parse_validity_secs(cert_der).map(|(_, not_after)| not_after)
}

/// Parses `notAfter` in Unix epoch milliseconds from a DER-encoded X.509 certificate.
#[must_use]
pub fn parse_not_after_ms(cert_der: &[u8]) -> Option<u64> {
  parse_validity_ms(cert_der).map(|(_, not_after)| not_after)
}

/// Walks the `SubjectAlternativeName` extension of `cert_der` without heap allocation.
///
/// Returns `None` when `cert_der` is truncated or structurally invalid, and
/// `Some(())` when parsed cleanly (including when no SAN extension is present).
pub fn visit_san<'a>(cert_der: &'a [u8], mut on_entry: impl FnMut(SanEntry<'a>)) -> Option<()> {
  let mut tbs = tbs_cursor(cert_der)?;
  skip_to_validity(&mut tbs)?;
  let (val_tag, _) = tbs.tlv()?; // validity
  if val_tag != TAG_SEQUENCE {
    return None;
  }
  let (subj_tag, _) = tbs.tlv()?; // subject
  if subj_tag != TAG_SEQUENCE {
    return None;
  }
  let (spki_tag, _) = tbs.tlv()?; // subjectPublicKeyInfo
  if spki_tag != TAG_SEQUENCE {
    return None;
  }

  while !tbs.is_empty() {
    let (tag, body) = tbs.tlv()?;
    match tag {
      // Optional issuerUniqueID [1] and subjectUniqueID [2].
      0x81 | 0xa1 | 0x82 | 0xa2 => {}
      TAG_EXTENSIONS => {
        let mut wrap = DerCursor::new(body);
        let (seq_tag, ext_seq_bytes) = wrap.tlv()?;
        if seq_tag != TAG_SEQUENCE || !wrap.is_empty() {
          return None;
        }
        let mut ext_seq = DerCursor::new(ext_seq_bytes);
        while !ext_seq.is_empty() {
          let (ext_tag, ext_body) = ext_seq.tlv()?;
          if ext_tag != TAG_SEQUENCE {
            return None;
          }
          let mut ext = DerCursor::new(ext_body);
          let (oid_tag, oid) = ext.tlv()?;
          if oid_tag != TAG_OID {
            return None;
          }
          let (next_tag, next_val) = ext.tlv()?;
          let extn_val = if next_tag == TAG_BOOLEAN {
            let (val_tag, val_bytes) = ext.tlv()?;
            if val_tag != TAG_OCTET_STRING {
              return None;
            }
            val_bytes
          } else if next_tag == TAG_OCTET_STRING {
            next_val
          } else {
            return None;
          };
          if !ext.is_empty() {
            return None;
          }
          if oid == OID_SUBJECT_ALT_NAME {
            let mut gns_wrap = DerCursor::new(extn_val);
            let (gn_seq_tag, gn_seq_bytes) = gns_wrap.tlv()?;
            if gn_seq_tag != TAG_SEQUENCE || !gns_wrap.is_empty() {
              return None;
            }
            let mut gns = DerCursor::new(gn_seq_bytes);
            while !gns.is_empty() {
              let (gn_tag, gn_val) = gns.tlv()?;
              match gn_tag {
                TAG_GN_DNS => {
                  let dns = str::from_utf8(gn_val).ok()?;
                  on_entry(SanEntry::Dns(dns));
                }
                TAG_GN_IP => on_entry(SanEntry::Ip(gn_val)),
                _ => {}
              }
            }
          }
        }
      }
      _ => return None,
    }
  }
  Some(())
}

/// Extracts all `dNSName` entries from the `SubjectAlternativeName` extension.
#[cfg(feature = "alloc")]
#[must_use]
pub fn extract_san_dns(cert_der: &[u8]) -> Option<Vec<String>> {
  let mut out = Vec::new();
  visit_san(cert_der, |entry| {
    if let SanEntry::Dns(name) = entry {
      out.push(String::from(name));
    }
  })?;
  Some(out)
}

/// Computes the SHA-256 fingerprint of a DER-encoded certificate.
#[must_use]
pub fn cert_sha256(cert_der: &[u8]) -> [u8; 32] {
  crypto_base::sha256(cert_der)
}

fn tbs_cursor(cert_der: &[u8]) -> Option<DerCursor<'_>> {
  let mut outer = DerCursor::new(cert_der);
  let (tag, cert_body) = outer.tlv()?;
  if tag != TAG_SEQUENCE || !outer.is_empty() {
    return None;
  }
  let mut body = DerCursor::new(cert_body);
  let (tbs_tag, tbs) = body.tlv()?;
  if tbs_tag != TAG_SEQUENCE {
    return None;
  }
  Some(DerCursor::new(tbs))
}

fn skip_to_validity(tbs: &mut DerCursor<'_>) -> Option<()> {
  let (tag, _) = tbs.tlv()?;
  if tag == TAG_VERSION {
    let (sn_tag, _) = tbs.tlv()?;
    if sn_tag != TAG_INTEGER {
      return None;
    }
  } else if tag != TAG_INTEGER {
    return None;
  }
  let (sig_tag, _) = tbs.tlv()?;
  if sig_tag != TAG_SEQUENCE {
    return None;
  }
  let (iss_tag, _) = tbs.tlv()?;
  if iss_tag != TAG_SEQUENCE {
    return None;
  }
  Some(())
}
