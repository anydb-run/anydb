//! Certificate expiry extraction backed by `x509_lite`.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use x509_lite::parse_not_after_secs;

/// Reads `notAfter` from one DER certificate.
///
/// Returns `None` when the certificate is truncated, uses an unsupported time
/// encoding, or carries an out-of-range calendar time.
pub(crate) fn parse_not_after(cert_der: &[u8]) -> Option<SystemTime> {
  let stamp = parse_not_after_secs(cert_der)?;
  let span = Duration::from_secs(stamp.unsigned_abs());
  if stamp >= 0 {
    UNIX_EPOCH.checked_add(span)
  } else {
    UNIX_EPOCH.checked_sub(span)
  }
}
