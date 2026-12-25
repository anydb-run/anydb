//! Shared verified-domain resolution helpers.

use anydb_mail_core::normalize_domain;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;

use crate::{MailPlane, error::Result};

/// Resolves one verified domain name to its owning tenant and domain id.
pub async fn lookup_global_domain<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  domain_norm: &str,
) -> Result<Option<(TenantId, u64)>> {
  Ok(plane.find_domain_global(domain_norm).await?)
}

/// Splits and normalizes an email address into `(local_norm, domain_norm)`.
pub fn split_mailbox(addr: &str) -> Result<Option<(String, String)>> {
  let trimmed = addr.trim();
  let Some((local, domain)) = trimmed.rsplit_once('@') else {
    return Ok(None);
  };
  let local_norm = local.trim().to_ascii_lowercase();
  if local_norm.is_empty() || local_norm.len() > 64 {
    return Ok(None);
  }
  let Ok(domain_norm) = normalize_domain(domain) else {
    return Ok(None);
  };
  Ok(Some((local_norm, domain_norm)))
}

/// Strips CR, LF and NUL octets from a header value to prevent header injection.
#[must_use]
pub fn sanitize_header_value(raw: &str) -> String {
  raw
    .chars()
    .filter(|&ch| !matches!(ch, '\r' | '\n' | '\0'))
    .collect()
}

/// Formats a millisecond Unix timestamp as an RFC 5322 UTC `Date` string.
#[must_use]
pub fn format_rfc2822_utc(now_ms: u64) -> String {
  const WEEKDAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
  const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
  ];

  let secs = now_ms / 1_000;
  let day_secs = secs % 86_400;
  let hour = day_secs / 3_600;
  let min = (day_secs % 3_600) / 60;
  let sec = day_secs % 60;

  let days_since_epoch = i64::try_from(secs / 86_400).unwrap_or(0);
  let wday = WEEKDAYS[usize::try_from(days_since_epoch.rem_euclid(7)).unwrap_or(0)];

  // Howard Hinnant civil-from-days algorithm in pure integer arithmetic.
  let z = days_since_epoch + 719_468;
  let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
  let doe = z - era * 146_097;
  let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
  let y = yoe + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let day = doy - (153 * mp + 2) / 5 + 1;
  let month_idx = if mp < 10 { mp + 3 } else { mp - 9 };
  let year = y + i64::from(month_idx <= 2);
  let mon = MONTHS[usize::try_from(month_idx - 1).unwrap_or(0)];

  format!("{wday}, {day:02} {mon} {year:04} {hour:02}:{min:02}:{sec:02} +0000")
}
