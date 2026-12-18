//! Pure confirmation and UTC calendar rules for published usage snapshots.

use jiff::{Timestamp, tz::TimeZone};

use crate::error::{Error, Result};

/// Milliseconds in one UTC day.
const DAY_MS: u64 = 86_400_000;

/// One database confirmation manifest as seen by a reader.
#[derive(Clone, Copy, Debug)]
pub struct ManifestView<'a> {
  /// Database display name.
  pub name: &'a str,
  /// Confirmed cutoff in UTC milliseconds.
  pub as_of_ms: Option<u64>,
  /// Sorted user IDs participating in this confirmed reading.
  pub user_li: &'a [u64],
}

/// One user detail snapshot as seen by a reader.
#[derive(Clone, Copy, Debug)]
pub struct DetailView {
  /// Detail cutoff in UTC milliseconds.
  pub as_of_ms: Option<u64>,
}

/// Result of checking one requested usage view against its manifest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum View {
  /// No manifest exists for the requested resource.
  Missing,
  /// The database is registered but its first snapshot is not confirmed.
  Pending,
  /// Confirmed view carrying the manifest cutoff in milliseconds.
  Confirmed(u64),
  /// Detail exists but conflicts with the confirmed manifest.
  Conflict,
  /// Manifest itself violates confirmation invariants.
  Invalid,
}

fn manifest_ok(manifest: &ManifestView<'_>) -> bool {
  if manifest.name.is_empty() || manifest.user_li.windows(2).any(|pair| pair[0] >= pair[1]) {
    return false;
  }
  match manifest.as_of_ms {
    None => manifest.user_li.is_empty(),
    Some(0) => false,
    Some(_) => !manifest.user_li.is_empty(),
  }
}

/// Whether a user participates in a confirmed manifest.
#[must_use]
pub fn user_listed(manifest: &ManifestView<'_>, user: u64) -> bool {
  manifest.user_li.binary_search(&user).is_ok()
}

/// Resolves a whole-database view from its manifest.
#[must_use]
pub fn resolve_total(manifest: Option<ManifestView<'_>>) -> View {
  let Some(manifest) = manifest else {
    return View::Missing;
  };
  if !manifest_ok(&manifest) {
    return View::Invalid;
  }
  match manifest.as_of_ms {
    None => View::Pending,
    Some(as_of) => View::Confirmed(as_of),
  }
}

/// Resolves one user view against the manifest watermark.
#[must_use]
pub fn resolve_user(
  manifest: Option<ManifestView<'_>>,
  user: u64,
  detail: Option<DetailView>,
) -> View {
  let Some(manifest) = manifest else {
    return View::Missing;
  };
  if !manifest_ok(&manifest) {
    return View::Invalid;
  }
  let Some(watermark) = manifest.as_of_ms else {
    return View::Pending;
  };
  if !user_listed(&manifest, user) {
    return View::Missing;
  }
  let Some(detail) = detail else {
    return View::Conflict;
  };
  let Some(detail_as_of) = detail.as_of_ms else {
    return View::Conflict;
  };
  if detail_as_of == 0 || detail_as_of > watermark {
    return View::Conflict;
  }
  View::Confirmed(watermark)
}

/// UTC `YYYYMM` of one non-negative day count since 1970-01-01.
#[must_use]
pub fn utc_month_of_days(days: i64) -> Option<u32> {
  let z = days.checked_add(719_468)?;
  let era = z.div_euclid(146_097);
  let doe = z - era * 146_097;
  let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
  let year = yoe + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let month = mp + if mp < 10 { 3 } else { -9 };
  let year = year + i64::from(month <= 2);
  if !(1..=9999).contains(&year) {
    return None;
  }
  u32::try_from(year * 100 + month).ok()
}

/// Whether `as_of_ms` belongs to `month`, allowing the exclusive closing midnight.
#[must_use]
pub fn as_of_month_matches(as_of_ms: u64, month: u32) -> bool {
  if as_of_ms == 0 {
    return false;
  }
  let Some(days) = i64::try_from(as_of_ms / DAY_MS).ok() else {
    return false;
  };
  let same_day = utc_month_of_days(days) == Some(month);
  let boundary = as_of_ms.is_multiple_of(DAY_MS)
    && days
      .checked_sub(1)
      .and_then(utc_month_of_days)
      .is_some_and(|previous| previous == month);
  same_day || boundary
}

/// Whether `as_of_ms` is the exact closing midnight of `month`.
#[must_use]
pub fn closes_month(as_of_ms: u64, month: u32) -> Option<bool> {
  if as_of_ms == 0 {
    return None;
  }
  let days = i64::try_from(as_of_ms / DAY_MS).ok()?;
  let is_closing = as_of_ms.is_multiple_of(DAY_MS)
    && utc_month_of_days(days) != Some(month)
    && days
      .checked_sub(1)
      .and_then(utc_month_of_days)
      .is_some_and(|previous| previous == month);
  Some(is_closing)
}

/// Resolves `(month, begin_hour)` for a cumulative snapshot ending at `end_hour`.
pub fn scope_through_hour(end_hour: u64) -> Result<(u32, u64)> {
  let last = end_hour.checked_sub(1).ok_or(Error::Snapshot)?;
  let sec =
    i64::try_from(last.checked_mul(3600).ok_or(Error::Snapshot)?).map_err(|_| Error::Snapshot)?;
  let dt = TimeZone::UTC.to_datetime(Timestamp::from_second(sec).map_err(|_| Error::Snapshot)?);
  let month = u32::try_from(i32::from(dt.year()) * 100 + i32::from(dt.month()))
    .map_err(|_| Error::Snapshot)?;
  let offset = (dt.day() - 1) as u64 * 24 + dt.hour() as u64;
  Ok((month, last - offset))
}
