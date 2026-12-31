//! Fixed-width database, user and organization materialized summaries.

use anydb_base::OrgId;

use crate::{
  Error, Result,
  key::{month_end_hour, month_of_hour, month_start_hour, next_month},
};

/// Fixed encoded width of one database summary value.
pub const DB_SUMMARY_VALUE_LEN: usize = 56;
/// Fixed encoded width of one user space summary (`month = 0`).
pub const USER_SPACE_VALUE_LEN: usize = 48;
/// Fixed encoded width of one user monthly summary (`month != 0`).
pub const USER_MONTH_VALUE_LEN: usize = MONTH_SUMMARY_VALUE_LEN;
/// Fixed encoded width of one organization space summary (`month = 0`).
pub const ORG_SPACE_VALUE_LEN: usize = 56;
/// Fixed encoded width of one organization monthly summary (`month != 0`).
pub const ORG_MONTH_VALUE_LEN: usize = MONTH_SUMMARY_VALUE_LEN;
/// Shared monthly value width used by user and organization summaries.
pub const MONTH_SUMMARY_VALUE_LEN: usize = 64;

fn encode_u64<const N: usize>(values: &[u64]) -> [u8; N] {
  let mut out = [0_u8; N];
  for (idx, value) in values.iter().enumerate() {
    let start = idx * 8;
    if start + 8 <= N {
      out[start..start + 8].copy_from_slice(&value.to_le_bytes());
    }
  }
  out
}

fn decode_u64(value: &[u8], idx: usize) -> Result<u64> {
  let start = idx * 8;
  let raw: [u8; 8] = value
    .get(start..start + 8)
    .ok_or(Error::CorruptValue)?
    .try_into()
    .map_err(|_| Error::CorruptValue)?;
  Ok(u64::from_le_bytes(raw))
}

/// Adds one signed metadata count delta to a non-negative counter.
pub fn apply_signed_count(current: u64, delta: i64) -> Result<u64> {
  let next = i128::from(current) + i128::from(delta);
  if next < 0 || next > i128::from(u64::MAX) {
    return Err(Error::CorruptValue);
  }
  u64::try_from(next).map_err(|_| Error::CorruptValue)
}

/// Sentinel marking an active (non-tombstone) database summary.
const NEVER_RETIRED: u64 = u64::MAX;

/// Folded materialized summary of one database.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DbSummary {
  /// Session user owning storage space of this database.
  pub owner_user_id: u64,
  /// Exclusive hour through which ledger rows were folded in.
  pub as_of_hour: u64,
  /// Current logical business data bytes.
  pub data_byte: u64,
  /// Current logical database metadata bytes.
  pub meta_byte: u64,
  /// Current logical table count.
  pub table_cnt: u64,
  /// Current logical object count.
  pub obj_cnt: u64,
  /// Hour at which this database was retired, if it is now a tombstone.
  pub retired_at_hour: Option<u64>,
}

impl DbSummary {
  /// Encodes the summary as 56 fixed little-endian bytes.
  #[inline]
  #[must_use]
  pub fn encode(self) -> [u8; DB_SUMMARY_VALUE_LEN] {
    encode_u64(&[
      self.owner_user_id,
      self.as_of_hour,
      self.data_byte,
      self.meta_byte,
      self.table_cnt,
      self.obj_cnt,
      self.retired_at_hour.unwrap_or(NEVER_RETIRED),
    ])
  }

  /// Decodes one 56-byte database summary.
  ///
  /// # Errors
  ///
  /// Returns [`Error::CorruptValue`] on a width mismatch.
  #[inline]
  pub fn decode(value: &[u8]) -> Result<Self> {
    if value.len() != DB_SUMMARY_VALUE_LEN {
      return Err(Error::CorruptValue);
    }
    let retired = decode_u64(value, 6)?;
    Ok(Self {
      owner_user_id: decode_u64(value, 0)?,
      as_of_hour: decode_u64(value, 1)?,
      data_byte: decode_u64(value, 2)?,
      meta_byte: decode_u64(value, 3)?,
      table_cnt: decode_u64(value, 4)?,
      obj_cnt: decode_u64(value, 5)?,
      retired_at_hour: (retired != NEVER_RETIRED).then_some(retired),
    })
  }

  /// Current total logical bytes owned by the database owner.
  #[inline]
  #[must_use]
  pub const fn total_byte(self) -> u64 {
    self.data_byte.saturating_add(self.meta_byte)
  }

  /// Whether this summary is a retired database tombstone.
  #[inline]
  #[must_use]
  pub const fn is_retired(self) -> bool {
    self.retired_at_hour.is_some()
  }
}

/// Real-time space stock of one user (`month = 0`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UserSpaceSummary {
  /// Exclusive hour through which the stock was updated.
  pub as_of_hour: u64,
  /// Number of databases owned by this user.
  pub db_cnt: u64,
  /// Number of tables owned by this user.
  pub table_cnt: u64,
  /// Number of objects owned by this user.
  pub obj_cnt: u64,
  /// Logical business data bytes owned by this user.
  pub data_byte: u64,
  /// Logical metadata bytes owned by this user.
  pub meta_byte: u64,
}

impl UserSpaceSummary {
  /// Encodes the stock as 48 fixed little-endian bytes.
  #[inline]
  #[must_use]
  pub fn encode(self) -> [u8; USER_SPACE_VALUE_LEN] {
    encode_u64(&[
      self.as_of_hour,
      self.db_cnt,
      self.table_cnt,
      self.obj_cnt,
      self.data_byte,
      self.meta_byte,
    ])
  }

  /// Decodes one 48-byte user space summary.
  ///
  /// # Errors
  ///
  /// Returns [`Error::CorruptValue`] on a width mismatch.
  #[inline]
  pub fn decode(value: &[u8]) -> Result<Self> {
    if value.len() != USER_SPACE_VALUE_LEN {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      as_of_hour: decode_u64(value, 0)?,
      db_cnt: decode_u64(value, 1)?,
      table_cnt: decode_u64(value, 2)?,
      obj_cnt: decode_u64(value, 3)?,
      data_byte: decode_u64(value, 4)?,
      meta_byte: decode_u64(value, 5)?,
    })
  }

  /// Current total logical bytes owned by this user.
  #[inline]
  #[must_use]
  pub const fn total_byte(self) -> u64 {
    self.data_byte.saturating_add(self.meta_byte)
  }
}

/// Real-time space stock of one organization (`month = 0`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OrgSpaceSummary {
  /// Exclusive hour through which the stock was updated.
  pub as_of_hour: u64,
  /// Number of databases in this organization.
  pub db_cnt: u64,
  /// Number of tables in this organization.
  pub table_cnt: u64,
  /// Number of objects in this organization.
  pub obj_cnt: u64,
  /// Logical business data bytes of all databases.
  pub data_byte: u64,
  /// Logical database metadata bytes of all databases.
  pub meta_byte: u64,
  /// Organization-level directory metadata bytes (`db_id = 0`).
  pub org_meta_byte: u64,
}

impl OrgSpaceSummary {
  /// Encodes the stock as 56 fixed little-endian bytes.
  #[inline]
  #[must_use]
  pub fn encode(self) -> [u8; ORG_SPACE_VALUE_LEN] {
    encode_u64(&[
      self.as_of_hour,
      self.db_cnt,
      self.table_cnt,
      self.obj_cnt,
      self.data_byte,
      self.meta_byte,
      self.org_meta_byte,
    ])
  }

  /// Decodes one 56-byte organization space summary.
  ///
  /// # Errors
  ///
  /// Returns [`Error::CorruptValue`] on a width mismatch.
  #[inline]
  pub fn decode(value: &[u8]) -> Result<Self> {
    if value.len() != ORG_SPACE_VALUE_LEN {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      as_of_hour: decode_u64(value, 0)?,
      db_cnt: decode_u64(value, 1)?,
      table_cnt: decode_u64(value, 2)?,
      obj_cnt: decode_u64(value, 3)?,
      data_byte: decode_u64(value, 4)?,
      meta_byte: decode_u64(value, 5)?,
      org_meta_byte: decode_u64(value, 6)?,
    })
  }

  /// Current total logical bytes of this organization.
  #[inline]
  #[must_use]
  pub const fn total_byte(self) -> u64 {
    self
      .data_byte
      .saturating_add(self.meta_byte)
      .saturating_add(self.org_meta_byte)
  }
}

/// Aggregated real-time space summary across multiple engine keyspaces.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MultiEngineSpaceSummary {
  /// Logical business data bytes across all engines.
  pub data_byte: u64,
  /// Logical database metadata bytes across all engines.
  pub meta_byte: u64,
  /// Organization-level directory metadata bytes across all engines.
  pub org_meta_byte: u64,
  /// Number of databases across all engines.
  pub db_cnt: u64,
  /// Number of tables across all engines.
  pub table_cnt: u64,
  /// Number of objects across all engines.
  pub obj_cnt: u64,
}

impl MultiEngineSpaceSummary {
  /// Current total logical bytes across all engines.
  #[inline]
  #[must_use]
  pub const fn total_byte(self) -> u64 {
    self
      .data_byte
      .saturating_add(self.meta_byte)
      .saturating_add(self.org_meta_byte)
  }

  /// Adds one engine organization space summary into the aggregate.
  pub fn add_org_space(&mut self, space: OrgSpaceSummary) {
    self.data_byte = self.data_byte.saturating_add(space.data_byte);
    self.meta_byte = self.meta_byte.saturating_add(space.meta_byte);
    self.org_meta_byte = self.org_meta_byte.saturating_add(space.org_meta_byte);
    self.db_cnt = self.db_cnt.saturating_add(space.db_cnt);
    self.table_cnt = self.table_cnt.saturating_add(space.table_cnt);
    self.obj_cnt = self.obj_cnt.saturating_add(space.obj_cnt);
  }
}

/// Shared-pool hard byte limit evaluated for one tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TenantQuotaPolicy {
  /// Tenant whose subtree usage is evaluated against the shared pool.
  pub tenant_id: OrgId,
  /// Hard byte limit; `0` disables enforcement.
  pub hard_byte_limit: u64,
}

/// Result of one tenant quota evaluation and gate write-back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuotaGateStatus {
  /// Tenant whose quota was evaluated.
  pub tenant_id: OrgId,
  /// Current total bytes observed across all evaluated engines.
  pub total_bytes: u64,
  /// Hard byte limit of the policy; `0` means unlimited.
  pub hard_byte_limit: u64,
  /// Whether usage reached or exceeded the configured hard limit.
  pub exceeded: bool,
  /// Whether the control-plane `quota_exceeded` gate row was updated.
  pub gate_updated: bool,
}

/// Monthly traffic counters and lazily accrued byte-hour integral.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MonthSummary {
  /// Exclusive hour through which the byte-hour integral is settled.
  pub settled_until_hour: u64,
  /// Committed user rows read in this month.
  pub read_row_cnt: u64,
  /// Committed user rows written in this month.
  pub write_row_cnt: u64,
  /// Logical bytes read in this month.
  pub read_byte: u64,
  /// Logical bytes written in this month.
  pub write_byte: u64,
  /// Lua execution CPU time in nanoseconds.
  pub lua_cpu_ns: u64,
  /// Settled logical byte-hours in this month.
  pub settled_byte_hour: u128,
}

impl MonthSummary {
  /// Encodes the month summary as 64 fixed little-endian bytes.
  #[inline]
  #[must_use]
  pub fn encode(self) -> [u8; MONTH_SUMMARY_VALUE_LEN] {
    let mut out = [0_u8; MONTH_SUMMARY_VALUE_LEN];
    let field_li = [
      self.settled_until_hour,
      self.read_row_cnt,
      self.write_row_cnt,
      self.read_byte,
      self.write_byte,
      self.lua_cpu_ns,
    ];
    for (idx, value) in field_li.iter().enumerate() {
      let start = idx * 8;
      out[start..start + 8].copy_from_slice(&value.to_le_bytes());
    }
    out[48..64].copy_from_slice(&self.settled_byte_hour.to_le_bytes());
    out
  }

  /// Decodes one 64-byte monthly summary.
  ///
  /// # Errors
  ///
  /// Returns [`Error::CorruptValue`] on a width mismatch.
  #[inline]
  pub fn decode(value: &[u8]) -> Result<Self> {
    if value.len() != MONTH_SUMMARY_VALUE_LEN {
      return Err(Error::CorruptValue);
    }
    let integral = u128::from_le_bytes(value[48..64].try_into().map_err(|_| Error::CorruptValue)?);
    Ok(Self {
      settled_until_hour: decode_u64(value, 0)?,
      read_row_cnt: decode_u64(value, 1)?,
      write_row_cnt: decode_u64(value, 2)?,
      read_byte: decode_u64(value, 3)?,
      write_byte: decode_u64(value, 4)?,
      lua_cpu_ns: decode_u64(value, 5)?,
      settled_byte_hour: integral,
    })
  }

  /// Settles idle hours up to `until_hour` at a constant `total_byte`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::CorruptValue`] on integral overflow.
  pub fn accrue_until(&mut self, total_byte: u64, until_hour: u64) -> Result<()> {
    if until_hour <= self.settled_until_hour {
      return Ok(());
    }
    let span = u128::from(until_hour - self.settled_until_hour);
    let add = u128::from(total_byte)
      .checked_mul(span)
      .ok_or(Error::CorruptValue)?;
    self.settled_byte_hour = self
      .settled_byte_hour
      .checked_add(add)
      .ok_or(Error::CorruptValue)?;
    self.settled_until_hour = until_hour;
    Ok(())
  }

  /// Settles hour `hour` from `total_before` to `total_after`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::CorruptValue`] on integral overflow.
  pub fn settle_hour(&mut self, total_before: u64, total_after: u64, hour: u64) -> Result<()> {
    self.accrue_until(total_before, hour)?;
    if self.settled_until_hour > hour {
      return Ok(());
    }
    self.settled_byte_hour = self
      .settled_byte_hour
      .checked_add(u128::from(total_after))
      .ok_or(Error::CorruptValue)?;
    self.settled_until_hour = hour.saturating_add(1);
    Ok(())
  }
}

/// Returns every calendar month from `from_hour` through `to_hour`, inclusive.
///
/// A zero `from_hour` starts at the target month because no stock history
/// exists before the first summary update.
#[must_use]
pub fn month_chain(from_hour: u64, to_hour: u64) -> Vec<u32> {
  let end = month_of_hour(to_hour);
  let start = if from_hour == 0 {
    end
  } else {
    month_of_hour(from_hour).min(end)
  };
  let mut out = Vec::new();
  let mut month = start;
  loop {
    out.push(month);
    if month == end {
      break;
    }
    let next = next_month(month);
    if next <= month {
      break;
    }
    month = next;
  }
  out
}

/// Seals one idle month at `old_total` up to `until_hour`.
///
/// Existing settled hours are preserved and the accrual is clipped to the
/// month's own calendar range.
///
/// # Errors
///
/// Returns [`Error::CorruptValue`] on integral overflow.
pub fn settle_idle_month(
  existing: Option<MonthSummary>,
  month: u32,
  floor_hour: u64,
  until_hour: u64,
  old_total: u64,
) -> Result<MonthSummary> {
  let month_start = month_start_hour(month);
  let month_end = month_end_hour(month);
  let floor = floor_hour.max(month_start);
  let until = until_hour.min(month_end);
  let mut summary = existing.unwrap_or(MonthSummary {
    settled_until_hour: floor,
    ..MonthSummary::default()
  });
  if summary.settled_until_hour < floor {
    summary.settled_until_hour = floor;
  }
  summary.accrue_until(old_total, until)?;
  Ok(summary)
}
