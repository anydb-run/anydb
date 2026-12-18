//! Shared identity and row routing for CPU and storage accounting.
use anydb_base::{DatabaseId, EngineKind, OrgId, OrgScope, UsageSlice, UserId};
use anydb_tuple::{ID_LEN, KeyBuf, PREFIX_LEN};

use crate::{
  Error, Result, UsageRow, UsageTarget,
  key::{
    SYS_USAGE_CPU_HOURLY, SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY, prefix_with,
    record_table_id,
  },
};

pub(crate) const TAIL_LEN: usize = 4 * ID_LEN + 1;
pub(crate) type Window = (UsageOwner, u64);

/// Stable database identity. Unattributed work has its own row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct UsageOwner {
  pub org_id: OrgId,
  pub engine: EngineKind,
  pub db_id: DatabaseId,
  pub user_id: Option<UserId>,
}

impl UsageOwner {
  pub(crate) fn from_slice(slice: &UsageSlice, user_id: Option<UserId>) -> Option<Self> {
    if slice.is_internal() {
      return None;
    }
    let owner = Self {
      org_id: OrgId::new(slice.org_id),
      engine: slice.engine()?,
      db_id: DatabaseId::new(slice.db_id),
      user_id,
    };
    owner.validate().ok()?;
    Some(owner)
  }

  pub(crate) fn validate(self) -> Result<()> {
    if !OrgScope::from_raw(self.org_id.get()).is_ok_and(|scope| !scope.is_system())
      || (self.engine != EngineKind::Valkey && self.db_id.get() == 0)
      || self.user_id.is_some_and(|id| id.get() == 0)
    {
      return Err(Error::InvalidUsage);
    }
    Ok(())
  }

  fn key(self, table: i64, first: u64, second: u64) -> KeyBuf {
    let mut key = prefix_with(table, TAIL_LEN);
    key.extend_from_slice(&self.org_id.get().to_be_bytes());
    key.push(self.engine as u8);
    key.extend_from_slice(&self.db_id.get().to_be_bytes());
    key.extend_from_slice(&first.to_be_bytes());
    key.extend_from_slice(&second.to_be_bytes());
    key
  }

  // Storage carries a balance forward for each holder.
  pub(crate) fn storage_key(self, hour: u64) -> KeyBuf {
    self.key(
      SYS_USAGE_STORAGE_HOURLY,
      self.user_id.map_or(0, UserId::get),
      hour,
    )
  }

  /// Explicit storage gap evidence of one holder and UTC hour.
  pub(crate) fn storage_gap_key(self, hour: u64) -> KeyBuf {
    self.key(
      SYS_USAGE_STORAGE_GAP,
      self.user_id.map_or(0, UserId::get),
      hour,
    )
  }

  // One contiguous read covers every executor in a database and time range.
  pub(crate) fn cpu_key(self, hour: u64) -> KeyBuf {
    self.key(
      SYS_USAGE_CPU_HOURLY,
      hour,
      self.user_id.map_or(0, UserId::get),
    )
  }
}

pub(crate) fn validate_row(row: &UsageRow, table: i64) -> Result<()> {
  let UsageTarget::Engine(engine) = row.target else {
    return Err(Error::CorruptValue);
  };
  if record_table_id(&row.key) != Some(table)
    || row.key.len() != PREFIX_LEN + TAIL_LEN
    || row.key[PREFIX_LEN + ID_LEN] != engine as u8
  {
    return Err(Error::CorruptValue);
  }
  Ok(())
}

pub(crate) fn append(
  batch_li: &mut Vec<(UsageTarget, Vec<UsageRow>)>,
  owner: UsageOwner,
  key: KeyBuf,
  value: &[u8],
) {
  let target = UsageTarget::Engine(owner.engine);
  let row = UsageRow {
    target,
    key,
    value: KeyBuf::from_slice(value),
  };
  if let Some((_, row_li)) = batch_li.iter_mut().find(|(id, _)| *id == target) {
    row_li.push(row);
  } else {
    batch_li.push((target, vec![row]));
  }
}

pub(crate) fn usage_hour(row: &UsageRow, table: i64) -> Result<u64> {
  let offset = PREFIX_LEN + TAIL_LEN
    - if table == SYS_USAGE_CPU_HOURLY {
      2 * ID_LEN
    } else {
      ID_LEN
    };
  let bytes = row
    .key
    .get(offset..offset + ID_LEN)
    .ok_or(Error::CorruptValue)?;
  Ok(u64::from_be_bytes(
    bytes.try_into().map_err(|_| Error::CorruptValue)?,
  ))
}
