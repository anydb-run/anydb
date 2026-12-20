//! Shared identity and row routing for CPU and storage accounting.
use anydb_base::{DatabaseId, EngineKind, OrgId, OrgScope, UsageSlice, UserId};
use anydb_tuple::{ID_LEN, KeyBuf, PREFIX_LEN};

use crate::{
  Error, Result, UsageRow, UsageTarget,
  key::{
    SYS_USAGE_CPU_HOURLY, SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY, prefix_with,
    record_table_id,
  },
  storage::SYS_USAGE_STORAGE_CHECKPOINT,
};

/// Width of `(org, engine, db, slot1, slot2)` without writer segment.
pub(crate) const TAIL_LEN: usize = 4 * ID_LEN + 1;
/// Width of `(node_id, boot_epoch)` appended to blind-overwrite ledger keys.
pub(crate) const WRITER_TAIL_LEN: usize = 2 * ID_LEN;
/// Full tail width of node-exclusive CPU and storage hourly rows.
pub(crate) const LEDGER_TAIL_LEN: usize = TAIL_LEN + WRITER_TAIL_LEN;
/// Byte offset of `user_id` inside a CPU hourly row key.
pub(crate) const CPU_USER_OFFSET: usize = PREFIX_LEN + TAIL_LEN - ID_LEN;
/// Byte offset of `hour` inside a CPU hourly row key.
pub(crate) const CPU_HOUR_OFFSET: usize = PREFIX_LEN + TAIL_LEN - 2 * ID_LEN;
/// Byte offset of `hour` inside storage hourly, gap and checkpoint keys.
pub(crate) const STORAGE_HOUR_OFFSET: usize = PREFIX_LEN + TAIL_LEN - ID_LEN;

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

  fn base_key(self, table: i64, first: u64, second: u64, extra: usize) -> KeyBuf {
    let mut key = prefix_with(table, TAIL_LEN + extra);
    key.extend_from_slice(&self.org_id.get().to_be_bytes());
    key.push(self.engine as u8);
    key.extend_from_slice(&self.db_id.get().to_be_bytes());
    key.extend_from_slice(&first.to_be_bytes());
    key.extend_from_slice(&second.to_be_bytes());
    key
  }

  /// Node-exclusive blind-overwrite storage hourly key.
  ///
  /// Layout: `prefix || org || engine || db || user || hour || node_id || boot_epoch` (60 bytes).
  pub(crate) fn storage_key(self, hour: u64, node_id: u64, boot_epoch: u64) -> KeyBuf {
    let mut key = self.base_key(
      SYS_USAGE_STORAGE_HOURLY,
      self.user_id.map_or(0, UserId::get),
      hour,
      WRITER_TAIL_LEN,
    );
    key.extend_from_slice(&node_id.to_be_bytes());
    key.extend_from_slice(&boot_epoch.to_be_bytes());
    key
  }

  /// Range boundary prefix covering all `(node_id, boot_epoch)` rows of one holder and hour.
  pub(crate) fn storage_hour_prefix(self, hour: u64) -> KeyBuf {
    self.base_key(
      SYS_USAGE_STORAGE_HOURLY,
      self.user_id.map_or(0, UserId::get),
      hour,
      0,
    )
  }

  /// Explicit storage gap evidence key of one holder and UTC hour.
  pub(crate) fn storage_gap_key(self, hour: u64) -> KeyBuf {
    self.base_key(
      SYS_USAGE_STORAGE_GAP,
      self.user_id.map_or(0, UserId::get),
      hour,
      0,
    )
  }

  /// Node-exclusive blind-overwrite CPU hourly key.
  ///
  /// Layout: `prefix || org || engine || db || hour || user || node_id || boot_epoch` (60 bytes).
  pub(crate) fn cpu_key(self, hour: u64, node_id: u64, boot_epoch: u64) -> KeyBuf {
    let mut key = self.base_key(
      SYS_USAGE_CPU_HOURLY,
      hour,
      self.user_id.map_or(0, UserId::get),
      WRITER_TAIL_LEN,
    );
    key.extend_from_slice(&node_id.to_be_bytes());
    key.extend_from_slice(&boot_epoch.to_be_bytes());
    key
  }

  /// Range boundary prefix covering all `(user, node_id, boot_epoch)` rows of one db and hour.
  pub(crate) fn cpu_hour_prefix(self, hour: u64) -> KeyBuf {
    let mut key = prefix_with(SYS_USAGE_CPU_HOURLY, 3 * ID_LEN + 1);
    key.extend_from_slice(&self.org_id.get().to_be_bytes());
    key.push(self.engine as u8);
    key.extend_from_slice(&self.db_id.get().to_be_bytes());
    key.extend_from_slice(&hour.to_be_bytes());
    key
  }
}

pub(crate) fn expected_key_len(table: i64) -> usize {
  match table {
    SYS_USAGE_CPU_HOURLY | SYS_USAGE_STORAGE_HOURLY => PREFIX_LEN + LEDGER_TAIL_LEN,
    SYS_USAGE_STORAGE_GAP | SYS_USAGE_STORAGE_CHECKPOINT => PREFIX_LEN + TAIL_LEN,
    _ => PREFIX_LEN + TAIL_LEN,
  }
}

pub(crate) fn validate_row(row: &UsageRow, table: i64) -> Result<()> {
  let UsageTarget::Engine(engine) = row.target else {
    return Err(Error::CorruptValue);
  };
  if record_table_id(&row.key) != Some(table)
    || row.key.len() != expected_key_len(table)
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

pub(crate) fn usage_hour_from_key(key: &[u8], table: i64) -> Result<u64> {
  if key.len() != expected_key_len(table) {
    return Err(Error::CorruptValue);
  }
  let offset = if table == SYS_USAGE_CPU_HOURLY {
    CPU_HOUR_OFFSET
  } else {
    STORAGE_HOUR_OFFSET
  };
  let bytes = key
    .get(offset..offset + ID_LEN)
    .ok_or(Error::CorruptValue)?;
  Ok(u64::from_be_bytes(
    bytes.try_into().map_err(|_| Error::CorruptValue)?,
  ))
}

pub(crate) fn usage_hour(row: &UsageRow, table: i64) -> Result<u64> {
  usage_hour_from_key(&row.key, table)
}
