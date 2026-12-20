//! Sparse occupancy deltas. A change at t contributes until the end of its
//! UTC hour. Both components are additive across node/epoch rows.
use anydb_base::{KeyBound, KeyRange, TimeoutBudget, UserId};
use anydb_catalog::{ZONE_USAGE_BEGIN, ZONE_USAGE_END};
use anydb_kv::KvClient;
use anydb_tuple::{ID_LEN, KeyBuf, PREFIX_LEN};
use hio_sync::AbortToken;
use ihash::{HashMap, HashSet};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::I128,
};

use crate::{
  Error, HOUR_MS, Result, TiKvUsageStore, UsagePeriod, UsageRow, UsageTarget,
  cancel::{cold_fut, race},
  key::{SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY, prefix_with},
  owner::{TAIL_LEN, UsageOwner, Window, append, usage_hour_from_key, validate_row},
  rollup::DEFAULT_USAGE_CAP,
  tikv::Snapshot,
};

mod batch;
mod gap;
pub use batch::StorageBatch;
use gap::decode_gap;
pub use gap::{StorageGap, StorageGapKind, StorageOpening, StorageReport, StorageState};

#[repr(C)]
#[derive(Clone, Copy, Default, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct Change {
  net: I128,
  weighted: I128,
}

impl Change {
  fn decode(value: &[u8]) -> Result<Self> {
    Self::read_from_bytes(value).map_err(|_| Error::CorruptValue)
  }

  fn add(self, net: i128, weighted: i128) -> Result<Self> {
    Ok(Self {
      net: I128::new(self.net.get().checked_add(net).ok_or(Error::CorruptValue)?),
      weighted: I128::new(
        self
          .weighted
          .get()
          .checked_add(weighted)
          .ok_or(Error::CorruptValue)?,
      ),
    })
  }

  fn is_zero(self) -> bool {
    self.net.get() == 0 && self.weighted.get() == 0
  }
}

pub(crate) fn validate_value(value: &[u8]) -> Result<()> {
  Change::decode(value).map(|_| ())
}

/// Confirmed opening storage balance checkpoint per holder and UTC hour.
pub const SYS_USAGE_STORAGE_CHECKPOINT: i64 = 201;
/// Exclusive end of every reserved usage system table id.
pub const SYS_USAGE_TABLE_END: i64 = SYS_USAGE_STORAGE_CHECKPOINT + 1;
const _: () = assert!(
  SYS_USAGE_STORAGE_CHECKPOINT >= ZONE_USAGE_BEGIN && SYS_USAGE_STORAGE_CHECKPOINT < ZONE_USAGE_END
);
const _: () = assert!(SYS_USAGE_TABLE_END <= ZONE_USAGE_END);
const _: () = assert!(SYS_USAGE_STORAGE_GAP < SYS_USAGE_STORAGE_CHECKPOINT);
/// Encoded owner prefix width inside a storage ledger key: org, engine, db, user.
const OWNER_BYTES_LEN: usize = TAIL_LEN - ID_LEN;
/// Encoded holder prefix width without the user: org, engine, db.
const HOLDER_PREFIX_LEN: usize = OWNER_BYTES_LEN - ID_LEN;
const HOLDER_OFFSET: usize = PREFIX_LEN + TAIL_LEN - 2 * ID_LEN;

fn owner_bytes_of(owner: UsageOwner) -> [u8; OWNER_BYTES_LEN] {
  let mut out = [0_u8; OWNER_BYTES_LEN];
  out[..ID_LEN].copy_from_slice(&owner.org_id.get().to_be_bytes());
  out[ID_LEN] = owner.engine as u8;
  out[ID_LEN + 1..ID_LEN + 1 + ID_LEN].copy_from_slice(&owner.db_id.get().to_be_bytes());
  out[ID_LEN + 1 + ID_LEN..].copy_from_slice(&owner.user_id.map_or(0, UserId::get).to_be_bytes());
  out
}

pub(crate) fn row_owner_bytes(key: &[u8]) -> Result<&[u8]> {
  key
    .get(PREFIX_LEN..PREFIX_LEN + OWNER_BYTES_LEN)
    .ok_or(Error::CorruptValue)
}

/// Half-open key range of every ledger row belonging to one org.
pub(crate) fn ledger_org_range(table: i64, org_id: u64) -> KeyRange {
  let mut prefix = prefix_with(table, ID_LEN);
  prefix.extend_from_slice(&org_id.to_be_bytes());
  KeyRange::prefix_range(&prefix)
}

fn owner_hour_key(table: i64, owner_bytes: &[u8], hour: u64) -> Result<KeyBuf> {
  if owner_bytes.len() != OWNER_BYTES_LEN {
    return Err(Error::CorruptValue);
  }
  let mut key = prefix_with(table, TAIL_LEN);
  key.extend_from_slice(owner_bytes);
  key.extend_from_slice(&hour.to_be_bytes());
  Ok(key)
}

fn checkpoint_key(owner_bytes: &[u8], hour: u64) -> Result<KeyBuf> {
  owner_hour_key(SYS_USAGE_STORAGE_CHECKPOINT, owner_bytes, hour)
}

fn checkpoint_range(owner_bytes: &[u8], begin_hour: u64, end_hour: u64) -> Result<KeyRange> {
  Ok(KeyRange::with_bound(
    KeyBound::Included(owner_hour_key(SYS_USAGE_STORAGE_CHECKPOINT, owner_bytes, begin_hour)?.to_vec()),
    KeyBound::Excluded(owner_hour_key(SYS_USAGE_STORAGE_CHECKPOINT, owner_bytes, end_hour)?.to_vec()),
  ))
}

fn decode_checkpoint(value: &[u8]) -> Result<u64> {
  Ok(u64::from_be_bytes(
    value.try_into().map_err(|_| Error::CorruptValue)?,
  ))
}

enum PendingCheckpoint {
  Active {
    owner: KeyBuf,
    base_hour: u64,
    opening: u64,
    delta: i128,
  },
  Done,
}

/// Billing holder and encoded logical bytes of one object state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageObject {
  /// Billing holder for the encoded bytes.
  pub owner: UsageOwner,
  /// Encoded logical bytes attributed to the holder.
  pub byte: u64,
}

/// One committed transition of a logical object's holder and encoded size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageTransition {
  /// Effective time of the committed transition in Unix milliseconds.
  pub at_ms: u64,
  /// Holder and size before the transition.
  pub before: Option<StorageObject>,
  /// Holder and size after the transition.
  pub after: Option<StorageObject>,
}

impl StorageTransition {
  fn validate(self) -> Result<()> {
    if self.at_ms == u64::MAX {
      return Err(Error::InvalidUsage);
    }
    if let Some(object) = self.before {
      object.owner.validate()?;
    }
    if let Some(object) = self.after {
      object.owner.validate()?;
    }
    Ok(())
  }

  fn deltas(self) -> impl Iterator<Item = (UsageOwner, i128)> {
    let (first, second) = match (self.before, self.after) {
      (None, None) => (None, None),
      (Some(before), None) => (Some((before.owner, -i128::from(before.byte))), None),
      (None, Some(after)) => (Some((after.owner, i128::from(after.byte))), None),
      (Some(before), Some(after)) if before.owner == after.owner => (
        Some((
          before.owner,
          i128::from(after.byte) - i128::from(before.byte),
        )),
        None,
      ),
      (Some(before), Some(after)) => (
        Some((before.owner, -i128::from(before.byte))),
        Some((after.owner, i128::from(after.byte))),
      ),
    };
    [first, second].into_iter().flatten()
  }
}

/// Uncommitted storage transitions of one transaction.
#[derive(Default)]
pub struct StorageTxn {
  transition_li: Vec<StorageTransition>,
}

impl StorageTxn {
  /// Stages one transition whose transaction has not committed yet.
  ///
  /// # Errors
  /// Rejects invalid holders and an impossible timestamp.
  pub fn record(&mut self, transition: StorageTransition) -> Result<()> {
    transition.validate()?;
    self.transition_li.push(transition);
    Ok(())
  }

  /// Applies every staged transition atomically to `batch`.
  ///
  /// # Errors
  /// Rejects the whole transaction when any transition is invalid or overflows.
  pub fn commit(self, batch: &mut StorageBatch) -> Result<()> {
    batch.record_all(&self.transition_li)
  }
}

/// A complete range of UTC hours to read from one snapshot.
#[derive(Clone, Copy, Debug)]
pub struct StoragePeriod {
  pub begin_hour: u64,
  pub end_hour: u64,
  pub confirmed_until_hour: u64,
}

/// Closing balance and exact occupancy integral, before billing unit conversion.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageUsage {
  pub closing_byte: u64,
  pub byte_ms: u128,
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Read only change rows, aggregating all node/epoch rows per hour.
  ///
  /// # Errors
  /// Rejects unconfirmed intervals, impossible balances and malformed rows.
  pub async fn storage_usage(
    &self,
    owner: UsageOwner,
    period: StoragePeriod,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<StorageUsage> {
    owner.validate()?;
    let StoragePeriod {
      begin_hour,
      end_hour,
      confirmed_until_hour,
    } = period;
    if begin_hour > end_hour || end_hour > confirmed_until_hour || end_hour > u64::MAX / HOUR_MS {
      return Err(Error::InvalidUsage);
    }
    cold_fut(|| {
      race(budget, abort, async {
        let snapshot = self
          .snapshot(UsageTarget::Engine(owner.engine), budget, abort)
          .await?;
        if !snapshot
          .gap_li_from_checkpoint(owner, begin_hour, end_hour)
          .await?
          .is_empty()
        {
          return Err(Error::InvalidUsage);
        }
        let opening_byte = snapshot.opening_byte(owner, begin_hour).await?;
        snapshot
          .read_storage(owner, begin_hour, end_hour, opening_byte)
          .await
      })
    })
    .await?
  }

  /// Persist confirmed opening balance checkpoints for every holder in `org_id`.
  pub(crate) async fn checkpoint_storage(
    &self,
    target: UsageTarget,
    org_id: u64,
    cutoff_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    if cutoff_hour == 0 {
      return Ok(());
    }
    let range = ledger_org_range(SYS_USAGE_STORAGE_HOURLY, org_id);
    cold_fut(|| {
      race(budget, abort, async {
        let snapshot = self.snapshot(target, budget, abort).await?;
        let Some((mut cursor, _)) = range.try_to_kv_bounds() else {
          return Ok(());
        };
        let mut seen: Option<KeyBuf> = None;
        let mut pending: Option<PendingCheckpoint> = None;
        loop {
          let (row_li, more) = snapshot.scan_page_from(&range, &mut cursor).await?;
          if row_li.is_empty() {
            break;
          }
          for row in row_li {
            validate_row(&row, SYS_USAGE_STORAGE_HOURLY)?;
            let owner = row_owner_bytes(&row.key)?;
            if seen.as_ref().is_none_or(|prev| prev.as_slice() != owner) {
              if let Some(finish) = pending.take() {
                self
                  .finish_checkpoint(target, finish, cutoff_hour, budget, abort)
                  .await?;
              }
              seen = Some(KeyBuf::from_slice(owner));
            }
            let hour = row_hour(&row, SYS_USAGE_STORAGE_HOURLY)?;
            if hour >= cutoff_hour {
              continue;
            }
            if pending.is_none() {
              let latest = snapshot
                .latest_checkpoint_from(owner, cutoff_hour.saturating_add(1))
                .await?;
              pending = Some(match latest {
                Some((cp_hour, _)) if cp_hour == cutoff_hour => PendingCheckpoint::Done,
                Some((cp_hour, opening)) => PendingCheckpoint::Active {
                  owner: KeyBuf::from_slice(owner),
                  base_hour: cp_hour,
                  opening,
                  delta: 0,
                },
                None => PendingCheckpoint::Active {
                  owner: KeyBuf::from_slice(owner),
                  base_hour: 0,
                  opening: 0,
                  delta: 0,
                },
              });
            }
            if let Some(PendingCheckpoint::Active {
              base_hour, delta, ..
            }) = pending.as_mut()
              && hour >= *base_hour
            {
              let change = Change::decode(&row.value)?;
              *delta = delta
                .checked_add(change.net.get())
                .ok_or(Error::CorruptValue)?;
            }
          }
          if !more {
            break;
          }
        }
        if let Some(finish) = pending.take() {
          self
            .finish_checkpoint(target, finish, cutoff_hour, budget, abort)
            .await?;
        }
        Ok(())
      })
    })
    .await?
  }

  async fn finish_checkpoint(
    &self,
    target: UsageTarget,
    pending: PendingCheckpoint,
    cutoff_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    let PendingCheckpoint::Active {
      owner,
      opening,
      delta,
      ..
    } = pending
    else {
      return Ok(());
    };
    if delta == 0 {
      return Ok(());
    }
    let byte = i128::from(opening)
      .checked_add(delta)
      .ok_or(Error::CorruptValue)?;
    let byte = u64::try_from(byte).map_err(|_| Error::CorruptValue)?;
    let key = checkpoint_key(owner.as_slice(), cutoff_hour)?;
    self
      .put_absent(target, key.as_slice(), &byte.to_be_bytes(), budget, abort)
      .await?;
    Ok(())
  }

  /// Read all executors and holders using a single MVCC timestamp.
  ///
  /// # Errors
  /// Rejects missing coverage, inconsistent counters and failed reads.
  pub async fn database_usage(
    &self,
    period: UsagePeriod,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<HashMap<Option<UserId>, Share>> {
    let owner = period.owner()?;
    let target = UsageTarget::Engine(owner.engine);
    cold_fut(|| {
      race(budget, abort, async {
        let snapshot = self.snapshot(target, budget, abort).await?;
        snapshot.read_usage(period, owner).await
      })
    })
    .await?
  }

  /// Read database usage through `[begin_hour, end_hour)` guarded by the
  /// snapshot's wall-clock settleable hour.
  ///
  /// # Errors
  /// Rejects incomplete hours and invalid data.
  pub async fn confirmed_usage(
    &self,
    owner: UsageOwner,
    begin_hour: u64,
    end_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<HashMap<Option<UserId>, Share>> {
    owner.validate()?;
    if owner.user_id.is_some() {
      return Err(Error::InvalidUsage);
    }
    cold_fut(|| {
      race(budget, abort, async {
        let snapshot = self
          .snapshot(UsageTarget::Engine(owner.engine), budget, abort)
          .await?;
        let period = UsagePeriod {
          org_id: owner.org_id,
          engine: owner.engine,
          db_id: owner.db_id,
          begin_hour,
          end_hour,
          confirmed_until_hour: snapshot.confirmed_hour(),
        };
        period.owner()?;
        snapshot.read_usage(period, owner).await
      })
    })
    .await?
  }
}

impl<B: KvClient> Snapshot<'_, B> {
  async fn latest_checkpoint_from(
    &self,
    owner_bytes: &[u8],
    end_hour: u64,
  ) -> Result<Option<(u64, u64)>> {
    if end_hour == 0 {
      return Ok(None);
    }
    let range = checkpoint_range(owner_bytes, 0, end_hour)?;
    let Some(row) = self.scan_reverse_one(&range).await? else {
      return Ok(None);
    };
    validate_row(&row, SYS_USAGE_STORAGE_CHECKPOINT)?;
    let hour = row_hour(&row, SYS_USAGE_STORAGE_CHECKPOINT)?;
    let opening = decode_checkpoint(&row.value)?;
    Ok(Some((hour, opening)))
  }

  pub(crate) async fn latest_checkpoint(
    &self,
    owner: UsageOwner,
    end_hour: u64,
  ) -> Result<Option<(u64, u64)>> {
    self
      .latest_checkpoint_from(&owner_bytes_of(owner), end_hour)
      .await
  }

  /// Distinct holders present in one storage ledger table under `owner`.
  async fn holder_user_li(&self, table: i64, owner: UsageOwner) -> Result<Vec<Option<UserId>>> {
    let bytes = owner_bytes_of(owner);
    let mut prefix = prefix_with(table, HOLDER_PREFIX_LEN);
    prefix.extend_from_slice(&bytes[..HOLDER_PREFIX_LEN]);
    let db_range = KeyRange::prefix_range(&prefix);
    let Some((db_begin, db_end)) = db_range.try_to_kv_bounds() else {
      return Ok(Vec::new());
    };
    let mut next_begin = db_begin;
    let mut user_li = Vec::new();
    loop {
      let seek_range = KeyRange::with_bound(
        KeyBound::Included(next_begin.clone()),
        if db_end.is_empty() {
          KeyBound::Unbounded
        } else {
          KeyBound::Excluded(db_end.clone())
        },
      );
      let Some(row) = self.scan_forward_one(&seek_range).await? else {
        break;
      };
      let raw = u64::from_be_bytes(
        row
          .key
          .get(HOLDER_OFFSET..HOLDER_OFFSET + ID_LEN)
          .ok_or(Error::CorruptValue)?
          .try_into()
          .map_err(|_| Error::CorruptValue)?,
      );
      user_li.push((raw != 0).then_some(UserId::new(raw)));
      if raw == u64::MAX {
        break;
      }
      let next_owner = UsageOwner {
        user_id: Some(UserId::new(raw + 1)),
        ..owner
      };
      let next_bytes = owner_bytes_of(next_owner);
      let mut next = prefix_with(table, OWNER_BYTES_LEN);
      next.extend_from_slice(&next_bytes);
      next_begin = next.to_vec();
    }
    Ok(user_li)
  }

  async fn read_usage(
    &self,
    period: UsagePeriod,
    owner: UsageOwner,
  ) -> Result<HashMap<Option<UserId>, Share>> {
    let mut share = HashMap::<Option<UserId>, Share>::default();
    self
      .scan_cpu(period, owner, |user, ns| {
        let entry = share.entry(user).or_default();
        entry.cpu_ns = entry.cpu_ns.checked_add(ns).ok_or(Error::CorruptValue)?;
        Ok(())
      })
      .await?;
    let mut gap_user = HashSet::<Option<UserId>>::default();
    for user in self.holder_user_li(SYS_USAGE_STORAGE_GAP, owner).await? {
      let user_owner = UsageOwner {
        user_id: user,
        ..owner
      };
      let cp_hour = self
        .latest_checkpoint(user_owner, period.begin_hour.saturating_add(1))
        .await?
        .map_or(0, |(hour, _)| hour);
      let gap_range = KeyRange::with_bound(
        KeyBound::Included(user_owner.storage_gap_key(cp_hour).to_vec()),
        KeyBound::Excluded(user_owner.storage_gap_key(period.end_hour).to_vec()),
      );
      self
        .scan(&gap_range, |row| {
          validate_row(&row, SYS_USAGE_STORAGE_GAP)?;
          decode_gap(&row.value)?;
          gap_user.insert(user);
          Ok(())
        })
        .await?;
    }
    let mut storage_user = HashSet::<Option<UserId>>::default();
    for table in [SYS_USAGE_STORAGE_HOURLY, SYS_USAGE_STORAGE_CHECKPOINT] {
      storage_user.extend(self.holder_user_li(table, owner).await?);
    }
    for user in storage_user {
      let user_owner = UsageOwner {
        user_id: user,
        ..owner
      };
      let opening = self.opening_byte(user_owner, period.begin_hour).await?;
      let storage = self
        .read_storage(user_owner, period.begin_hour, period.end_hour, opening)
        .await?;
      if storage != StorageUsage::default() {
        share.entry(user).or_default().storage = storage;
      }
    }
    for user in gap_user {
      let entry = share.entry(user).or_default();
      entry.storage_state = entry.storage_state.merge(StorageState::Missing);
    }
    Ok(share)
  }
}

/// Exact cumulative counters for one user, or the unassigned bucket.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Share {
  pub cpu_ns: u128,
  pub storage: StorageUsage,
  pub storage_state: StorageState,
}

fn row_hour(row: &UsageRow, table: i64) -> Result<u64> {
  usage_hour_from_key(&row.key, table)
}

struct Balance {
  cursor: u64,
  byte: u64,
  byte_ms: u128,
}

impl Balance {
  fn new(begin_hour: u64, byte: u64) -> Self {
    Self {
      cursor: begin_hour,
      byte,
      byte_ms: 0,
    }
  }

  fn apply(&mut self, hour: u64, change: Change) -> Result<()> {
    if hour >= self.cursor {
      let occupancy = (u128::from(self.byte) * u128::from(HOUR_MS))
        .checked_add_signed(change.weighted.get())
        .ok_or(Error::CorruptValue)?;
      if occupancy > u128::from(u64::MAX) * u128::from(HOUR_MS) {
        return Err(Error::CorruptValue);
      }
      self.byte_ms +=
        u128::from(self.byte) * u128::from((hour - self.cursor) * HOUR_MS) + occupancy;
      self.cursor = hour + 1;
    }
    self.byte = u64::try_from(
      i128::from(self.byte)
        .checked_add(change.net.get())
        .ok_or(Error::CorruptValue)?,
    )
    .map_err(|_| Error::CorruptValue)?;
    Ok(())
  }

  fn finish(self, end_hour: u64) -> Result<StorageUsage> {
    let gap = end_hour
      .checked_sub(self.cursor)
      .ok_or(Error::CorruptValue)?;
    Ok(StorageUsage {
      closing_byte: self.byte,
      byte_ms: self.byte_ms + u128::from(self.byte) * u128::from(gap * HOUR_MS),
    })
  }
}
