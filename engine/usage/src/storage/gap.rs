//! Durable storage gap evidence and read-only opening progress.

use anydb_base::{KeyBound, KeyRange, TimeoutBudget};
use anydb_kv::KvClient;
use anydb_tuple::KeyBuf;
use hio_sync::AbortToken;

use super::{Balance, Change, StorageUsage, row_hour};
use crate::{
  Error, HOUR_MS, Result, TiKvUsageStore, UsageOwner, UsageRow, UsageTarget,
  cancel::{cold_fut, race},
  key::{SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY},
  owner::validate_row,
  store::UsageStore,
  tikv::Snapshot,
};

/// Reason an hour's storage accounting is explicitly incomplete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageGapKind {
  /// A local committed storage change was rejected before persistence.
  Rejected,
  /// Replaying or sealing a storage batch could not be applied.
  Replay,
}

impl StorageGapKind {
  pub(super) const fn bit(self) -> u8 {
    match self {
      Self::Rejected => 1,
      Self::Replay => 2,
    }
  }
}

/// Contiguous missing UTC hours with one explicit gap reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageGap {
  pub begin_hour: u64,
  pub end_hour: u64,
  pub kind: StorageGapKind,
}

/// Whole-period completeness of one storage reading.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StorageState {
  /// Every hour is covered by trusted progress and has no explicit gap.
  #[default]
  Confirmed,
  /// Trusted progress covers the range, but explicit gap evidence remains.
  Missing,
  /// The range extends past trusted confirmed progress.
  Unconfirmed,
}

impl StorageState {
  /// Combines two holder states, keeping the least complete state.
  #[must_use]
  pub fn merge(self, other: Self) -> Self {
    match (self, other) {
      (Self::Missing, _) | (_, Self::Missing) => Self::Missing,
      (Self::Unconfirmed, _) | (_, Self::Unconfirmed) => Self::Unconfirmed,
      _ => Self::Confirmed,
    }
  }
}

const GAP_BITS: u8 = 3;

pub(super) fn decode_gap(value: &[u8]) -> Result<u8> {
  let [bits] = value else {
    return Err(Error::CorruptValue);
  };
  if *bits == 0 || *bits & !GAP_BITS != 0 {
    return Err(Error::CorruptValue);
  }
  Ok(*bits)
}

pub(crate) fn validate_gap_value(value: &[u8]) -> Result<()> {
  decode_gap(value).map(|_| ())
}

pub(crate) fn merge_gap(row: &UsageRow, existing: Option<&[u8]>) -> Result<KeyBuf> {
  validate_row(row, SYS_USAGE_STORAGE_GAP)?;
  let bits = decode_gap(&row.value)?;
  let base = existing.map(decode_gap).transpose()?.unwrap_or(0);
  let merged = base | bits;
  if existing.map(|value| value.first().copied()) == Some(Some(merged)) {
    return Ok(KeyBuf::new());
  }
  Ok(KeyBuf::from_slice(&[merged]))
}

/// Trusted persistent opening state read from one snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageOpening {
  pub opening_byte: u64,
  pub confirmed_until_hour: u64,
}

/// Read-only storage reading with explicit completeness evidence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageReport {
  pub usage: StorageUsage,
  pub opening_byte: u64,
  pub confirmed_until_hour: u64,
  /// Unresolved gaps up to the exclusive end hour, including earlier hours
  /// that affect the opening balance.
  pub gap_li: Vec<StorageGap>,
}

impl StorageReport {
  /// Classifies the requested range without padding missing hours.
  #[must_use]
  pub fn state(&self, end_hour: u64) -> StorageState {
    if !self.gap_li.is_empty() {
      return StorageState::Missing;
    }
    if end_hour > self.confirmed_until_hour {
      return StorageState::Unconfirmed;
    }
    StorageState::Confirmed
  }

  /// Whether explicit gap evidence remains for this reading.
  #[must_use]
  pub fn is_missing(&self) -> bool {
    !self.gap_li.is_empty()
  }

  /// Whether the requested end extends past trusted progress.
  #[must_use]
  pub fn is_unconfirmed(&self, end_hour: u64) -> bool {
    end_hour > self.confirmed_until_hour
  }
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Read trusted persistent opening capacity and confirmed time for a range.
  /// Uses one snapshot and never writes or recomputes from wall time.
  ///
  /// # Errors
  /// Rejects invalid identities, overflow and failed reads.
  pub async fn storage_opening(
    &self,
    owner: UsageOwner,
    begin_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<StorageOpening> {
    owner.validate()?;
    if begin_hour > u64::MAX / HOUR_MS {
      return Err(Error::InvalidUsage);
    }
    cold_fut(|| {
      race(budget, abort, async {
        let snapshot = self
          .snapshot(UsageTarget::Engine(owner.engine), budget, abort)
          .await?;
        let opening_byte = snapshot.opening_byte(owner, begin_hour).await?;
        let confirmed_until_hour = snapshot.confirmed_hour_opt().await?.unwrap_or(0);
        Ok(StorageOpening {
          opening_byte,
          confirmed_until_hour,
        })
      })
    })
    .await?
  }

  /// Read a complete storage report from one snapshot. Missing and
  /// unconfirmed intervals stay explicit instead of turning into zero usage.
  ///
  /// # Errors
  /// Rejects invalid identities, malformed rows, overflow and failed reads.
  pub async fn storage_report(
    &self,
    owner: UsageOwner,
    begin_hour: u64,
    end_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<StorageReport> {
    owner.validate()?;
    if begin_hour > end_hour || end_hour > u64::MAX / HOUR_MS {
      return Err(Error::InvalidUsage);
    }
    cold_fut(|| {
      race(budget, abort, async {
        let snapshot = self
          .snapshot(UsageTarget::Engine(owner.engine), budget, abort)
          .await?;
        let opening_byte = snapshot.opening_byte(owner, begin_hour).await?;
        let confirmed_until_hour = snapshot.confirmed_hour_opt().await?.unwrap_or(0);
        let gap_li = snapshot
          .gap_li_from_checkpoint(owner, begin_hour, end_hour)
          .await?;
        let usage = snapshot
          .read_storage(owner, begin_hour, end_hour, opening_byte)
          .await?;
        Ok(StorageReport {
          usage,
          opening_byte,
          confirmed_until_hour,
          gap_li,
        })
      })
    })
    .await?
  }

  /// Read explicit durable gap evidence for one holder in `[begin_hour, end_hour)`.
  ///
  /// # Errors
  /// Rejects invalid identities, malformed rows and failed reads.
  pub async fn storage_gap_li(
    &self,
    owner: UsageOwner,
    begin_hour: u64,
    end_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<StorageGap>> {
    owner.validate()?;
    if begin_hour > end_hour || end_hour > u64::MAX / HOUR_MS {
      return Err(Error::InvalidUsage);
    }
    cold_fut(|| {
      race(budget, abort, async {
        let snapshot = self
          .snapshot(UsageTarget::Engine(owner.engine), budget, abort)
          .await?;
        snapshot.scan_gap_li(owner, begin_hour, end_hour).await
      })
    })
    .await?
  }

  /// Clear explicit gap evidence only through trusted confirmed progress.
  ///
  /// # Errors
  /// Rejects unconfirmed ranges, invalid identities and failed writes.
  pub async fn repair_storage_gap(
    &self,
    owner: UsageOwner,
    begin_hour: u64,
    end_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    owner.validate()?;
    if begin_hour > end_hour || end_hour > u64::MAX / HOUR_MS {
      return Err(Error::InvalidUsage);
    }
    let target = UsageTarget::Engine(owner.engine);
    let snapshot = cold_fut(|| self.snapshot(target, budget, abort)).await?;
    let confirmed = snapshot.confirmed_hour_opt().await?.unwrap_or(0);
    if end_hour > confirmed || begin_hour == end_hour {
      return Err(Error::InvalidUsage);
    }
    let range = KeyRange::with_bound(
      KeyBound::Included(owner.storage_gap_key(begin_hour).to_vec()),
      KeyBound::Excluded(owner.storage_gap_key(end_hour).to_vec()),
    );
    self.delete_range(target, &range, budget, abort).await
  }
}

impl<B: KvClient> Snapshot<'_, B> {
  /// Explicit gaps since the latest checkpoint affecting `begin_hour`.
  pub(super) async fn gap_li_from_checkpoint(
    &self,
    owner: UsageOwner,
    begin_hour: u64,
    end_hour: u64,
  ) -> Result<Vec<StorageGap>> {
    let gap_begin = self
      .latest_checkpoint(owner, begin_hour.saturating_add(1))
      .await?
      .map_or(0, |(hour, _)| hour);
    self.scan_gap_li(owner, gap_begin, end_hour).await
  }

  pub(super) async fn opening_byte(&self, owner: UsageOwner, begin_hour: u64) -> Result<u64> {
    if begin_hour == 0 {
      return Ok(0);
    }
    let (base_hour, opening) = self
      .latest_checkpoint(owner, begin_hour.saturating_add(1))
      .await?
      .unwrap_or((0, 0));
    let range = KeyRange::with_bound(
      KeyBound::Included(owner.storage_key(base_hour).to_vec()),
      KeyBound::Excluded(owner.storage_key(begin_hour).to_vec()),
    );
    let mut balance = Balance::new(base_hour, opening);
    self
      .scan(&range, |row| {
        validate_row(&row, SYS_USAGE_STORAGE_HOURLY)?;
        balance.apply(row_hour(&row)?, Change::decode(&row.value)?)
      })
      .await?;
    Ok(balance.byte)
  }

  pub(super) async fn read_storage(
    &self,
    owner: UsageOwner,
    begin_hour: u64,
    end_hour: u64,
    opening_byte: u64,
  ) -> Result<StorageUsage> {
    let range = KeyRange::with_bound(
      KeyBound::Included(owner.storage_key(begin_hour).to_vec()),
      KeyBound::Excluded(owner.storage_key(end_hour).to_vec()),
    );
    let mut balance = Balance::new(begin_hour, opening_byte);
    self
      .scan(&range, |row| {
        validate_row(&row, SYS_USAGE_STORAGE_HOURLY)?;
        balance.apply(row_hour(&row)?, Change::decode(&row.value)?)
      })
      .await?;
    balance.finish(end_hour)
  }

  pub(super) async fn scan_gap_li(
    &self,
    owner: UsageOwner,
    begin_hour: u64,
    end_hour: u64,
  ) -> Result<Vec<StorageGap>> {
    if begin_hour == end_hour {
      return Ok(Vec::new());
    }
    let range = KeyRange::with_bound(
      KeyBound::Included(owner.storage_gap_key(begin_hour).to_vec()),
      KeyBound::Excluded(owner.storage_gap_key(end_hour).to_vec()),
    );
    let mut row_li = Vec::new();
    self
      .scan(&range, |row| {
        validate_row(&row, SYS_USAGE_STORAGE_GAP)?;
        row_li.push((row_hour(&row)?, decode_gap(&row.value)?));
        Ok(())
      })
      .await?;
    let mut open = [None::<(u64, u64)>; 2];
    let mut gap_li = Vec::new();
    let mut push = |kind: StorageGapKind, hour: u64, open: &mut [Option<(u64, u64)>; 2]| {
      let slot = &mut open[match kind {
        StorageGapKind::Rejected => 0,
        StorageGapKind::Replay => 1,
      }];
      match slot {
        Some((begin, last)) if *last + 1 == hour => *last = hour,
        Some((begin, last)) => {
          gap_li.push(StorageGap {
            begin_hour: *begin,
            end_hour: *last + 1,
            kind,
          });
          *slot = Some((hour, hour));
        }
        None => *slot = Some((hour, hour)),
      }
    };
    for (hour, bits) in row_li {
      if bits & StorageGapKind::Rejected.bit() != 0 {
        push(StorageGapKind::Rejected, hour, &mut open);
      }
      if bits & StorageGapKind::Replay.bit() != 0 {
        push(StorageGapKind::Replay, hour, &mut open);
      }
    }
    for (kind, slot) in [StorageGapKind::Rejected, StorageGapKind::Replay]
      .into_iter()
      .zip(open)
    {
      if let Some((begin, last)) = slot {
        gap_li.push(StorageGap {
          begin_hour: begin,
          end_hour: last + 1,
          kind,
        });
      }
    }
    gap_li.sort_unstable_by_key(|gap| (gap.begin_hour, gap.kind as u8));
    Ok(gap_li)
  }
}
