//! Sparse occupancy deltas. A change at t contributes until the end of its
//! UTC hour. Both components are additive across writers and partial flushes.
use core::mem::swap;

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
  owner::{TAIL_LEN, UsageOwner, Window, append, validate_row},
  rollup::DEFAULT_USAGE_CAP,
  tikv::Snapshot,
};

mod gap;
use gap::decode_gap;
pub use gap::{StorageGap, StorageGapKind, StorageOpening, StorageReport, StorageState};
pub(crate) use gap::{merge_gap, validate_gap_value};

/// Decimal MB, matching the metering API.
pub const STORAGE_THRESHOLD: u64 = 128_000_000;
const MINUTE_MS: u64 = 60_000;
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

  fn large(self) -> bool {
    self.net.get().unsigned_abs() >= u128::from(STORAGE_THRESHOLD)
  }

  fn is_zero(self) -> bool {
    self.net.get() == 0 && self.weighted.get() == 0
  }
}

pub(crate) fn validate_value(value: &[u8]) -> Result<()> {
  Change::decode(value).map(|_| ())
}

pub(crate) fn merge(row: &UsageRow, existing: Option<&[u8]>) -> Result<KeyBuf> {
  validate_row(row, SYS_USAGE_STORAGE_HOURLY)?;
  let delta = Change::decode(&row.value)?;
  let base = existing
    .map(Change::decode)
    .transpose()?
    .unwrap_or_default();
  let merged = base.add(delta.net.get(), delta.weighted.get())?;
  Ok(KeyBuf::from_slice(merged.as_bytes()))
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

pub(crate) fn owner_blocked(blocked: &[KeyBuf], owner: &[u8]) -> bool {
  blocked.iter().any(|entry| entry.as_slice() == owner)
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

fn owner_hour_range(
  table: i64,
  owner_bytes: &[u8],
  begin_hour: u64,
  end_hour: u64,
) -> Result<KeyRange> {
  Ok(KeyRange::with_bound(
    KeyBound::Included(owner_hour_key(table, owner_bytes, begin_hour)?.to_vec()),
    KeyBound::Excluded(owner_hour_key(table, owner_bytes, end_hour)?.to_vec()),
  ))
}

fn checkpoint_range(owner_bytes: &[u8], begin_hour: u64, end_hour: u64) -> Result<KeyRange> {
  owner_hour_range(SYS_USAGE_STORAGE_CHECKPOINT, owner_bytes, begin_hour, end_hour)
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
///
/// The caller supplies the durable holder on both sides. An update or delete
/// committed by another session must pass the object's holder, never the
/// session that issued the statement. `None` means the object was absent on
/// that side. Expiry and transfer use their logical effective time.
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

/// Feed only committed changes. Each call to advance seals a common source
/// watermark, never an estimate based on a worker's local clock.
#[derive(Default)]
pub struct StorageBatch {
  pending: HashMap<Window, Change>,
  ready: HashMap<Window, Change>,
  gap: HashMap<Window, u8>,
  large: HashSet<Window>,
  sealed_ms: u64,
  latest_ms: u64,
  lost: bool,
}

impl StorageBatch {
  /// Record one committed object transition, charging the old holder until
  /// `at_ms` and the new holder from `at_ms`.
  ///
  /// # Errors
  /// Rejects late events, invalid holders and overflow. Retry a full buffer
  /// without advancing the source checkpoint past the rejected event.
  pub fn record(&mut self, transition: StorageTransition) -> Result<()> {
    transition.validate()?;
    let at_ms = transition.at_ms;
    if at_ms < self.sealed_ms {
      return Err(Error::InvalidUsage);
    }
    let mut update_li = [None::<(Window, Change)>; 2];
    let mut cnt = 0_usize;
    for (owner, net) in transition.deltas() {
      if net == 0 {
        continue;
      }
      let key = (owner, at_ms / HOUR_MS);
      let weighted = net
        .checked_mul(i128::from(HOUR_MS - at_ms % HOUR_MS))
        .ok_or(Error::CorruptValue)?;
      let base = self.pending.get(&key).copied().unwrap_or_default();
      update_li[cnt] = Some((key, base.add(net, weighted)?));
      cnt += 1;
    }
    if cnt == 0 {
      return Ok(());
    }
    let new_cnt = update_li[..cnt]
      .iter()
      .flatten()
      .filter(|(key, _)| !self.pending.contains_key(key))
      .count();
    if self.pending.len() + new_cnt > DEFAULT_USAGE_CAP {
      return Err(Error::Capacity {
        cap: DEFAULT_USAGE_CAP,
      });
    }
    for (key, change) in update_li[..cnt].iter().flatten() {
      self.store_change(*key, *change);
    }
    self.latest_ms = self.latest_ms.max(at_ms);
    Ok(())
  }

  fn record_all(&mut self, transition_li: &[StorageTransition]) -> Result<()> {
    if transition_li.is_empty() {
      return Ok(());
    }
    let mut delta_map = HashMap::<Window, Change>::default();
    let mut latest_ms = None;
    for &transition in transition_li {
      transition.validate()?;
      let at_ms = transition.at_ms;
      if at_ms < self.sealed_ms {
        return Err(Error::InvalidUsage);
      }
      for (owner, net) in transition.deltas() {
        if net == 0 {
          continue;
        }
        latest_ms = Some(latest_ms.map_or(at_ms, |latest: u64| latest.max(at_ms)));
        let key = (owner, at_ms / HOUR_MS);
        let weighted = net
          .checked_mul(i128::from(HOUR_MS - at_ms % HOUR_MS))
          .ok_or(Error::CorruptValue)?;
        let base = delta_map.get(&key).copied().unwrap_or_default();
        delta_map.insert(key, base.add(net, weighted)?);
      }
    }
    delta_map.retain(|_, change| !change.is_zero());
    let Some(latest_ms) = latest_ms else {
      return Ok(());
    };
    if delta_map.is_empty() {
      self.latest_ms = self.latest_ms.max(latest_ms);
      return Ok(());
    }
    let new_cnt = delta_map
      .keys()
      .filter(|key| !self.pending.contains_key(key))
      .count();
    if self.pending.len() + new_cnt > DEFAULT_USAGE_CAP {
      return Err(Error::Capacity {
        cap: DEFAULT_USAGE_CAP,
      });
    }
    let mut update_li = Vec::with_capacity(delta_map.len());
    for (key, delta) in delta_map {
      let base = self.pending.get(&key).copied().unwrap_or_default();
      update_li.push((key, base.add(delta.net.get(), delta.weighted.get())?));
    }
    for (key, change) in update_li {
      self.store_change(key, change);
    }
    self.latest_ms = self.latest_ms.max(latest_ms);
    Ok(())
  }

  fn store_change(&mut self, key: Window, change: Change) {
    let was_large = self.pending.get(&key).is_some_and(|old| old.large());
    let is_large = change.large();
    if change.is_zero() {
      self.pending.remove(&key);
    } else {
      self.pending.insert(key, change);
    }
    if was_large == is_large {
      return;
    }
    if is_large {
      self.large.insert(key);
    } else {
      self.large.remove(&key);
    }
  }

  /// Seal the half-open interval ending at a confirmed UTC minute. The
  /// caller submits the resulting rows through the normal collector flush.
  ///
  /// # Errors
  /// Rejects incomplete, regressing or unaligned boundaries.
  pub fn advance(&mut self, end_ms: u64) -> Result<()> {
    if !end_ms.is_multiple_of(MINUTE_MS) || end_ms < self.sealed_ms || end_ms <= self.latest_ms {
      return Err(Error::InvalidUsage);
    }
    if end_ms == self.sealed_ms {
      return Ok(());
    }
    if !self.ready.is_empty() {
      return Err(Error::Full);
    }
    self.stage_due(self.sealed_ms / HOUR_MS, end_ms / HOUR_MS);
    self.sealed_ms = end_ms;
    Ok(())
  }

  fn stage_due(&mut self, previous_hour: u64, hour: u64) {
    if hour > previous_hour {
      self
        .ready
        .extend(self.pending.extract_if(|(_, bucket), _| *bucket < hour));
    }
    // Small changes are visited only when the hour closes.
    for key in self.large.drain() {
      if let Some(change) = self.pending.remove(&key) {
        self.ready.insert(key, change);
      }
    }
  }

  /// Record durable evidence that one hour is incomplete.
  ///
  /// # Errors
  /// Rejects an invalid holder or impossible hour.
  pub fn record_gap(&mut self, owner: UsageOwner, hour: u64, kind: StorageGapKind) -> Result<()> {
    owner.validate()?;
    if hour > u64::MAX / HOUR_MS {
      return Err(Error::InvalidUsage);
    }
    self.record_gap_bits(owner, hour, kind.bit());
    Ok(())
  }

  fn record_gap_bits(&mut self, owner: UsageOwner, hour: u64, bits: u8) {
    *self.gap.entry((owner, hour)).or_default() |= bits;
    self.lost = true;
  }

  /// Whether a source recorded a gap and must not certify progress.
  #[must_use]
  pub fn has_gap(&self) -> bool {
    self.lost
  }

  /// Preserve open changes on shutdown or capacity pressure. This does not
  /// certify a complete minute. Flush the staged batch before retrying input.
  pub fn stage_pending(&mut self) {
    if self.pending.is_empty() {
      return;
    }
    if self.ready.is_empty() {
      swap(&mut self.pending, &mut self.ready);
    } else {
      // Shutdown may arrive after a minute was staged but before it got a
      // flush token. Coalesce the tail without touching any in-flight rows.
      self.seal_before(u64::MAX);
    }
    self.large.clear();
  }

  // Drain only completed hours. A minute batch may already be staged.
  pub(crate) fn seal_before(&mut self, hour: u64) {
    if hour != u64::MAX {
      self.sealed_ms = self.sealed_ms.max(hour * HOUR_MS);
    }
    let mut replay_gap_li = Vec::new();
    for (key, delta) in self.pending.extract_if(|(_, bucket), _| *bucket < hour) {
      self.large.remove(&key);
      let base = self.ready.get(&key).copied().unwrap_or_default();
      match base.add(delta.net.get(), delta.weighted.get()) {
        Ok(change) if change.is_zero() => {
          self.ready.remove(&key);
        }
        Ok(change) => {
          self.ready.insert(key, change);
        }
        Err(_) => {
          self.ready.remove(&key);
          replay_gap_li.push(key);
        }
      }
    }
    for (owner, hour) in replay_gap_li {
      self.record_gap_bits(owner, hour, StorageGapKind::Replay.bit());
    }
  }

  pub(crate) fn is_ready(&self) -> bool {
    !self.ready.is_empty() || !self.gap.is_empty()
  }

  pub(crate) fn append(&self, batch_li: &mut Vec<(UsageTarget, Vec<UsageRow>)>) {
    for (&(owner, hour), change) in &self.ready {
      append(batch_li, owner, owner.storage_key(hour), change.as_bytes());
    }
    for (&(owner, hour), &bits) in &self.gap {
      append(batch_li, owner, owner.storage_gap_key(hour), &[bits]);
    }
  }

  pub(crate) fn commit_target(&mut self, target: UsageTarget) {
    self
      .ready
      .retain(|(owner, _), _| UsageTarget::Engine(owner.engine) != target);
    self
      .gap
      .retain(|(owner, _), _| UsageTarget::Engine(owner.engine) != target);
  }
}

/// Uncommitted storage transitions of one transaction.
///
/// Only [`Self::commit`] applies them to a batch. Dropping this value leaves
/// no billing effect, matching a rolled back transaction.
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
  /// Rejects the whole transaction when any transition is late, exceeds the
  /// batch capacity or overflows a counter. The batch stays unchanged.
  pub fn commit(self, batch: &mut StorageBatch) -> Result<()> {
    batch.record_all(&self.transition_li)
  }
}

/// A complete range of UTC hours and its authenticated opening balance.
#[derive(Clone, Copy, Debug)]
pub struct StoragePeriod {
  pub begin_hour: u64,
  pub end_hour: u64,
  pub confirmed_until_hour: u64,
  pub opening_byte: u64,
}

/// Closing balance and exact occupancy integral, before billing unit conversion.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageUsage {
  pub closing_byte: u64,
  pub byte_ms: u128,
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Read only change rows. Static gaps, including month boundaries, cost
  /// one multiplication each and never create rows.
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
      opening_byte,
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
          .scan_gap_li(owner, begin_hour, end_hour)
          .await?
          .is_empty()
        {
          return Err(Error::InvalidUsage);
        }
        snapshot
          .read_storage(owner, begin_hour, end_hour, opening_byte)
          .await
      })
    })
    .await?
  }

  /// Persist confirmed opening balance checkpoints for every holder in `range`.
  ///
  /// The scan is page bounded and only touches rows older than `cutoff_hour`.
  /// A checkpoint is written before its holder's expired ledger rows may be
  /// deleted, and an already present checkpoint at `cutoff_hour` is kept.
  /// Returns owners with an unresolved gap before `cutoff_hour`; neither their
  /// checkpoint nor their expired ledger rows may advance.
  pub(crate) async fn checkpoint_storage(
    &self,
    target: UsageTarget,
    org_id: u64,
    cutoff_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<KeyBuf>> {
    if cutoff_hour == 0 {
      return Ok(Vec::new());
    }
    let range = ledger_org_range(SYS_USAGE_STORAGE_HOURLY, org_id);
    let gap_range = ledger_org_range(SYS_USAGE_STORAGE_GAP, org_id);
    cold_fut(|| {
      race(budget, abort, async {
        let snapshot = self.snapshot(target, budget, abort).await?;
        let mut blocked = Vec::<KeyBuf>::new();
        snapshot
          .scan(&gap_range, |row| {
            validate_row(&row, SYS_USAGE_STORAGE_GAP)?;
            if row_hour(&row)? >= cutoff_hour {
              return Ok(());
            }
            decode_gap(&row.value)?;
            let owner = row_owner_bytes(&row.key)?;
            if !owner_blocked(&blocked, owner) {
              blocked.push(KeyBuf::from_slice(owner));
            }
            Ok(())
          })
          .await?;
        let Some((mut cursor, _)) = range.try_to_kv_bounds() else {
          return Ok(blocked);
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
            let hour = row_hour(&row)?;
            if hour >= cutoff_hour {
              continue;
            }
            if pending.is_none() {
              pending = Some(if owner_blocked(&blocked, owner) {
                PendingCheckpoint::Done
              } else {
                let latest = snapshot
                  .latest_checkpoint_from(owner, cutoff_hour.saturating_add(1))
                  .await?;
                match latest {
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
                }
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
        Ok(blocked)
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

  /// Read all executors and holders using a single MVCC timestamp. Only
  /// storage needs pre-period rows, to reconstruct idle opening balances.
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

  /// Require durable coverage from every writer in this engine. Read the
  /// checkpoints and all counters from the same snapshot.
  ///
  /// # Errors
  /// Rejects an empty directory, incomplete hours and invalid data.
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
          confirmed_until_hour: snapshot.confirmed_hour().await?,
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
    let hour = row_hour(&row)?;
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
    let mut prefix = prefix_with(table, TAIL_LEN);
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
      let mut next = prefix_with(table, TAIL_LEN);
      next.extend_from_slice(&next_bytes);
      next.extend_from_slice(&0_u64.to_be_bytes());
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
      let (cp_hour, opening) = self
        .latest_checkpoint(user_owner, period.begin_hour.saturating_add(1))
        .await?
        .unwrap_or((0, 0));
      let range = KeyRange::with_bound(
        KeyBound::Included(user_owner.storage_key(cp_hour).to_vec()),
        KeyBound::Excluded(user_owner.storage_key(period.end_hour).to_vec()),
      );
      let mut balance = Balance::new(period.begin_hour, opening);
      self
        .scan(&range, |row| {
          validate_row(&row, SYS_USAGE_STORAGE_HOURLY)?;
          balance.apply(row_hour(&row)?, Change::decode(&row.value)?)
        })
        .await?;
      let storage = balance.finish(period.end_hour)?;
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

const HOLDER_OFFSET: usize = PREFIX_LEN + TAIL_LEN - 2 * ID_LEN;

fn row_hour(row: &UsageRow) -> Result<u64> {
  Ok(u64::from_be_bytes(
    row
      .key
      .get(HOLDER_OFFSET + ID_LEN..)
      .ok_or(Error::CorruptValue)?
      .try_into()
      .map_err(|_| Error::CorruptValue)?,
  ))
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
    // Rows are unique and ordered. Earlier rows only affect opening size.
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
