//! Aggregate thread CPU before any billing unit conversion.
use anydb_base::{
  DatabaseId, EngineKind, KeyBound, KeyRange, OrgId, TimeoutBudget, UsageSlice, UserId,
};
use anydb_kv::KvClient;
use anydb_tuple::ID_LEN;
use hio_sync::AbortToken;
use ihash::{HashMap, HashSet};

use crate::{
  Error, HOUR_MS, Result, SYS_USAGE_CPU_HOURLY, TiKvUsageStore, UsageOwner, UsageRow, UsageTarget,
  cancel::{cold_fut, race},
  owner::{CPU_USER_OFFSET, Window, append, validate_row},
  sink::{BILLING_HIGH_WATER_CAP, BILLING_ROTATE_CAP},
  tikv::Snapshot,
};

fn decode(value: &[u8]) -> Result<u128> {
  Ok(u128::from_be_bytes(
    value.try_into().map_err(|_| Error::CorruptValue)?,
  ))
}

pub(crate) fn validate_value(value: &[u8]) -> Result<()> {
  decode(value).map(|_| ())
}

/// Cumulative per-hour CPU totals kept in memory for node-exclusive blind overwrites.
#[derive(Default)]
pub(crate) struct CpuBatch {
  pending: HashMap<Window, u128>,
  dirty: HashSet<Window>,
}

impl CpuBatch {
  pub(crate) fn ingest(&mut self, slice: &UsageSlice) -> bool {
    if slice.cpu_ns == 0 {
      return false;
    }
    let user = (slice.user_id != 0).then_some(UserId::new(slice.user_id));
    let Some(owner) = UsageOwner::from_slice(slice, user) else {
      return false;
    };
    let window = (owner, slice.window_start_ms / HOUR_MS);
    let total = self.pending.entry(window).or_default();
    *total = total.saturating_add(u128::from(slice.cpu_ns));
    self.dirty.insert(window);
    true
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.dirty.is_empty()
  }

  pub(crate) fn high_water(&self) -> bool {
    self.pending.len() >= BILLING_HIGH_WATER_CAP
  }

  pub(crate) fn needs_rotate(&self) -> bool {
    self.pending.len() >= BILLING_ROTATE_CAP
  }

  pub(crate) fn take_dirty_li(&mut self) -> Vec<(Window, u128)> {
    let mut out = Vec::with_capacity(self.dirty.len());
    for window in self.dirty.drain() {
      if let Some(&ns) = self.pending.get(&window) {
        out.push((window, ns));
      }
    }
    out
  }

  pub(crate) fn restore_dirty_target(&mut self, cpu_li: &[(Window, u128)], target: UsageTarget) {
    for &(window @ (owner, _), _) in cpu_li {
      if UsageTarget::Engine(owner.engine) == target {
        self.dirty.insert(window);
      }
    }
  }

  pub(crate) fn append_dirty(
    &self,
    node_id: u64,
    boot_epoch: u64,
    batch_li: &mut Vec<(UsageTarget, Vec<UsageRow>)>,
  ) {
    for &window @ (owner, hour) in &self.dirty {
      let Some(&ns) = self.pending.get(&window) else {
        continue;
      };
      append(
        batch_li,
        owner,
        owner.cpu_key(hour, node_id, boot_epoch),
        &ns.to_be_bytes(),
      );
    }
  }

  pub(crate) fn commit_target(&mut self, target: UsageTarget) {
    self
      .dirty
      .retain(|(owner, _)| UsageTarget::Engine(owner.engine) != target);
  }

  /// Drops clean entries older than `min_hour` after an hour rollover flush.
  pub(crate) fn prune_before(&mut self, min_hour: u64) {
    self
      .pending
      .retain(|key, _| key.1 >= min_hour || self.dirty.contains(key));
  }

  /// Drops all entries once every dirty entry has been flushed for segment rotation.
  pub(crate) fn clear_if_clean(&mut self) -> bool {
    if !self.dirty.is_empty() {
      return false;
    }
    self.pending.clear();
    self.pending.shrink_to_fit();
    self.dirty.shrink_to_fit();
    true
  }
}

/// One database and a half-open range covered by a trusted source watermark.
#[derive(Clone, Copy, Debug)]
pub struct UsagePeriod {
  pub org_id: OrgId,
  pub engine: EngineKind,
  pub db_id: DatabaseId,
  pub begin_hour: u64,
  pub end_hour: u64,
  pub confirmed_until_hour: u64,
}

impl UsagePeriod {
  pub(crate) fn owner(self) -> Result<UsageOwner> {
    let owner = UsageOwner {
      org_id: self.org_id,
      engine: self.engine,
      db_id: self.db_id,
      user_id: None,
    };
    owner.validate()?;
    if self.begin_hour > self.end_hour
      || self.end_hour > self.confirmed_until_hour
      || self.end_hour > u64::MAX / HOUR_MS
    {
      return Err(Error::InvalidUsage);
    }
    Ok(owner)
  }
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Return nanoseconds per user across all node/epoch rows.
  /// `None` represents unknown attribution.
  ///
  /// # Errors
  /// Rejects unconfirmed intervals, malformed rows, overflow and read failures.
  pub async fn cpu_usage(
    &self,
    period: UsagePeriod,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<HashMap<Option<UserId>, u128>> {
    let mut usage = HashMap::<Option<UserId>, u128>::default();
    cold_fut(|| {
      race(budget, abort, async {
        let owner = period.owner()?;
        self
          .snapshot(UsageTarget::Engine(owner.engine), budget, abort)
          .await?
          .scan_cpu(period, owner, |user, ns| {
            let total = usage.entry(user).or_default();
            *total = total.checked_add(ns).ok_or(Error::CorruptValue)?;
            Ok(())
          })
          .await
      })
    })
    .await??;
    Ok(usage)
  }
}

impl<B: KvClient> Snapshot<'_, B> {
  pub(crate) async fn scan_cpu(
    &self,
    period: UsagePeriod,
    owner: UsageOwner,
    mut visit: impl FnMut(Option<UserId>, u128) -> Result<()>,
  ) -> Result<()> {
    let range = KeyRange::with_bound(
      KeyBound::Included(owner.cpu_hour_prefix(period.begin_hour).to_vec()),
      KeyBound::Excluded(owner.cpu_hour_prefix(period.end_hour).to_vec()),
    );
    self
      .scan(&range, |row| {
        validate_row(&row, SYS_USAGE_CPU_HOURLY)?;
        let raw = row
          .key
          .get(CPU_USER_OFFSET..CPU_USER_OFFSET + ID_LEN)
          .ok_or(Error::CorruptValue)?;
        let user = u64::from_be_bytes(raw.try_into().map_err(|_| Error::CorruptValue)?);
        visit(
          (user != 0).then_some(UserId::new(user)),
          decode(&row.value)?,
        )
      })
      .await
  }
}
