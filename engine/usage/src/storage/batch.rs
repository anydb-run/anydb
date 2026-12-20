//! Unified cumulative storage occupancy batching aligned with the CPU flush cycle.

use super::*;
use crate::sink::{BILLING_HIGH_WATER_CAP, BILLING_ROTATE_CAP};

/// Dirty storage deltas and gap flags detached for an asynchronous flush job.
pub(crate) type StorageDirtyBatch = (Vec<(Window, [u8; 32])>, Vec<(Window, u8)>);

/// Cumulative per-hour storage deltas kept in memory for node-exclusive blind overwrites.
#[derive(Default)]
pub struct StorageBatch {
  pending: HashMap<Window, Change>,
  dirty: HashSet<Window>,
  gap: HashMap<Window, u8>,
  latest_ms: u64,
}

impl StorageBatch {
  /// Record one committed object transition, charging the old holder until
  /// `at_ms` and the new holder from `at_ms`.
  ///
  /// # Errors
  /// Rejects invalid holders and `i128` overflow.
  pub fn record(&mut self, transition: StorageTransition) -> Result<()> {
    transition.validate()?;
    let at_ms = transition.at_ms;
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
    for (key, change) in update_li[..cnt].iter().flatten() {
      self.store_change(*key, *change);
    }
    self.latest_ms = self.latest_ms.max(at_ms);
    Ok(())
  }

  pub(super) fn record_all(&mut self, transition_li: &[StorageTransition]) -> Result<()> {
    if transition_li.is_empty() {
      return Ok(());
    }
    let mut delta_map = HashMap::<Window, Change>::default();
    let mut latest_ms = None;
    for &transition in transition_li {
      transition.validate()?;
      let at_ms = transition.at_ms;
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
    let Some(latest_ms) = latest_ms else {
      return Ok(());
    };
    let mut update_li = Vec::with_capacity(delta_map.len());
    for (key, delta) in delta_map {
      if delta.is_zero() {
        continue;
      }
      let base = self.pending.get(&key).copied().unwrap_or_default();
      update_li.push((key, base.add(delta.net.get(), delta.weighted.get())?));
    }
    for (key, change) in update_li {
      self.store_change(key, change);
    }
    self.latest_ms = self.latest_ms.max(latest_ms);
    Ok(())
  }

  /// Record one worker-aggregated hourly storage delta directly without
  /// rebuilding per-transaction transition lists or temporary maps.
  ///
  /// # Errors
  /// Rejects invalid owners, impossible hours and `i128` overflow.
  pub fn record_preaggregated(
    &mut self,
    owner: UsageOwner,
    hour: u64,
    at_ms: u64,
    net: i128,
    weighted: i128,
  ) -> Result<()> {
    owner.validate()?;
    if hour > u64::MAX / HOUR_MS || at_ms == u64::MAX {
      return Err(Error::InvalidUsage);
    }
    if net == 0 && weighted == 0 {
      return Ok(());
    }
    let effective_ms = at_ms.max(hour * HOUR_MS);
    let key = (owner, hour);
    let base = self.pending.get(&key).copied().unwrap_or_default();
    let next = base.add(net, weighted)?;
    self.store_change(key, next);
    self.latest_ms = self.latest_ms.max(effective_ms);
    Ok(())
  }

  fn store_change(&mut self, key: Window, change: Change) {
    if change.is_zero() {
      self.pending.remove(&key);
      // Keep dirty if this key was already flushed so the overwrite zeroes it out.
      self.dirty.insert(key);
    } else {
      self.pending.insert(key, change);
      self.dirty.insert(key);
    }
  }

  /// Record explicit evidence that one hour experienced a replay error.
  ///
  /// # Errors
  /// Rejects an invalid holder or impossible hour.
  pub fn record_gap(&mut self, owner: UsageOwner, hour: u64, kind: StorageGapKind) -> Result<()> {
    owner.validate()?;
    if hour > u64::MAX / HOUR_MS {
      return Err(Error::InvalidUsage);
    }
    *self.gap.entry((owner, hour)).or_default() |= kind.bit();
    Ok(())
  }

  pub(crate) fn is_ready(&self) -> bool {
    !self.dirty.is_empty() || !self.gap.is_empty()
  }

  pub(crate) fn high_water(&self) -> bool {
    self.pending.len() >= BILLING_HIGH_WATER_CAP
  }

  pub(crate) fn needs_rotate(&self) -> bool {
    self.pending.len() >= BILLING_ROTATE_CAP
  }

  pub(crate) fn take_dirty_li(&mut self) -> StorageDirtyBatch {
    let mut dirty_li = Vec::with_capacity(self.dirty.len());
    for window in self.dirty.drain() {
      let change = self.pending.get(&window).copied().unwrap_or_default();
      let mut bytes = [0_u8; 32];
      bytes[..16].copy_from_slice(&change.net.get().to_be_bytes());
      bytes[16..].copy_from_slice(&change.weighted.get().to_be_bytes());
      dirty_li.push((window, bytes));
    }
    let gap_li: Vec<(Window, u8)> = self.gap.drain().collect();
    (dirty_li, gap_li)
  }

  pub(crate) fn restore_dirty_target(
    &mut self,
    storage_li: &[(Window, [u8; 32])],
    gap_li: &[(Window, u8)],
    target: UsageTarget,
  ) {
    for &(window @ (owner, _), _) in storage_li {
      if UsageTarget::Engine(owner.engine) == target {
        self.dirty.insert(window);
      }
    }
    for &(window @ (owner, _), bits) in gap_li {
      if UsageTarget::Engine(owner.engine) == target {
        *self.gap.entry(window).or_default() |= bits;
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
      let change = self.pending.get(&window).copied().unwrap_or_default();
      append(
        batch_li,
        owner,
        owner.storage_key(hour, node_id, boot_epoch),
        change.as_bytes(),
      );
    }
    for (&(owner, hour), &bits) in &self.gap {
      append(batch_li, owner, owner.storage_gap_key(hour), &[bits]);
    }
  }

  pub(crate) fn commit_target(&mut self, target: UsageTarget) {
    self
      .dirty
      .retain(|(owner, _)| UsageTarget::Engine(owner.engine) != target);
    self
      .gap
      .retain(|(owner, _), _| UsageTarget::Engine(owner.engine) != target);
  }

  /// Drops clean entries older than `min_hour` after an hour rollover flush.
  pub(crate) fn prune_before(&mut self, min_hour: u64) {
    self
      .pending
      .retain(|key, _| key.1 >= min_hour || self.dirty.contains(key));
  }

  /// Drops all entries once every dirty entry has been flushed for segment rotation.
  pub(crate) fn clear_if_clean(&mut self) -> bool {
    if !self.dirty.is_empty() || !self.gap.is_empty() {
      return false;
    }
    self.pending.clear();
    self.pending.shrink_to_fit();
    self.dirty.shrink_to_fit();
    true
  }
}
