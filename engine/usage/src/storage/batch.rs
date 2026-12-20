//! Storage occupancy batch staging and gap bookkeeping.

use super::*;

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

  pub(super) fn record_all(&mut self, transition_li: &[StorageTransition]) -> Result<()> {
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

  /// Record one worker-aggregated hourly storage delta directly without
  /// rebuilding per-transaction transition lists or temporary maps.
  ///
  /// # Errors
  /// Rejects invalid owners, sealed hours, capacity exhaustion and overflow.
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
    if effective_ms < self.sealed_ms {
      return Err(Error::InvalidUsage);
    }
    let key = (owner, hour);
    let base = self.pending.get(&key).copied().unwrap_or_default();
    let next = base.add(net, weighted)?;
    if !self.pending.contains_key(&key) && self.pending.len() >= DEFAULT_USAGE_CAP {
      return Err(Error::Capacity {
        cap: DEFAULT_USAGE_CAP,
      });
    }
    self.store_change(key, next);
    self.latest_ms = self.latest_ms.max(effective_ms);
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
    if hour > u64::MAX / HOUR_MS || hour < self.sealed_ms / HOUR_MS {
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
