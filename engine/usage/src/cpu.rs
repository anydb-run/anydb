//! Aggregate thread CPU before any billing unit conversion.
use anydb_base::{
  DatabaseId, EngineKind, KeyBound, KeyRange, OrgId, TimeoutBudget, UsageSlice, UserId,
};
use anydb_kv::KvClient;
use anydb_tuple::{ID_LEN, KeyBuf, PREFIX_LEN};
use hio_sync::AbortToken;
use ihash::HashMap;

use crate::{
  Error, HOUR_MS, Result, SYS_USAGE_CPU_HOURLY, TiKvUsageStore, UsageOwner, UsageRow, UsageTarget,
  cancel::{cold_fut, race},
  owner::{TAIL_LEN, Window, append, validate_row},
  rollup::DEFAULT_USAGE_CAP,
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

pub(crate) fn merge(row: &UsageRow, existing: Option<&[u8]>) -> Result<KeyBuf> {
  validate_row(row, SYS_USAGE_CPU_HOURLY)?;
  let base = existing.map(decode).transpose()?.unwrap_or_default();
  let total = base
    .checked_add(decode(&row.value)?)
    .ok_or(Error::CorruptValue)?;
  Ok(KeyBuf::from_slice(&total.to_be_bytes()))
}

#[derive(Default)]
pub(crate) struct CpuBatch {
  pending: HashMap<Window, u128>,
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
    *self.pending.entry(window).or_default() += u128::from(slice.cpu_ns);
    true
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.pending.is_empty()
  }

  pub(crate) fn high_water(&self) -> bool {
    self.pending.len() >= DEFAULT_USAGE_CAP / 2
  }

  pub(crate) fn append(&self, batch_li: &mut Vec<(UsageTarget, Vec<UsageRow>)>) {
    for (&(owner, hour), ns) in &self.pending {
      append(batch_li, owner, owner.cpu_key(hour), &ns.to_be_bytes());
    }
  }

  pub(crate) fn commit_target(&mut self, target: UsageTarget) {
    self
      .pending
      .retain(|(owner, _), _| UsageTarget::Engine(owner.engine) != target);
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
  /// Return nanoseconds per user. None represents unknown attribution.
  /// A database total is the sum of these entries, never another billable row.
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
      KeyBound::Included(owner.cpu_key(period.begin_hour).to_vec()),
      KeyBound::Excluded(owner.cpu_key(period.end_hour).to_vec()),
    );
    self
      .scan(&range, |row| {
        let raw = row
          .key
          .get(PREFIX_LEN + TAIL_LEN - ID_LEN..)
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
