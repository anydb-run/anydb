//! O(1) summary reads, lazy monthly queries and atomic lifecycle primitives.

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, UserId};
use anydb_catalog::CatalogMutation;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_tuple::KeyBuf;
use hio_sync::AbortToken;
use ihash::HashMap;

use crate::{
  KvUsageStore, Result, UsageTarget,
  cancel::ensure_live,
  key::{db_summary_key, month_end_hour, month_of_hour, org_summary_key, user_summary_key},
  kv::{budget_deadline, map_kv_err},
  summary::{
    DbSummary, MonthSummary, OrgSpaceSummary, UserSpaceSummary, month_chain, settle_idle_month,
  },
};

mod lifecycle;

/// Usage-plane target, organization, deadline and cancellation for one call.
#[derive(Debug, Clone, Copy)]
pub struct UsageCtx<'a> {
  /// Storage target that owns the usage keyspace.
  pub target: UsageTarget,
  /// Organization whose summaries are read or mutated.
  pub org_id: OrgId,
  /// Per-statement deadline budget.
  pub budget: TimeoutBudget,
  /// Cancellation token checked before backend work.
  pub abort: &'a AbortToken,
}

async fn read_one<B: KvStore>(
  backend: &B,
  key: &[u8],
  budget: TimeoutBudget,
) -> Result<Option<Vec<u8>>> {
  let deadline = budget_deadline(budget)?;
  backend
    .get(key, None, deadline)
    .await
    .map_err(|err| map_kv_err(err, budget))
}

async fn read_many<B: KvStore>(
  backend: &B,
  key_li: &[Vec<u8>],
  budget: TimeoutBudget,
) -> Result<HashMap<Vec<u8>, Option<Vec<u8>>>> {
  if key_li.is_empty() {
    return Ok(HashMap::default());
  }
  let deadline = budget_deadline(budget)?;
  let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
  let value_li = backend
    .batch_get(&ref_li, None, deadline)
    .await
    .map_err(|err| map_kv_err(err, budget))?;
  let mut out = HashMap::default();
  for (key, value) in key_li.iter().cloned().zip(value_li) {
    out.insert(key, value);
  }
  Ok(out)
}

pub(crate) async fn read_one_txn<T: KvTxn>(
  txn: &T,
  key: &[u8],
  budget: TimeoutBudget,
) -> Result<Option<Vec<u8>>> {
  let deadline = budget_deadline(budget)?;
  txn
    .get(key, deadline)
    .await
    .map_err(|err| map_kv_err(err, budget))
}

pub(crate) async fn read_many_txn<T: KvTxn>(
  txn: &T,
  key_li: &[Vec<u8>],
  budget: TimeoutBudget,
) -> Result<HashMap<Vec<u8>, Option<Vec<u8>>>> {
  if key_li.is_empty() {
    return Ok(HashMap::default());
  }
  let deadline = budget_deadline(budget)?;
  let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
  let value_li = txn
    .batch_get(&ref_li, deadline)
    .await
    .map_err(|err| map_kv_err(err, budget))?;
  let mut out = HashMap::default();
  for (key, value) in key_li.iter().cloned().zip(value_li) {
    out.insert(key, value);
  }
  Ok(out)
}

pub(crate) fn decode_opt<T: Default>(
  value: Option<&Option<Vec<u8>>>,
  decode: impl FnOnce(&[u8]) -> Result<T>,
) -> Result<T> {
  match value {
    Some(Some(raw)) => decode(raw),
    _ => Ok(T::default()),
  }
}

fn decode_month(value: Option<&Option<Vec<u8>>>) -> Result<Option<MonthSummary>> {
  match value {
    Some(Some(raw)) => Ok(Some(MonthSummary::decode(raw)?)),
    _ => Ok(None),
  }
}

#[derive(Debug, Clone, Copy)]
struct MonthSettleWindow {
  budget: TimeoutBudget,
  space_as_of: u64,
  at_hour: u64,
  old_total: u64,
}

/// Seals every idle month before changing one space's `total_byte()`.
async fn settle_space_months<T: KvTxn>(
  txn: &T,
  window: MonthSettleWindow,
  key_fn: impl Fn(u32) -> KeyBuf,
  mutation_li: &mut Vec<CatalogMutation>,
) -> Result<()> {
  let months = month_chain(window.space_as_of, window.at_hour);
  let key_li: Vec<Vec<u8>> = months.iter().map(|month| key_fn(*month).to_vec()).collect();
  let fetched = read_many_txn(txn, &key_li, window.budget).await?;
  let target_month = month_of_hour(window.at_hour);
  let floor_hour = window.space_as_of.min(window.at_hour);
  for month in months {
    let key = key_fn(month);
    let existing = decode_month(fetched.get(key.as_slice()))?;
    let until_hour = if month == target_month {
      window.at_hour
    } else {
      month_end_hour(month)
    };
    let summary = settle_idle_month(existing, month, floor_hour, until_hour, window.old_total)?;
    mutation_li.push(CatalogMutation::put(key.as_slice(), &summary.encode()));
  }
  Ok(())
}

impl<B: KvStore + 'static> KvUsageStore<B> {
  /// Reads one raw database summary, including retired tombstones.
  async fn read_db_summary_raw(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<DbSummary>> {
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let key = db_summary_key(org_id.get(), db_id.get());
    read_one(backend, key.as_slice(), budget)
      .await?
      .map(|raw| DbSummary::decode(&raw))
      .transpose()
  }

  /// Reads one visible database summary in O(1).
  ///
  /// Retired database tombstones remain in storage for retention cleanup and
  /// are hidden from this external read path.
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout or backend failures.
  pub async fn read_db_summary(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<DbSummary>> {
    let summary = self
      .read_db_summary_raw(target, org_id, db_id, budget, abort)
      .await?;
    Ok(summary.filter(|value| !value.is_retired()))
  }

  /// Reads one user real-time space summary in O(1).
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout or backend failures.
  pub async fn read_user_space(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    user_id: UserId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<UserSpaceSummary>> {
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let key = user_summary_key(org_id.get(), user_id.get(), 0);
    read_one(backend, key.as_slice(), budget)
      .await?
      .map(|raw| UserSpaceSummary::decode(&raw))
      .transpose()
  }

  /// Reads one organization real-time space summary in O(1).
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout or backend failures.
  pub async fn read_org_space(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<OrgSpaceSummary>> {
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let key = org_summary_key(org_id.get(), 0);
    read_one(backend, key.as_slice(), budget)
      .await?
      .map(|raw| OrgSpaceSummary::decode(&raw))
      .transpose()
  }

  /// Reads one user monthly summary with lazy idle-hour accrual up to `as_of_hour`.
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout, corruption or backend failures.
  pub async fn read_user_month(
    &self,
    ctx: UsageCtx<'_>,
    user_id: UserId,
    month: u32,
    as_of_hour: u64,
  ) -> Result<Option<MonthSummary>> {
    let UsageCtx {
      target,
      org_id,
      budget,
      abort,
    } = ctx;
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let space_key = user_summary_key(org_id.get(), user_id.get(), 0);
    let month_key = user_summary_key(org_id.get(), user_id.get(), month);
    let value_li = read_many(backend, &[space_key.to_vec(), month_key.to_vec()], budget).await?;
    let Some(raw) = value_li
      .get(month_key.as_slice())
      .and_then(Option::as_deref)
    else {
      return Ok(None);
    };
    let mut summary = MonthSummary::decode(raw)?;
    let space = decode_opt(
      Some(&value_li.get(space_key.as_slice()).cloned().unwrap_or(None)),
      UserSpaceSummary::decode,
    )?;
    let until = as_of_hour.min(month_end_hour(month));
    summary.accrue_until(space.total_byte(), until)?;
    Ok(Some(summary))
  }

  /// Reads one organization monthly summary with lazy idle-hour accrual.
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout, corruption or backend failures.
  pub async fn read_org_month(
    &self,
    ctx: UsageCtx<'_>,
    month: u32,
    as_of_hour: u64,
  ) -> Result<Option<MonthSummary>> {
    let UsageCtx {
      target,
      org_id,
      budget,
      abort,
    } = ctx;
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let space_key = org_summary_key(org_id.get(), 0);
    let month_key = org_summary_key(org_id.get(), month);
    let value_li = read_many(backend, &[space_key.to_vec(), month_key.to_vec()], budget).await?;
    let Some(raw) = value_li
      .get(month_key.as_slice())
      .and_then(Option::as_deref)
    else {
      return Ok(None);
    };
    let mut summary = MonthSummary::decode(raw)?;
    let space = decode_opt(
      Some(&value_li.get(space_key.as_slice()).cloned().unwrap_or(None)),
      OrgSpaceSummary::decode,
    )?;
    let until = as_of_hour.min(month_end_hour(month));
    summary.accrue_until(space.total_byte(), until)?;
    Ok(Some(summary))
  }
}
