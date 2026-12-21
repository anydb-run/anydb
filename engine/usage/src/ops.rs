//! O(1) summary reads, lazy monthly queries and atomic lifecycle primitives.

use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, UserId, cas_backoff_wait};
use anydb_catalog::{commit_mutation_li_at, is_cas_conflict};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode};
use hio_sync::AbortToken;
use ihash::HashMap;

use crate::{
  Error, Result, TiKvUsageStore, UsageTarget,
  cancel::ensure_live,
  key::{
    db_summary_key, month_end_hour, month_of_hour, month_start_hour, org_summary_key,
    user_summary_key,
  },
  summary::{DbSummary, MonthSummary, OrgSpaceSummary, UserSpaceSummary, apply_signed_count},
  tikv::{MAX_CAS_ROUND, REQUEST_SOURCE},
};

async fn read_one<B: KvClient + Clone + 'static>(
  backend: &B,
  key: &[u8],
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Option<Vec<u8>>> {
  let value_li = backend
    .get(GetReq {
      key_li: vec![key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(REQUEST_SOURCE.into()),
    })
    .await?;
  Ok(value_li.into_iter().next().flatten())
}

async fn read_many<B: KvClient + Clone + 'static>(
  backend: &B,
  key_li: &[Vec<u8>],
  ts: u64,
  budget: TimeoutBudget,
) -> Result<HashMap<Vec<u8>, Option<Vec<u8>>>> {
  if key_li.is_empty() {
    return Ok(HashMap::default());
  }
  let value_li = backend
    .get(GetReq {
      key_li: key_li.to_vec(),
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(REQUEST_SOURCE.into()),
    })
    .await?;
  let mut out = HashMap::default();
  for (key, value) in key_li.iter().cloned().zip(value_li) {
    out.insert(key, value);
  }
  Ok(out)
}

fn decode_opt<T: Default>(
  value: Option<&Option<Vec<u8>>>,
  decode: impl FnOnce(&[u8]) -> Result<T>,
) -> Result<T> {
  match value {
    Some(Some(raw)) => decode(raw),
    _ => Ok(T::default()),
  }
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Reads one database summary in O(1).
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
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let ts = backend.tso().await?;
    let key = db_summary_key(org_id.get(), db_id.get());
    read_one(backend, key.as_slice(), ts, budget)
      .await?
      .map(|raw| DbSummary::decode(&raw))
      .transpose()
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
    let ts = backend.tso().await?;
    let key = user_summary_key(org_id.get(), user_id.get(), 0);
    read_one(backend, key.as_slice(), ts, budget)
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
    let ts = backend.tso().await?;
    let key = org_summary_key(org_id.get(), 0);
    read_one(backend, key.as_slice(), ts, budget)
      .await?
      .map(|raw| OrgSpaceSummary::decode(&raw))
      .transpose()
  }

  /// Reads one user monthly summary with lazy idle-hour accrual up to `as_of_hour`.
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout, corruption or backend failures.
  #[allow(clippy::too_many_arguments)]
  pub async fn read_user_month(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    user_id: UserId,
    month: u32,
    as_of_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<MonthSummary>> {
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let ts = backend.tso().await?;
    let space_key = user_summary_key(org_id.get(), user_id.get(), 0);
    let month_key = user_summary_key(org_id.get(), user_id.get(), month);
    let value_li = read_many(
      backend,
      &[space_key.to_vec(), month_key.to_vec()],
      ts,
      budget,
    )
    .await?;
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
  #[allow(clippy::too_many_arguments)]
  pub async fn read_org_month(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    month: u32,
    as_of_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<MonthSummary>> {
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let ts = backend.tso().await?;
    let space_key = org_summary_key(org_id.get(), 0);
    let month_key = org_summary_key(org_id.get(), month);
    let value_li = read_many(
      backend,
      &[space_key.to_vec(), month_key.to_vec()],
      ts,
      budget,
    )
    .await?;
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

  /// Returns one user's pending monthly byte-hour integral in O(1).
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout or backend failures.
  #[allow(clippy::too_many_arguments)]
  pub async fn user_byte_hour(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    user_id: UserId,
    month: u32,
    as_of_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<u128> {
    if let Some(summary) = self
      .read_user_month(target, org_id, user_id, month, as_of_hour, budget, abort)
      .await?
    {
      return Ok(summary.settled_byte_hour);
    }
    let Some(space) = self
      .read_user_space(target, org_id, user_id, budget, abort)
      .await?
    else {
      return Ok(0);
    };
    let start = month_start_hour(month);
    let until = as_of_hour.min(month_end_hour(month));
    Ok(u128::from(space.total_byte()).saturating_mul(u128::from(until.saturating_sub(start))))
  }

  /// Returns one organization's pending monthly byte-hour integral in O(1).
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout or backend failures.
  #[allow(clippy::too_many_arguments)]
  pub async fn org_byte_hour(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    month: u32,
    as_of_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<u128> {
    if let Some(summary) = self
      .read_org_month(target, org_id, month, as_of_hour, budget, abort)
      .await?
    {
      return Ok(summary.settled_byte_hour);
    }
    let Some(space) = self.read_org_space(target, org_id, budget, abort).await? else {
      return Ok(0);
    };
    let start = month_start_hour(month);
    let until = as_of_hour.min(month_end_hour(month));
    Ok(u128::from(space.total_byte()).saturating_mul(u128::from(until.saturating_sub(start))))
  }

  /// Atomically retires one database summary and writes off its owner and org space.
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout, corruption, conflict or backend failures.
  #[allow(clippy::too_many_arguments)]
  pub async fn retire_db_summary(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    db_id: DatabaseId,
    at_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<DbSummary>> {
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let mut start_ts = backend.tso().await?;
    for round in 0..MAX_CAS_ROUND {
      let db_key = db_summary_key(org_id.get(), db_id.get());
      let Some(db_raw) = read_one(backend, db_key.as_slice(), start_ts, budget).await? else {
        return Ok(None);
      };
      let summary = DbSummary::decode(&db_raw)?;
      let owner = UserId::new(summary.owner_user_id);
      let user_key = user_summary_key(org_id.get(), owner.get(), 0);
      let org_key = org_summary_key(org_id.get(), 0);
      let month = month_of_hour(at_hour);
      let user_month_key = user_summary_key(org_id.get(), owner.get(), month);
      let org_month_key = org_summary_key(org_id.get(), month);
      let key_li = vec![
        user_key.to_vec(),
        org_key.to_vec(),
        user_month_key.to_vec(),
        org_month_key.to_vec(),
      ];
      let fetched = read_many(backend, &key_li, start_ts, budget).await?;
      let old_user = decode_opt(fetched.get(user_key.as_slice()), UserSpaceSummary::decode)?;
      let old_org = decode_opt(fetched.get(org_key.as_slice()), OrgSpaceSummary::decode)?;
      let next_user = UserSpaceSummary {
        as_of_hour: old_user.as_of_hour.max(at_hour),
        db_cnt: apply_signed_count(old_user.db_cnt, -1)?,
        table_cnt: apply_signed_count(
          old_user.table_cnt,
          -i64::try_from(summary.table_cnt).unwrap_or(i64::MAX),
        )?,
        obj_cnt: apply_signed_count(
          old_user.obj_cnt,
          -i64::try_from(summary.obj_cnt).unwrap_or(i64::MAX),
        )?,
        data_byte: apply_signed_count(
          old_user.data_byte,
          -i64::try_from(summary.data_byte).unwrap_or(i64::MAX),
        )?,
        meta_byte: apply_signed_count(
          old_user.meta_byte,
          -i64::try_from(summary.meta_byte).unwrap_or(i64::MAX),
        )?,
      };
      let next_org = OrgSpaceSummary {
        as_of_hour: old_org.as_of_hour.max(at_hour),
        db_cnt: apply_signed_count(old_org.db_cnt, -1)?,
        table_cnt: apply_signed_count(
          old_org.table_cnt,
          -i64::try_from(summary.table_cnt).unwrap_or(i64::MAX),
        )?,
        obj_cnt: apply_signed_count(
          old_org.obj_cnt,
          -i64::try_from(summary.obj_cnt).unwrap_or(i64::MAX),
        )?,
        data_byte: apply_signed_count(
          old_org.data_byte,
          -i64::try_from(summary.data_byte).unwrap_or(i64::MAX),
        )?,
        meta_byte: apply_signed_count(
          old_org.meta_byte,
          -i64::try_from(summary.meta_byte).unwrap_or(i64::MAX),
        )?,
        org_meta_byte: old_org.org_meta_byte,
      };
      let mut mutation_li = vec![
        MutationEntry::delete(db_key.as_slice()),
        MutationEntry::put(user_key.as_slice(), &next_user.encode()),
        MutationEntry::put(org_key.as_slice(), &next_org.encode()),
      ];
      let old_user_month =
        decode_opt(fetched.get(user_month_key.as_slice()), MonthSummary::decode)?;
      let old_org_month = decode_opt(fetched.get(org_month_key.as_slice()), MonthSummary::decode)?;
      let user_month = settle_to(
        month,
        at_hour,
        old_user.total_byte(),
        old_user_month,
      )?;
      let org_month = settle_to(
        month,
        at_hour,
        old_org.total_byte(),
        old_org_month,
      )?;
      mutation_li.push(MutationEntry::put(
        user_month_key.as_slice(),
        &user_month.encode(),
      ));
      mutation_li.push(MutationEntry::put(
        org_month_key.as_slice(),
        &org_month.encode(),
      ));
      match commit_mutation_li_at(
        backend,
        start_ts,
        mutation_li,
        db_key.as_slice(),
        budget,
        REQUEST_SOURCE,
      )
      .await
      {
        Ok(_) => return Ok(Some(summary)),
        Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
          cas_backoff_wait(round.saturating_add(1), budget).await?;
          start_ts = backend.tso().await?;
        }
        Err(err) if is_cas_conflict(&err) => {
          return Err(Error::Conflict {
            attempt: MAX_CAS_ROUND,
          });
        }
        Err(err) => return Err(Error::Kv(err)),
      }
    }
    Err(Error::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  /// Atomically transfers one database summary between two user owners.
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout, corruption, conflict or backend failures.
  #[allow(clippy::too_many_arguments)]
  pub async fn transfer_db_owner(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    db_id: DatabaseId,
    old_user: UserId,
    new_user: UserId,
    at_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    ensure_live(budget, abort)?;
    if old_user == new_user {
      return Ok(());
    }
    let backend = self.client(target)?;
    let mut start_ts = backend.tso().await?;
    for round in 0..MAX_CAS_ROUND {
      let db_key = db_summary_key(org_id.get(), db_id.get());
      let Some(db_raw) = read_one(backend, db_key.as_slice(), start_ts, budget).await? else {
        return Err(Error::InvalidUsage);
      };
      let mut summary = DbSummary::decode(&db_raw)?;
      if summary.owner_user_id == new_user.get() {
        return Ok(());
      }
      if summary.owner_user_id != old_user.get() {
        return Err(Error::InvalidUsage);
      }
      let old_key = user_summary_key(org_id.get(), old_user.get(), 0);
      let new_key = user_summary_key(org_id.get(), new_user.get(), 0);
      let month = month_of_hour(at_hour);
      let old_month_key = user_summary_key(org_id.get(), old_user.get(), month);
      let new_month_key = user_summary_key(org_id.get(), new_user.get(), month);
      let key_li = vec![
        old_key.to_vec(),
        new_key.to_vec(),
        old_month_key.to_vec(),
        new_month_key.to_vec(),
      ];
      let fetched = read_many(backend, &key_li, start_ts, budget).await?;
      let old_space = decode_opt(fetched.get(old_key.as_slice()), UserSpaceSummary::decode)?;
      let new_space = decode_opt(fetched.get(new_key.as_slice()), UserSpaceSummary::decode)?;
      let data = i64::try_from(summary.data_byte).unwrap_or(i64::MAX);
      let meta = i64::try_from(summary.meta_byte).unwrap_or(i64::MAX);
      let tables = i64::try_from(summary.table_cnt).unwrap_or(i64::MAX);
      let objs = i64::try_from(summary.obj_cnt).unwrap_or(i64::MAX);
      let next_old = UserSpaceSummary {
        as_of_hour: old_space.as_of_hour.max(at_hour),
        db_cnt: apply_signed_count(old_space.db_cnt, -1)?,
        table_cnt: apply_signed_count(old_space.table_cnt, -tables)?,
        obj_cnt: apply_signed_count(old_space.obj_cnt, -objs)?,
        data_byte: apply_signed_count(old_space.data_byte, -data)?,
        meta_byte: apply_signed_count(old_space.meta_byte, -meta)?,
      };
      let next_new = UserSpaceSummary {
        as_of_hour: new_space.as_of_hour.max(at_hour),
        db_cnt: apply_signed_count(new_space.db_cnt, 1)?,
        table_cnt: apply_signed_count(new_space.table_cnt, tables)?,
        obj_cnt: apply_signed_count(new_space.obj_cnt, objs)?,
        data_byte: apply_signed_count(new_space.data_byte, data)?,
        meta_byte: apply_signed_count(new_space.meta_byte, meta)?,
      };
      let old_month = settle_to(
        month,
        at_hour,
        old_space.total_byte(),
        decode_opt(fetched.get(old_month_key.as_slice()), MonthSummary::decode)?,
      )?;
      let new_month = settle_to(
        month,
        at_hour,
        new_space.total_byte(),
        decode_opt(fetched.get(new_month_key.as_slice()), MonthSummary::decode)?,
      )?;
      summary.owner_user_id = new_user.get();
      summary.as_of_hour = summary.as_of_hour.max(at_hour);
      let mutation_li = vec![
        MutationEntry::put(db_key.as_slice(), &summary.encode()),
        MutationEntry::put(old_key.as_slice(), &next_old.encode()),
        MutationEntry::put(new_key.as_slice(), &next_new.encode()),
        MutationEntry::put(old_month_key.as_slice(), &old_month.encode()),
        MutationEntry::put(new_month_key.as_slice(), &new_month.encode()),
      ];
      match commit_mutation_li_at(
        backend,
        start_ts,
        mutation_li,
        db_key.as_slice(),
        budget,
        REQUEST_SOURCE,
      )
      .await
      {
        Ok(_) => return Ok(()),
        Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
          cas_backoff_wait(round.saturating_add(1), budget).await?;
          start_ts = backend.tso().await?;
        }
        Err(err) if is_cas_conflict(&err) => {
          return Err(Error::Conflict {
            attempt: MAX_CAS_ROUND,
          });
        }
        Err(err) => return Err(Error::Kv(err)),
      }
    }
    Err(Error::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  /// Targeted single-database consistency check used by management commands.
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout, corruption or backend failures.
  #[allow(clippy::too_many_arguments)]
  pub async fn verify_db_summary(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    db_id: DatabaseId,
    _at_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<bool> {
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let ts = backend.tso().await?;
    let db_key = db_summary_key(org_id.get(), db_id.get());
    let Some(db_raw) = read_one(backend, db_key.as_slice(), ts, budget).await? else {
      return Ok(true);
    };
    let summary = DbSummary::decode(&db_raw)?;
    let owner = UserId::new(summary.owner_user_id);
    let user_key = user_summary_key(org_id.get(), owner.get(), 0);
    let org_key = org_summary_key(org_id.get(), 0);
    let fetched = read_many(backend, &[user_key.to_vec(), org_key.to_vec()], ts, budget).await?;
    let user = decode_opt(fetched.get(user_key.as_slice()), UserSpaceSummary::decode)?;
    let org = decode_opt(fetched.get(org_key.as_slice()), OrgSpaceSummary::decode)?;
    Ok(
      user.data_byte <= org.data_byte
        && user.meta_byte <= org.meta_byte
        && user.table_cnt <= org.table_cnt
        && user.obj_cnt <= org.obj_cnt,
    )
  }

  /// Targeted single-database summary rewrite for management repair.
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout, corruption or backend failures.
  #[allow(clippy::too_many_arguments)]
  pub async fn recompute_db_summary(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    db_id: DatabaseId,
    at_hour: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<DbSummary>> {
    let Some(mut summary) = self
      .read_db_summary(target, org_id, db_id, budget, abort)
      .await?
    else {
      return Ok(None);
    };
    summary.as_of_hour = summary.as_of_hour.max(at_hour);
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let ts = backend.tso().await?;
    let key = db_summary_key(org_id.get(), db_id.get());
    commit_mutation_li_at(
      backend,
      ts,
      vec![MutationEntry::put(key.as_slice(), &summary.encode())],
      key.as_slice(),
      budget,
      REQUEST_SOURCE,
    )
    .await
    .map_err(Error::Kv)?;
    Ok(Some(summary))
  }
}

fn settle_to(
  month: u32,
  at_hour: u64,
  total_before: u64,
  existing: MonthSummary,
) -> Result<MonthSummary> {
  let start = month_start_hour(month);
  let mut summary = existing;
  if summary.settled_until_hour < start {
    summary.settled_until_hour = start;
  }
  summary.accrue_until(total_before, at_hour)?;
  Ok(summary)
}
