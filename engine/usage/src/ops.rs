//! O(1) summary reads, lazy monthly queries and atomic lifecycle primitives over
//! R03 `usage_rollup` (table 12) and `usage_pub` (table 13).

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, UserId};
use anydb_rel_sys::UsageRollupRow;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::EngineId;
use hio_sync::AbortToken;
use ihash::HashMap;

use crate::{
  KvUsageStore, Result, UsageTarget,
  cancel::ensure_live,
  key::{
    GRANULARITY_LIFETIME, GRANULARITY_MONTH, SUBJECT_DB, SUBJECT_TENANT, SUBJECT_USER,
    decode_usage_rollup_row, encode_usage_rollup_row, month_end_hour, usage_rollup_key,
  },
  kv::{TxnMutation, map_kv_err},
  summary::{
    DbSummary, MonthSummary, OrgSpaceSummary, UserSpaceSummary, month_chain, settle_idle_month,
  },
};

mod lifecycle;

/// Secondary granularity slot storing metadata bytes & table count alongside lifetime rollups.
pub(crate) const GRANULARITY_META_EXTRA: u8 = 4;

#[inline]
pub(crate) fn target_engine_id(target: UsageTarget) -> EngineId {
  match target {
    UsageTarget::Sys => EngineId::SYS,
    UsageTarget::Engine(id) => id,
  }
}

pub(crate) type TxnBatchMap = HashMap<Vec<u8>, Option<Vec<u8>>>;

#[derive(Debug, Clone, Copy)]
pub(crate) struct SubjectScope {
  pub(crate) tenant_id: u64,
  pub(crate) subject_kind: u8,
  pub(crate) subject_id: u64,
  pub(crate) engine: EngineId,
}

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

pub(crate) async fn read_many_txn<T: KvTxn>(
  txn: &T,
  key_li: &[Vec<u8>],
  budget: TimeoutBudget,
) -> Result<TxnBatchMap> {
  if key_li.is_empty() {
    return Ok(HashMap::default());
  }
  let deadline = budget.effective_deadline_checked()?;
  let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
  let val_li = txn
    .batch_get(&ref_li, deadline)
    .await
    .map_err(|err| map_kv_err(err, budget))?;
  let mut out = HashMap::default();
  for (key, val) in key_li.iter().cloned().zip(val_li) {
    out.insert(key, val);
  }
  Ok(out)
}

pub(crate) fn db_summary_from_rollups(
  base: &UsageRollupRow,
  extra: Option<&UsageRollupRow>,
) -> DbSummary {
  let (meta_byte, table_cnt) = extra.map_or((0, 0), |row| {
    (
      u64::try_from(row.byte_cnt.max(0)).unwrap_or(0),
      u64::try_from(row.obj_cnt.max(0)).unwrap_or(0),
    )
  });
  DbSummary {
    owner_user_id: base.in_byte,
    as_of_hour: base.req_cnt,
    data_byte: u64::try_from(base.byte_cnt.max(0)).unwrap_or(0),
    meta_byte,
    table_cnt,
    obj_cnt: u64::try_from(base.obj_cnt.max(0)).unwrap_or(0),
    retired_at_hour: (base.out_byte != u64::MAX).then_some(base.out_byte),
  }
}

pub(crate) fn push_db_summary_mutations(
  tenant_id: u64,
  db_id: u64,
  engine: EngineId,
  summary: DbSummary,
  out: &mut Vec<TxnMutation>,
) -> Result<()> {
  let base_key = usage_rollup_key(
    tenant_id,
    SUBJECT_DB,
    db_id,
    engine.get(),
    GRANULARITY_LIFETIME,
    0,
  );
  let base_row = UsageRollupRow {
    tenant_id,
    subject_kind: SUBJECT_DB,
    subject_id: db_id,
    engine_id: engine.get(),
    granularity: GRANULARITY_LIFETIME,
    period_ts: 0,
    obj_cnt: i64::try_from(summary.obj_cnt).unwrap_or(i64::MAX),
    byte_cnt: i64::try_from(summary.data_byte).unwrap_or(i64::MAX),
    req_cnt: summary.as_of_hour,
    in_byte: summary.owner_user_id,
    out_byte: summary.retired_at_hour.unwrap_or(u64::MAX),
  };
  let base_val = encode_usage_rollup_row(&base_row)?;
  out.push(TxnMutation::put(base_key.as_slice(), base_val.as_slice()));

  let extra_key = usage_rollup_key(
    tenant_id,
    SUBJECT_DB,
    db_id,
    engine.get(),
    GRANULARITY_META_EXTRA,
    0,
  );
  let extra_row = UsageRollupRow {
    tenant_id,
    subject_kind: SUBJECT_DB,
    subject_id: db_id,
    engine_id: engine.get(),
    granularity: GRANULARITY_META_EXTRA,
    period_ts: 0,
    obj_cnt: i64::try_from(summary.table_cnt).unwrap_or(i64::MAX),
    byte_cnt: i64::try_from(summary.meta_byte).unwrap_or(i64::MAX),
    req_cnt: 0,
    in_byte: 0,
    out_byte: 0,
  };
  let extra_val = encode_usage_rollup_row(&extra_row)?;
  out.push(TxnMutation::put(extra_key.as_slice(), extra_val.as_slice()));
  Ok(())
}

/// Converts lifetime and meta-extra rollup rows into a [`UserSpaceSummary`].
pub fn user_space_from_rollups(
  base: &UsageRollupRow,
  extra: Option<&UsageRollupRow>,
) -> UserSpaceSummary {
  let (meta_byte, table_cnt) = extra.map_or((0, 0), |row| {
    (
      u64::try_from(row.byte_cnt.max(0)).unwrap_or(0),
      u64::try_from(row.obj_cnt.max(0)).unwrap_or(0),
    )
  });
  UserSpaceSummary {
    as_of_hour: base.in_byte,
    data_byte: u64::try_from(base.byte_cnt.max(0)).unwrap_or(0),
    meta_byte,
    db_cnt: base.req_cnt,
    table_cnt,
    obj_cnt: u64::try_from(base.obj_cnt.max(0)).unwrap_or(0),
  }
}

pub(crate) fn push_user_space_mutations(
  tenant_id: u64,
  user_id: u64,
  engine: EngineId,
  summary: UserSpaceSummary,
  out: &mut Vec<TxnMutation>,
) -> Result<()> {
  let base_key = usage_rollup_key(
    tenant_id,
    SUBJECT_USER,
    user_id,
    engine.get(),
    GRANULARITY_LIFETIME,
    0,
  );
  let base_row = UsageRollupRow {
    tenant_id,
    subject_kind: SUBJECT_USER,
    subject_id: user_id,
    engine_id: engine.get(),
    granularity: GRANULARITY_LIFETIME,
    period_ts: 0,
    obj_cnt: i64::try_from(summary.obj_cnt).unwrap_or(i64::MAX),
    byte_cnt: i64::try_from(summary.data_byte).unwrap_or(i64::MAX),
    req_cnt: summary.db_cnt,
    in_byte: summary.as_of_hour,
    out_byte: 0,
  };
  let base_val = encode_usage_rollup_row(&base_row)?;
  out.push(TxnMutation::put(base_key.as_slice(), base_val.as_slice()));

  let extra_key = usage_rollup_key(
    tenant_id,
    SUBJECT_USER,
    user_id,
    engine.get(),
    GRANULARITY_META_EXTRA,
    0,
  );
  let extra_row = UsageRollupRow {
    tenant_id,
    subject_kind: SUBJECT_USER,
    subject_id: user_id,
    engine_id: engine.get(),
    granularity: GRANULARITY_META_EXTRA,
    period_ts: 0,
    obj_cnt: i64::try_from(summary.table_cnt).unwrap_or(i64::MAX),
    byte_cnt: i64::try_from(summary.meta_byte).unwrap_or(i64::MAX),
    req_cnt: 0,
    in_byte: 0,
    out_byte: 0,
  };
  let extra_val = encode_usage_rollup_row(&extra_row)?;
  out.push(TxnMutation::put(extra_key.as_slice(), extra_val.as_slice()));
  Ok(())
}

/// Converts lifetime and meta-extra rollup rows into an [`OrgSpaceSummary`].
pub fn org_space_from_rollups(
  base: &UsageRollupRow,
  extra: Option<&UsageRollupRow>,
) -> OrgSpaceSummary {
  let (meta_byte, org_meta_byte, table_cnt) = extra.map_or((0, 0, 0), |row| {
    (
      u64::try_from(row.byte_cnt.max(0)).unwrap_or(0),
      row.in_byte,
      u64::try_from(row.obj_cnt.max(0)).unwrap_or(0),
    )
  });
  OrgSpaceSummary {
    as_of_hour: base.in_byte,
    data_byte: u64::try_from(base.byte_cnt.max(0)).unwrap_or(0),
    meta_byte,
    org_meta_byte,
    db_cnt: base.req_cnt,
    table_cnt,
    obj_cnt: u64::try_from(base.obj_cnt.max(0)).unwrap_or(0),
  }
}

pub(crate) fn push_org_space_mutations(
  tenant_id: u64,
  engine: EngineId,
  summary: OrgSpaceSummary,
  out: &mut Vec<TxnMutation>,
) -> Result<()> {
  let base_key = usage_rollup_key(
    tenant_id,
    SUBJECT_TENANT,
    tenant_id,
    engine.get(),
    GRANULARITY_LIFETIME,
    0,
  );
  let base_row = UsageRollupRow {
    tenant_id,
    subject_kind: SUBJECT_TENANT,
    subject_id: tenant_id,
    engine_id: engine.get(),
    granularity: GRANULARITY_LIFETIME,
    period_ts: 0,
    obj_cnt: i64::try_from(summary.obj_cnt).unwrap_or(i64::MAX),
    byte_cnt: i64::try_from(summary.data_byte).unwrap_or(i64::MAX),
    req_cnt: summary.db_cnt,
    in_byte: summary.as_of_hour,
    out_byte: 0,
  };
  let base_val = encode_usage_rollup_row(&base_row)?;
  out.push(TxnMutation::put(base_key.as_slice(), base_val.as_slice()));

  let extra_key = usage_rollup_key(
    tenant_id,
    SUBJECT_TENANT,
    tenant_id,
    engine.get(),
    GRANULARITY_META_EXTRA,
    0,
  );
  let extra_row = UsageRollupRow {
    tenant_id,
    subject_kind: SUBJECT_TENANT,
    subject_id: tenant_id,
    engine_id: engine.get(),
    granularity: GRANULARITY_META_EXTRA,
    period_ts: 0,
    obj_cnt: i64::try_from(summary.table_cnt).unwrap_or(i64::MAX),
    byte_cnt: i64::try_from(summary.meta_byte).unwrap_or(i64::MAX),
    req_cnt: 0,
    in_byte: summary.org_meta_byte,
    out_byte: 0,
  };
  let extra_val = encode_usage_rollup_row(&extra_row)?;
  out.push(TxnMutation::put(extra_key.as_slice(), extra_val.as_slice()));
  Ok(())
}

pub(crate) fn month_summary_from_rollups(
  base: &UsageRollupRow,
  extra: Option<&UsageRollupRow>,
) -> MonthSummary {
  let (write_row_cnt, settled_until_hour) =
    extra.map_or((0, 0), |row| (row.obj_cnt as u64, row.req_cnt));
  let lo = u128::from(base.byte_cnt as u64);
  let hi = u128::from(base.obj_cnt as u64);
  MonthSummary {
    settled_until_hour,
    read_row_cnt: base.req_cnt,
    write_row_cnt,
    read_byte: base.in_byte,
    write_byte: base.out_byte,
    settled_byte_hour: lo | (hi << 64),
  }
}

pub(crate) fn push_month_summary_mutations(
  scope: SubjectScope,
  month: u32,
  summary: MonthSummary,
  out: &mut Vec<TxnMutation>,
) -> Result<()> {
  let SubjectScope {
    tenant_id,
    subject_kind,
    subject_id,
    engine,
  } = scope;
  let period_ts = u64::from(month);
  let lo = (summary.settled_byte_hour & u128::from(u64::MAX)) as u64;
  let hi = ((summary.settled_byte_hour >> 64) & u128::from(u64::MAX)) as u64;
  let base_key = usage_rollup_key(
    tenant_id,
    subject_kind,
    subject_id,
    engine.get(),
    GRANULARITY_MONTH,
    period_ts,
  );
  let base_row = UsageRollupRow {
    tenant_id,
    subject_kind,
    subject_id,
    engine_id: engine.get(),
    granularity: GRANULARITY_MONTH,
    period_ts,
    obj_cnt: hi as i64,
    byte_cnt: lo as i64,
    req_cnt: summary.read_row_cnt,
    in_byte: summary.read_byte,
    out_byte: summary.write_byte,
  };
  let base_val = encode_usage_rollup_row(&base_row)?;
  out.push(TxnMutation::put(base_key.as_slice(), base_val.as_slice()));

  let extra_key = usage_rollup_key(
    tenant_id,
    subject_kind,
    subject_id,
    engine.get(),
    GRANULARITY_MONTH + 1,
    period_ts,
  );
  let extra_row = UsageRollupRow {
    tenant_id,
    subject_kind,
    subject_id,
    engine_id: engine.get(),
    granularity: GRANULARITY_MONTH + 1,
    period_ts,
    obj_cnt: summary.write_row_cnt as i64,
    byte_cnt: 0,
    req_cnt: summary.settled_until_hour,
    in_byte: 0,
    out_byte: 0,
  };
  let extra_val = encode_usage_rollup_row(&extra_row)?;
  out.push(TxnMutation::put(extra_key.as_slice(), extra_val.as_slice()));
  Ok(())
}

pub(crate) fn decode_opt_rollup(raw: Option<&[u8]>) -> Result<Option<UsageRollupRow>> {
  match raw {
    Some(bytes) => Ok(Some(decode_usage_rollup_row(bytes)?)),
    None => Ok(None),
  }
}

pub(crate) fn settle_space_months(
  scope: SubjectScope,
  from_hour: u64,
  to_hour: u64,
  total_byte: u64,
  existing: &TxnBatchMap,
  out: &mut Vec<TxnMutation>,
) -> Result<()> {
  let SubjectScope {
    tenant_id,
    subject_kind,
    subject_id,
    engine,
  } = scope;
  if total_byte == 0 || from_hour >= to_hour {
    return Ok(());
  }
  for month in month_chain(from_hour, to_hour) {
    let base_key = usage_rollup_key(
      tenant_id,
      subject_kind,
      subject_id,
      engine.get(),
      GRANULARITY_MONTH,
      u64::from(month),
    );
    let extra_key = usage_rollup_key(
      tenant_id,
      subject_kind,
      subject_id,
      engine.get(),
      GRANULARITY_MONTH + 1,
      u64::from(month),
    );
    let existing = decode_opt_rollup(existing.get(base_key.as_slice()).and_then(Option::as_deref))?
      .map(|base| {
        decode_opt_rollup(
          existing
            .get(extra_key.as_slice())
            .and_then(Option::as_deref),
        )
        .map(|extra| month_summary_from_rollups(&base, extra.as_ref()))
      })
      .transpose()?;
    let summary = settle_idle_month(existing, month, from_hour, to_hour, total_byte)?;
    push_month_summary_mutations(scope, month, summary, out)?;
  }
  Ok(())
}

impl<B: KvStore + 'static> KvUsageStore<B> {
  pub(crate) async fn read_db_summary_raw(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<DbSummary>> {
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let engine = target_engine_id(target);
    let base_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_DB,
      db_id.get(),
      engine.get(),
      GRANULARITY_LIFETIME,
      0,
    );
    let extra_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_DB,
      db_id.get(),
      engine.get(),
      GRANULARITY_META_EXTRA,
      0,
    );
    let deadline = budget.effective_deadline_checked()?;
    let val_li = backend
      .batch_get(&[base_key.as_slice(), extra_key.as_slice()], None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let Some(base_raw) = val_li.first().and_then(Option::as_deref) else {
      return Ok(None);
    };
    let base = decode_usage_rollup_row(base_raw)?;
    let extra = val_li
      .get(1)
      .and_then(Option::as_deref)
      .map(decode_usage_rollup_row)
      .transpose()?;
    Ok(Some(db_summary_from_rollups(&base, extra.as_ref())))
  }

  /// Reads one visible database summary in O(1).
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
    let engine = target_engine_id(target);
    let base_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_USER,
      user_id.get(),
      engine.get(),
      GRANULARITY_LIFETIME,
      0,
    );
    let extra_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_USER,
      user_id.get(),
      engine.get(),
      GRANULARITY_META_EXTRA,
      0,
    );
    let deadline = budget.effective_deadline_checked()?;
    let val_li = backend
      .batch_get(&[base_key.as_slice(), extra_key.as_slice()], None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let Some(base_raw) = val_li.first().and_then(Option::as_deref) else {
      return Ok(None);
    };
    let base = decode_usage_rollup_row(base_raw)?;
    let extra = val_li
      .get(1)
      .and_then(Option::as_deref)
      .map(decode_usage_rollup_row)
      .transpose()?;
    Ok(Some(user_space_from_rollups(&base, extra.as_ref())))
  }

  /// Reads one organization real-time space summary in O(1).
  pub async fn read_org_space(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<OrgSpaceSummary>> {
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let engine = target_engine_id(target);
    let base_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_TENANT,
      org_id.get(),
      engine.get(),
      GRANULARITY_LIFETIME,
      0,
    );
    let extra_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_TENANT,
      org_id.get(),
      engine.get(),
      GRANULARITY_META_EXTRA,
      0,
    );
    let deadline = budget.effective_deadline_checked()?;
    let val_li = backend
      .batch_get(&[base_key.as_slice(), extra_key.as_slice()], None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let Some(base_raw) = val_li.first().and_then(Option::as_deref) else {
      return Ok(None);
    };
    let base = decode_usage_rollup_row(base_raw)?;
    let extra = val_li
      .get(1)
      .and_then(Option::as_deref)
      .map(decode_usage_rollup_row)
      .transpose()?;
    Ok(Some(org_space_from_rollups(&base, extra.as_ref())))
  }

  /// Reads one user monthly summary with lazy idle-hour accrual up to `as_of_hour`.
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
    let engine = target_engine_id(target);
    let base_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_USER,
      user_id.get(),
      engine.get(),
      GRANULARITY_MONTH,
      u64::from(month),
    );
    let extra_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_USER,
      user_id.get(),
      engine.get(),
      GRANULARITY_MONTH + 1,
      u64::from(month),
    );
    let deadline = budget.effective_deadline_checked()?;
    let val_li = backend
      .batch_get(&[base_key.as_slice(), extra_key.as_slice()], None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let Some(base_raw) = val_li.first().and_then(Option::as_deref) else {
      return Ok(None);
    };
    let base = decode_usage_rollup_row(base_raw)?;
    let extra = val_li
      .get(1)
      .and_then(Option::as_deref)
      .map(decode_usage_rollup_row)
      .transpose()?;
    let mut summary = month_summary_from_rollups(&base, extra.as_ref());
    let space = self
      .read_user_space(target, org_id, user_id, budget, abort)
      .await?
      .unwrap_or_default();
    let until = as_of_hour.min(month_end_hour(month));
    summary.accrue_until(space.total_byte(), until)?;
    Ok(Some(summary))
  }

  /// Reads one organization monthly summary with lazy idle-hour accrual.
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
    let engine = target_engine_id(target);
    let base_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_TENANT,
      org_id.get(),
      engine.get(),
      GRANULARITY_MONTH,
      u64::from(month),
    );
    let extra_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_TENANT,
      org_id.get(),
      engine.get(),
      GRANULARITY_MONTH + 1,
      u64::from(month),
    );
    let deadline = budget.effective_deadline_checked()?;
    let val_li = backend
      .batch_get(&[base_key.as_slice(), extra_key.as_slice()], None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let Some(base_raw) = val_li.first().and_then(Option::as_deref) else {
      return Ok(None);
    };
    let base = decode_usage_rollup_row(base_raw)?;
    let extra = val_li
      .get(1)
      .and_then(Option::as_deref)
      .map(decode_usage_rollup_row)
      .transpose()?;
    let mut summary = month_summary_from_rollups(&base, extra.as_ref());
    let space = self
      .read_org_space(target, org_id, budget, abort)
      .await?
      .unwrap_or_default();
    let until = as_of_hour.min(month_end_hour(month));
    summary.accrue_until(space.total_byte(), until)?;
    Ok(Some(summary))
  }
}

pub(crate) fn month_keys_for_range(
  scope: SubjectScope,
  from_hour: u64,
  to_hour: u64,
  keys: &mut Vec<Vec<u8>>,
) {
  let SubjectScope {
    tenant_id,
    subject_kind,
    subject_id,
    engine,
  } = scope;
  if from_hour >= to_hour {
    return;
  }
  for month in month_chain(from_hour, to_hour) {
    keys.push(
      usage_rollup_key(
        tenant_id,
        subject_kind,
        subject_id,
        engine.get(),
        GRANULARITY_MONTH,
        u64::from(month),
      )
      .into_vec(),
    );
    keys.push(
      usage_rollup_key(
        tenant_id,
        subject_kind,
        subject_id,
        engine.get(),
        GRANULARITY_MONTH + 1,
        u64::from(month),
      )
      .into_vec(),
    );
  }
}
