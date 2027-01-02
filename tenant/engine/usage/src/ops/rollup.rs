//! Rollup conversion, encoding and space-delta helpers for `ops`.

use anydb_rel_sys::UsageRollupRow;
use anydb_spi_type::EngineId;

use super::{SubjectScope, TxnBatchMap};
use crate::{
  Error, Result,
  key::{
    GRANULARITY_LIFETIME, GRANULARITY_META_EXTRA, GRANULARITY_MONTH, GRANULARITY_MONTH_WRITE,
    SUBJECT_DB, SUBJECT_TENANT, SUBJECT_USER, decode_usage_rollup_row, encode_usage_rollup_row,
    usage_rollup_key,
  },
  kv::TxnMutation,
  summary::{
    DbSummary, MonthSummary, OrgSpaceSummary, UserSpaceSummary, month_chain, settle_idle_month,
  },
};

#[inline]
fn decode_non_negative_i64(value: i64) -> Result<u64> {
  u64::try_from(value).map_err(|_| Error::CorruptValue)
}

pub(crate) fn db_summary_from_rollups(
  base: &UsageRollupRow,
  extra: Option<&UsageRollupRow>,
) -> Result<DbSummary> {
  let (meta_byte, table_cnt) = match extra {
    Some(row) => (
      decode_non_negative_i64(row.byte_cnt)?,
      decode_non_negative_i64(row.obj_cnt)?,
    ),
    None => (0, 0),
  };
  Ok(DbSummary {
    owner_user_id: base.in_byte,
    as_of_hour: base.req_cnt,
    data_byte: decode_non_negative_i64(base.byte_cnt)?,
    meta_byte,
    table_cnt,
    obj_cnt: decode_non_negative_i64(base.obj_cnt)?,
    retired_at_hour: (base.out_byte != u64::MAX).then_some(base.out_byte),
  })
}

pub(crate) fn db_summary_with_incarnation(
  base: &UsageRollupRow,
  extra: Option<&UsageRollupRow>,
) -> Result<(DbSummary, u64)> {
  Ok((
    db_summary_from_rollups(base, extra)?,
    extra.map_or(0, |row| row.req_cnt),
  ))
}

pub(crate) fn push_db_summary_with_incarnation(
  tenant_id: u64,
  db_id: u64,
  engine: EngineId,
  summary: DbSummary,
  incarnation: u64,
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
    lua_cpu_ns: 0,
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
    req_cnt: incarnation,
    in_byte: 0,
    out_byte: 0,
    lua_cpu_ns: 0,
  };
  let extra_val = encode_usage_rollup_row(&extra_row)?;
  out.push(TxnMutation::put(extra_key.as_slice(), extra_val.as_slice()));
  Ok(())
}

/// Converts lifetime and meta-extra rollup rows into a [`UserSpaceSummary`],
/// failing closed on negative signed counters.
pub fn try_user_space_from_rollups(
  base: &UsageRollupRow,
  extra: Option<&UsageRollupRow>,
) -> Result<UserSpaceSummary> {
  let (meta_byte, table_cnt) = match extra {
    Some(row) => (
      decode_non_negative_i64(row.byte_cnt)?,
      decode_non_negative_i64(row.obj_cnt)?,
    ),
    None => (0, 0),
  };
  Ok(UserSpaceSummary {
    as_of_hour: base.in_byte,
    data_byte: decode_non_negative_i64(base.byte_cnt)?,
    meta_byte,
    db_cnt: base.req_cnt,
    table_cnt,
    obj_cnt: decode_non_negative_i64(base.obj_cnt)?,
  })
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
    lua_cpu_ns: 0,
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
    lua_cpu_ns: 0,
  };
  let extra_val = encode_usage_rollup_row(&extra_row)?;
  out.push(TxnMutation::put(extra_key.as_slice(), extra_val.as_slice()));
  Ok(())
}

/// Converts lifetime and meta-extra rollup rows into an [`OrgSpaceSummary`],
/// failing closed on negative signed counters.
pub fn try_org_space_from_rollups(
  base: &UsageRollupRow,
  extra: Option<&UsageRollupRow>,
) -> Result<OrgSpaceSummary> {
  let (meta_byte, org_meta_byte, table_cnt) = match extra {
    Some(row) => (
      decode_non_negative_i64(row.byte_cnt)?,
      row.in_byte,
      decode_non_negative_i64(row.obj_cnt)?,
    ),
    None => (0, 0, 0),
  };
  Ok(OrgSpaceSummary {
    as_of_hour: base.in_byte,
    data_byte: decode_non_negative_i64(base.byte_cnt)?,
    meta_byte,
    org_meta_byte,
    db_cnt: base.req_cnt,
    table_cnt,
    obj_cnt: decode_non_negative_i64(base.obj_cnt)?,
  })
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
    lua_cpu_ns: 0,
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
    lua_cpu_ns: 0,
  };
  let extra_val = encode_usage_rollup_row(&extra_row)?;
  out.push(TxnMutation::put(extra_key.as_slice(), extra_val.as_slice()));
  Ok(())
}

/// Decodes a monthly usage summary from its primary rollup row and optional write-counter row.
pub fn month_summary_from_rollups(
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
    lua_cpu_ns: base.lua_cpu_ns,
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
    lua_cpu_ns: summary.lua_cpu_ns,
  };
  let base_val = encode_usage_rollup_row(&base_row)?;
  out.push(TxnMutation::put(base_key.as_slice(), base_val.as_slice()));

  let extra_key = usage_rollup_key(
    tenant_id,
    subject_kind,
    subject_id,
    engine.get(),
    GRANULARITY_MONTH_WRITE,
    period_ts,
  );
  let extra_row = UsageRollupRow {
    tenant_id,
    subject_kind,
    subject_id,
    engine_id: engine.get(),
    granularity: GRANULARITY_MONTH_WRITE,
    period_ts,
    obj_cnt: summary.write_row_cnt as i64,
    byte_cnt: 0,
    req_cnt: summary.settled_until_hour,
    in_byte: 0,
    out_byte: 0,
    lua_cpu_ns: 0,
  };
  let extra_val = encode_usage_rollup_row(&extra_row)?;
  out.push(TxnMutation::put(extra_key.as_slice(), extra_val.as_slice()));
  Ok(())
}

pub(crate) fn decode_opt_rollup(
  kv_key: &[u8],
  raw: Option<&[u8]>,
) -> Result<Option<UsageRollupRow>> {
  match raw {
    Some(bytes) => Ok(Some(decode_usage_rollup_row(kv_key, bytes)?)),
    None => Ok(None),
  }
}

/// Decodes one lifetime rollup pair from a fetched batch into its materialized summary.
pub(crate) fn decode_rollup_pair<T>(
  fetched: &TxnBatchMap,
  pair: &(Vec<u8>, Vec<u8>),
  build: impl FnOnce(&UsageRollupRow, Option<&UsageRollupRow>) -> Result<T>,
) -> Result<Option<T>> {
  let Some(base) = decode_opt_rollup(
    pair.0.as_slice(),
    fetched.get(pair.0.as_slice()).and_then(Option::as_deref),
  )?
  else {
    return Ok(None);
  };
  let extra = decode_opt_rollup(
    pair.1.as_slice(),
    fetched.get(pair.1.as_slice()).and_then(Option::as_deref),
  )?;
  Ok(Some(build(&base, extra.as_ref())?))
}

/// Subtracts one retired database summary from a user space summary.
pub(crate) fn subtract_db_from_user(space: &mut UserSpaceSummary, db: &DbSummary, settle_to: u64) {
  space.data_byte = space.data_byte.saturating_sub(db.data_byte);
  space.meta_byte = space.meta_byte.saturating_sub(db.meta_byte);
  space.db_cnt = space.db_cnt.saturating_sub(1);
  space.table_cnt = space.table_cnt.saturating_sub(db.table_cnt);
  space.obj_cnt = space.obj_cnt.saturating_sub(db.obj_cnt);
  space.as_of_hour = settle_to;
}

/// Subtracts one retired database summary from an organization space summary.
pub(crate) fn subtract_db_from_org(space: &mut OrgSpaceSummary, db: &DbSummary, settle_to: u64) {
  space.data_byte = space.data_byte.saturating_sub(db.data_byte);
  space.meta_byte = space.meta_byte.saturating_sub(db.meta_byte);
  space.db_cnt = space.db_cnt.saturating_sub(1);
  space.table_cnt = space.table_cnt.saturating_sub(db.table_cnt);
  space.obj_cnt = space.obj_cnt.saturating_sub(db.obj_cnt);
  space.as_of_hour = settle_to;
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
      GRANULARITY_MONTH_WRITE,
      u64::from(month),
    );
    let existing = decode_opt_rollup(
      base_key.as_slice(),
      existing.get(base_key.as_slice()).and_then(Option::as_deref),
    )?
    .map(|base| {
      decode_opt_rollup(
        extra_key.as_slice(),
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
