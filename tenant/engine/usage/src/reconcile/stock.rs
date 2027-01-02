//! Shared stock delta, key pairing and ancestor propagation helpers for reconciliation.

use anydb_rel_sys::UsageRollupRow;
use anydb_spi_type::EngineId;

use super::{BottommostStockEntry, GRANULARITY_RECONCILE_WM};
use crate::{
  Error, Result,
  key::{
    GRANULARITY_LIFETIME, GRANULARITY_META_EXTRA, SUBJECT_TENANT, encode_usage_rollup_row,
    usage_rollup_key,
  },
  kv::TxnMutation,
  ops::{
    SubjectScope, TxnBatchMap, decode_rollup_pair, month_keys_for_range, push_org_space_mutations,
    settle_space_months, try_org_space_from_rollups,
  },
  summary::{DbSummary, OrgSpaceSummary},
};

pub(super) type RollupKeyPair = (Vec<u8>, Vec<u8>);
pub(super) type AncestorKeyPair = (u64, RollupKeyPair);

/// Signed stock delta of one active database, attributed to its owner and organization.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct StockDelta {
  pub(super) data: i128,
  pub(super) meta: i128,
  pub(super) obj: i128,
}

impl StockDelta {
  pub(super) fn new(entry: &BottommostStockEntry, summary: &DbSummary) -> Self {
    Self {
      data: signed_diff(entry.data_byte, summary.data_byte),
      meta: signed_diff(entry.meta_byte, summary.meta_byte),
      obj: signed_diff(entry.obj_cnt, summary.obj_cnt),
    }
  }

  pub(super) fn add(&mut self, other: Self) {
    self.data += other.data;
    self.meta += other.meta;
    self.obj += other.obj;
  }
}

/// Active (non-tombstone) database covered by one reconciliation cycle.
#[derive(Debug, Clone, Copy)]
pub(super) struct ActiveDb {
  pub(super) db_id: u64,
  pub(super) entry: BottommostStockEntry,
  pub(super) summary: DbSummary,
  pub(super) incarnation: u64,
}

/// Signed delta applied to ancestor tenant space summaries.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct AncestorDelta {
  pub(super) data: i128,
  pub(super) meta: i128,
  pub(super) obj: i128,
  pub(super) org_meta: i128,
}

#[inline]
pub(super) fn signed_diff(target: u64, current: u64) -> i128 {
  i128::from(target) - i128::from(current)
}

/// Applies a signed delta to one non-negative summary counter.
pub(super) fn apply_delta(current: u64, delta: i128) -> Result<u64> {
  let next = i128::from(current) + delta;
  if next < 0 || next > i128::from(u64::MAX) {
    return Err(Error::CorruptValue);
  }
  u64::try_from(next).map_err(|_| Error::CorruptValue)
}

/// Applies a signed delta saturating at zero and rejecting overflow past `u64::MAX`.
pub(super) fn apply_delta_floor_zero(current: u64, delta: i128) -> Result<u64> {
  let next = i128::from(current) + delta;
  if next > i128::from(u64::MAX) {
    return Err(Error::CorruptValue);
  }
  if next <= 0 {
    return Ok(0);
  }
  u64::try_from(next).map_err(|_| Error::CorruptValue)
}

/// Builds one `usage_rollup` key with `period_ts = 0`.
pub(super) fn rollup_key_vec(
  tenant_id: u64,
  subject_kind: u8,
  subject_id: u64,
  engine: EngineId,
  granularity: u8,
) -> Vec<u8> {
  usage_rollup_key(
    tenant_id,
    subject_kind,
    subject_id,
    engine.get(),
    granularity,
    0,
  )
  .into_vec()
}

/// Base and metadata-extra rollup keys of one lifetime summary.
pub(super) fn space_pair_keys(
  tenant_id: u64,
  subject_kind: u8,
  subject_id: u64,
  engine: EngineId,
) -> (Vec<u8>, Vec<u8>) {
  (
    rollup_key_vec(
      tenant_id,
      subject_kind,
      subject_id,
      engine,
      GRANULARITY_LIFETIME,
    ),
    rollup_key_vec(
      tenant_id,
      subject_kind,
      subject_id,
      engine,
      GRANULARITY_META_EXTRA,
    ),
  )
}

/// Key of the bottommost reconciliation watermark of one organization.
pub(super) fn watermark_key(tenant_id: u64, engine: EngineId) -> Vec<u8> {
  rollup_key_vec(
    tenant_id,
    SUBJECT_TENANT,
    tenant_id,
    engine,
    GRANULARITY_RECONCILE_WM,
  )
}

pub(super) const fn subject_scope(
  tenant_id: u64,
  subject_kind: u8,
  subject_id: u64,
  engine: EngineId,
) -> SubjectScope {
  SubjectScope {
    tenant_id,
    subject_kind,
    subject_id,
    engine,
  }
}

/// Stages the watermark update recording `job_id` and `as_of_hour`.
pub(super) fn push_watermark_mutation(
  tenant_id: u64,
  engine: EngineId,
  job_id: u64,
  as_of_hour: u64,
  out: &mut Vec<TxnMutation>,
) -> Result<()> {
  let key = watermark_key(tenant_id, engine);
  let row = UsageRollupRow {
    tenant_id,
    subject_kind: SUBJECT_TENANT,
    subject_id: tenant_id,
    engine_id: engine.get(),
    granularity: GRANULARITY_RECONCILE_WM,
    period_ts: 0,
    obj_cnt: 0,
    byte_cnt: 0,
    req_cnt: job_id,
    in_byte: as_of_hour,
    out_byte: 0,
    lua_cpu_ns: 0,
  };
  let val = encode_usage_rollup_row(&row)?;
  out.push(TxnMutation::put(key.as_slice(), val.as_slice()));
  Ok(())
}

/// Collects the month rollup keys that must be settled for `scope` in `[from_hour, as_of_hour)`.
pub(super) fn collect_month_keys(
  scope: SubjectScope,
  total_byte: u64,
  from_hour: u64,
  as_of_hour: u64,
  keys: &mut Vec<Vec<u8>>,
) {
  if total_byte > 0 && from_hour < as_of_hour {
    month_keys_for_range(scope, from_hour, as_of_hour, keys);
  }
}

/// Appends ancestor lifetime summary keys and returns each `(ancestor_id, pair)`.
pub(super) fn ancestor_space_keys(
  ancestor_ids: &[u64],
  engine: EngineId,
  keys: &mut Vec<Vec<u8>>,
) -> Vec<AncestorKeyPair> {
  ancestor_ids
    .iter()
    .map(|&ancestor_id| {
      let pair = space_pair_keys(ancestor_id, SUBJECT_TENANT, ancestor_id, engine);
      keys.push(pair.0.clone());
      keys.push(pair.1.clone());
      (ancestor_id, pair)
    })
    .collect()
}

/// Decodes every ancestor organization space summary from a fetched batch.
pub(super) fn decode_ancestor_spaces(
  fetched: &TxnBatchMap,
  pairs: &[AncestorKeyPair],
) -> Result<Vec<(u64, OrgSpaceSummary)>> {
  let mut out = Vec::with_capacity(pairs.len());
  for (ancestor_id, pair) in pairs {
    let space = decode_rollup_pair(fetched, pair, try_org_space_from_rollups)?.unwrap_or_default();
    out.push((*ancestor_id, space));
  }
  Ok(out)
}

/// Appends month rollup keys needed to settle every ancestor's idle hours.
pub(super) fn collect_ancestor_month_keys(
  spaces: &[(u64, OrgSpaceSummary)],
  engine: EngineId,
  as_of_hour: u64,
  keys: &mut Vec<Vec<u8>>,
) {
  for (ancestor_id, space) in spaces {
    collect_month_keys(
      subject_scope(*ancestor_id, SUBJECT_TENANT, *ancestor_id, engine),
      space.total_byte(),
      space.as_of_hour,
      as_of_hour,
      keys,
    );
  }
}

/// Settles idle months and applies signed deltas to every ancestor summary.
pub(super) fn push_ancestor_deltas(
  spaces: Vec<(u64, OrgSpaceSummary)>,
  engine: EngineId,
  delta: AncestorDelta,
  as_of_hour: u64,
  month_fetched: &TxnBatchMap,
  out: &mut Vec<TxnMutation>,
) -> Result<()> {
  for (ancestor_id, mut space) in spaces {
    let prev_total = space.total_byte();
    let from_hour = space.as_of_hour;
    if prev_total > 0 && from_hour < as_of_hour {
      settle_space_months(
        subject_scope(ancestor_id, SUBJECT_TENANT, ancestor_id, engine),
        from_hour,
        as_of_hour,
        prev_total,
        month_fetched,
        out,
      )?;
    }
    space.data_byte = apply_delta_floor_zero(space.data_byte, delta.data)?;
    space.meta_byte = apply_delta_floor_zero(space.meta_byte, delta.meta)?;
    space.obj_cnt = apply_delta_floor_zero(space.obj_cnt, delta.obj)?;
    space.org_meta_byte = apply_delta_floor_zero(space.org_meta_byte, delta.org_meta)?;
    space.as_of_hour = space.as_of_hour.max(as_of_hour);
    push_org_space_mutations(ancestor_id, engine, space, out)?;
  }
  Ok(())
}
