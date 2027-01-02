//! Multi-level ancestor rollup state for sealed usage folding.

use anydb_base::TimeoutBudget;
use anydb_rel_sys::UsagePubRow;
use anydb_spi_kv::KvTxn;
use anydb_spi_type::EngineId;
use ihash::{HashMap, HashSet};

use super::{SpaceDelta, Traffic};
use crate::{
  Result,
  key::{
    GRANULARITY_LIFETIME, GRANULARITY_META_EXTRA, GRANULARITY_MONTH, GRANULARITY_MONTH_WRITE,
    SUBJECT_TENANT, encode_usage_pub_row, month_of_hour, month_start_hour, usage_pub_key,
    usage_rollup_key,
  },
  kv::TxnMutation,
  ops::{
    SubjectScope, TxnBatchMap, decode_opt_rollup, month_summary_from_rollups,
    push_month_summary_mutations, push_org_space_mutations, read_many_txn,
    try_org_space_from_rollups,
  },
  summary::{MonthSummary, OrgSpaceSummary, apply_signed_count, month_chain, settle_idle_month},
};

/// Per-hour rollup state covering one organization and all of its ancestors.
pub(super) struct OrgRollupState {
  targets: Vec<u64>,
  engine: EngineId,
  spaces: HashMap<u64, OrgSpaceSummary>,
  months: HashMap<u64, HashMap<u32, MonthSummary>>,
  month_fetched: TxnBatchMap,
  dirty: HashSet<u64>,
}

fn tenant_scope(tenant_id: u64, engine: EngineId) -> SubjectScope {
  SubjectScope {
    tenant_id,
    subject_kind: SUBJECT_TENANT,
    subject_id: tenant_id,
    engine,
  }
}

fn lifetime_pair_keys(tenant_id: u64, engine: EngineId) -> (Vec<u8>, Vec<u8>) {
  (
    usage_rollup_key(
      tenant_id,
      SUBJECT_TENANT,
      tenant_id,
      engine.get(),
      GRANULARITY_LIFETIME,
      0,
    )
    .into_vec(),
    usage_rollup_key(
      tenant_id,
      SUBJECT_TENANT,
      tenant_id,
      engine.get(),
      GRANULARITY_META_EXTRA,
      0,
    )
    .into_vec(),
  )
}

/// Batch-read parameters for [`prepare_org_rollups`].
pub(super) struct OrgRollupReq<'a> {
  pub(super) org_id: u64,
  pub(super) ancestor_ids: &'a [u64],
  pub(super) engine: EngineId,
  pub(super) hours: &'a [u64],
  pub(super) last_next_hour: u64,
  pub(super) budget: TimeoutBudget,
}

/// Batch-reads lifetime and monthly summaries for `org_id` and every ancestor.
pub(super) async fn prepare_org_rollups<T: KvTxn>(
  txn: &T,
  req: OrgRollupReq<'_>,
) -> Result<OrgRollupState> {
  let OrgRollupReq {
    org_id,
    ancestor_ids,
    engine,
    hours,
    last_next_hour,
    budget,
  } = req;
  let mut targets = Vec::with_capacity(ancestor_ids.len().saturating_add(1));
  let mut seen: HashSet<u64> = HashSet::default();
  seen.insert(org_id);
  targets.push(org_id);
  for &ancestor_id in ancestor_ids {
    if seen.insert(ancestor_id) {
      targets.push(ancestor_id);
    }
  }

  let mut read_keys = Vec::with_capacity(targets.len().saturating_mul(2));
  for &tenant_id in &targets {
    let (base_key, extra_key) = lifetime_pair_keys(tenant_id, engine);
    read_keys.push(base_key);
    read_keys.push(extra_key);
  }
  let fetched = read_many_txn(txn, &read_keys, budget).await?;

  let mut spaces: HashMap<u64, OrgSpaceSummary> = HashMap::default();
  let mut month_read_keys: HashSet<Vec<u8>> = HashSet::default();
  for &tenant_id in &targets {
    let (base_key, extra_key) = lifetime_pair_keys(tenant_id, engine);
    let space = match decode_opt_rollup(
      base_key.as_slice(),
      fetched.get(base_key.as_slice()).and_then(Option::as_deref),
    )? {
      Some(base) => try_org_space_from_rollups(
        &base,
        decode_opt_rollup(
          extra_key.as_slice(),
          fetched.get(extra_key.as_slice()).and_then(Option::as_deref),
        )?
        .as_ref(),
      )?,
      None => OrgSpaceSummary::default(),
    };
    let init_from = space.as_of_hour;
    for month in month_chain(init_from, last_next_hour)
      .into_iter()
      .chain(hours.iter().copied().map(month_of_hour))
    {
      month_read_keys.insert(
        usage_rollup_key(
          tenant_id,
          SUBJECT_TENANT,
          tenant_id,
          engine.get(),
          GRANULARITY_MONTH,
          u64::from(month),
        )
        .into_vec(),
      );
      month_read_keys.insert(
        usage_rollup_key(
          tenant_id,
          SUBJECT_TENANT,
          tenant_id,
          engine.get(),
          GRANULARITY_MONTH_WRITE,
          u64::from(month),
        )
        .into_vec(),
      );
    }
    spaces.insert(tenant_id, space);
  }
  let month_key_li: Vec<Vec<u8>> = month_read_keys.into_iter().collect();
  let month_fetched = read_many_txn(txn, &month_key_li, budget).await?;
  Ok(OrgRollupState {
    targets,
    engine,
    spaces,
    months: HashMap::default(),
    month_fetched,
    dirty: HashSet::default(),
  })
}

impl OrgRollupState {
  /// Applies one touched hour's organization delta and traffic to every target.
  pub(super) fn apply_hour(
    &mut self,
    hour: u64,
    org_delta: SpaceDelta,
    traffic: Traffic,
  ) -> Result<()> {
    let Self {
      targets,
      engine,
      spaces,
      months,
      month_fetched,
      dirty,
    } = self;
    let next_hour = hour.saturating_add(1);
    let hour_month = month_of_hour(hour);
    let cur_month_start = month_start_hour(hour_month);
    for &tenant_id in targets.iter() {
      dirty.insert(tenant_id);
      let (prev_total, from_hour, total_after) = {
        let space = spaces.entry(tenant_id).or_default();
        let prev_total = space.total_byte();
        let from_hour = space.as_of_hour;
        space.data_byte = apply_signed_count(space.data_byte, org_delta.data_byte)?;
        space.meta_byte = apply_signed_count(space.meta_byte, org_delta.meta_byte)?;
        space.org_meta_byte = apply_signed_count(space.org_meta_byte, org_delta.org_meta_byte)?;
        space.db_cnt = apply_signed_count(space.db_cnt, org_delta.db_cnt)?;
        space.table_cnt = apply_signed_count(space.table_cnt, org_delta.table_cnt)?;
        space.obj_cnt = apply_signed_count(space.obj_cnt, org_delta.obj_cnt)?;
        space.as_of_hour = space.as_of_hour.max(next_hour);
        (prev_total, from_hour, space.total_byte())
      };
      let target_months = months.entry(tenant_id).or_default();
      let scope = tenant_scope(tenant_id, *engine);
      load_month_if_absent(target_months, month_fetched, scope, hour_month)?;
      if prev_total > 0 && from_hour < next_hour {
        for month in month_chain(from_hour, next_hour) {
          if month == hour_month {
            continue;
          }
          let existing = load_or_take_month(target_months, month_fetched, scope, month)?;
          let summary = settle_idle_month(existing, month, from_hour, next_hour, prev_total)?;
          target_months.insert(month, summary);
        }
      }
      let init_until = if prev_total == 0 || from_hour == 0 {
        hour
      } else {
        from_hour.max(cur_month_start).min(hour)
      };
      let cur = target_months
        .entry(hour_month)
        .or_insert_with(|| MonthSummary {
          settled_until_hour: init_until,
          ..MonthSummary::default()
        });
      cur.settle_hour(prev_total, total_after, hour)?;
      traffic.apply(cur);
    }
    Ok(())
  }

  /// Emits space, monthly rollup and publication mutations for every dirty target.
  pub(super) fn emit_mutations(self, pub_ts: u64, out: &mut Vec<TxnMutation>) -> Result<()> {
    let Self {
      targets,
      engine,
      spaces,
      months,
      dirty,
      ..
    } = self;
    for tenant_id in targets {
      if !dirty.contains(&tenant_id) {
        continue;
      }
      if let Some(&space) = spaces.get(&tenant_id) {
        push_org_space_mutations(tenant_id, engine, space, out)?;
      }
      let Some(month_map) = months.get(&tenant_id) else {
        continue;
      };
      let mut month_li: Vec<(u32, MonthSummary)> = month_map
        .iter()
        .map(|(&month, &summary)| (month, summary))
        .collect();
      month_li.sort_unstable_by_key(|(month, _)| *month);
      for (month, summary) in month_li {
        push_month_summary_mutations(tenant_scope(tenant_id, engine), month, summary, out)?;
        let pub_row = UsagePubRow {
          tenant_id,
          period_ts: u64::from(month),
          engine_id: engine.get(),
          subject_kind: SUBJECT_TENANT,
          subject_id: tenant_id,
          manifest: summary.encode().to_vec(),
          detail: Vec::new(),
          published_ms: pub_ts,
        };
        let pub_val = encode_usage_pub_row(&pub_row)?;
        out.push(TxnMutation::put(
          usage_pub_key(
            tenant_id,
            u64::from(month),
            engine.get(),
            SUBJECT_TENANT,
            tenant_id,
          )
          .as_slice(),
          pub_val.as_slice(),
        ));
      }
    }
    Ok(())
  }
}

pub(super) fn load_month_if_absent(
  months: &mut HashMap<u32, MonthSummary>,
  fetched: &TxnBatchMap,
  scope: SubjectScope,
  month: u32,
) -> Result<()> {
  if months.contains_key(&month) {
    return Ok(());
  }
  if let Some(summary) = decode_fetched_month(fetched, scope, month)? {
    months.insert(month, summary);
  }
  Ok(())
}

pub(super) fn load_or_take_month(
  months: &mut HashMap<u32, MonthSummary>,
  fetched: &TxnBatchMap,
  scope: SubjectScope,
  month: u32,
) -> Result<Option<MonthSummary>> {
  if let Some(existing) = months.get(&month).copied() {
    return Ok(Some(existing));
  }
  decode_fetched_month(fetched, scope, month)
}

fn decode_fetched_month(
  fetched: &TxnBatchMap,
  scope: SubjectScope,
  month: u32,
) -> Result<Option<MonthSummary>> {
  let SubjectScope {
    tenant_id,
    subject_kind,
    subject_id,
    engine,
  } = scope;
  let mk = usage_rollup_key(
    tenant_id,
    subject_kind,
    subject_id,
    engine.get(),
    GRANULARITY_MONTH,
    u64::from(month),
  );
  let ek = usage_rollup_key(
    tenant_id,
    subject_kind,
    subject_id,
    engine.get(),
    GRANULARITY_MONTH_WRITE,
    u64::from(month),
  );
  let Some(base) = decode_opt_rollup(
    mk.as_slice(),
    fetched.get(mk.as_slice()).and_then(Option::as_deref),
  )?
  else {
    return Ok(None);
  };
  let extra = decode_opt_rollup(
    ek.as_slice(),
    fetched.get(ek.as_slice()).and_then(Option::as_deref),
  )?;
  Ok(Some(month_summary_from_rollups(&base, extra.as_ref())))
}
