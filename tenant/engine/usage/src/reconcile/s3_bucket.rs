//! S3/KV bucket incarnation reconciliation and effective live org space reads.

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_rel_sys::{USAGE_DELTA_SCHEMA, USAGE_META_DELTA_SCHEMA};
use anydb_spi_kv::{KvStore, KvTxn};
use hio_sync::AbortToken;
use ihash::{HashMap, HashSet};

use super::{
  BottommostStockEntry,
  stock::{
    AncestorDelta, StockDelta, ancestor_space_keys, apply_delta, apply_delta_floor_zero,
    collect_ancestor_month_keys, collect_month_keys, decode_ancestor_spaces, push_ancestor_deltas,
    space_pair_keys, subject_scope,
  },
};
use crate::{
  Error, KvUsageStore, Result, UsageTarget,
  cancel::ensure_live,
  key::{
    GRANULARITY_LIFETIME, SUBJECT_DB, SUBJECT_TENANT, SUBJECT_USER, decode_usage_delta_row,
    decode_usage_meta_delta_row, decode_usage_rollup_row, tenant_table_range, usage_rollup_key,
  },
  kv::{CasAttempt, cas_commit_result, commit_txn_mutations, map_kv_err, retry_cas},
  ops::{
    UsageCtx, db_summary_with_incarnation, decode_rollup_pair, month_keys_for_range,
    push_db_summary_with_incarnation, push_org_space_mutations, push_user_space_mutations,
    read_many_txn, settle_space_months, subtract_db_from_org, subtract_db_from_user,
    target_engine_id, try_org_space_from_rollups, try_user_space_from_rollups,
  },
  summary::{DbSummary, OrgSpaceSummary, UserSpaceSummary},
};

/// One bucket incarnation stock report used for incremental S3/KV reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BucketIncarnationReport {
  /// Bucket database identifier.
  pub bucket_id: DatabaseId,
  /// Monotonic bucket incarnation isolating delete and recreate cycles.
  pub incarnation: u64,
  /// Hour at which the reported stock was observed.
  pub as_of_hour: u64,
  /// Live logical business data bytes observed for this incarnation.
  pub data_byte: u64,
  /// Live logical metadata bytes observed for this incarnation.
  pub meta_byte: u64,
  /// Live object count observed for this incarnation.
  pub obj_cnt: u64,
}

/// Outcome of reconciling or retiring one bucket incarnation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BucketReconcileOutcome {
  /// Whether the report or retirement committed summary mutations.
  pub applied: bool,
  /// Whether the report was rejected as an older incarnation.
  pub stale_incarnation: bool,
  /// Whether the report targeted an existing retired tombstone.
  pub retired: bool,
  /// Signed data byte delta applied to summary counters.
  pub data_byte_delta: i128,
  /// Signed metadata byte delta applied to summary counters.
  pub meta_byte_delta: i128,
  /// Signed object count delta applied to summary counters.
  pub obj_cnt_delta: i128,
}

impl<B: KvStore + 'static> KvUsageStore<B> {
  /// Converges one bucket incarnation into its database, owner, org and ancestor summaries.
  pub async fn reconcile_bucket_incarnation(
    &self,
    ctx: UsageCtx<'_>,
    report: BucketIncarnationReport,
  ) -> Result<BucketReconcileOutcome> {
    let UsageCtx {
      target,
      org_id,
      budget,
      abort,
    } = ctx;
    ensure_live(budget, abort)?;
    if matches!(target, UsageTarget::Sys) || report.bucket_id.get() == 0 || report.incarnation == 0
    {
      return Err(Error::InvalidUsage);
    }
    let engine = target_engine_id(target);
    let tenant_id = org_id.get();
    let backend = self.client(target)?;
    let ancestor_ids = self.load_ancestor_ids(tenant_id, budget, abort).await?;
    let ancestor_ref = &ancestor_ids;
    retry_cas(budget, |_round| async move {
      ensure_live(budget, abort)?;
      let deadline = budget.effective_deadline_checked()?;
      let txn = backend
        .begin(deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let db_pair = space_pair_keys(tenant_id, SUBJECT_DB, report.bucket_id.get(), engine);
      let db_fetched = read_many_txn(&txn, &[db_pair.0.clone(), db_pair.1.clone()], budget).await?;
      let (existing, stored_incarnation) =
        match decode_rollup_pair(&db_fetched, &db_pair, db_summary_with_incarnation)? {
          Some((summary, incarnation)) => (Some(summary), incarnation),
          None => (None, 0),
        };
      let recreating_retired = existing.is_some_and(DbSummary::is_retired);
      if let Some(summary) = existing {
        if summary.is_retired()
          && (stored_incarnation == 0 || report.incarnation <= stored_incarnation)
        {
          let _ = txn.rollback().await;
          return Ok(CasAttempt::Done(BucketReconcileOutcome {
            retired: true,
            ..BucketReconcileOutcome::default()
          }));
        }
        if report.incarnation < stored_incarnation {
          let _ = txn.rollback().await;
          return Ok(CasAttempt::Done(BucketReconcileOutcome {
            stale_incarnation: true,
            ..BucketReconcileOutcome::default()
          }));
        }
      }
      let current = existing.unwrap_or_default();
      let entry = BottommostStockEntry {
        db_id: report.bucket_id.get(),
        data_byte: report.data_byte,
        meta_byte: report.meta_byte,
        obj_cnt: report.obj_cnt,
      };
      let delta = StockDelta::new(&entry, &current);
      let owner = if recreating_retired {
        0
      } else {
        current.owner_user_id
      };
      let org_pair = space_pair_keys(tenant_id, SUBJECT_TENANT, tenant_id, engine);
      let mut space_keys = vec![org_pair.0.clone(), org_pair.1.clone()];
      let user_pair = (owner != 0).then(|| {
        let pair = space_pair_keys(tenant_id, SUBJECT_USER, owner, engine);
        space_keys.push(pair.0.clone());
        space_keys.push(pair.1.clone());
        pair
      });
      let ancestor_pairs = ancestor_space_keys(ancestor_ref, engine, &mut space_keys);
      let space_fetched = read_many_txn(&txn, &space_keys, budget).await?;
      let mut user_space = match &user_pair {
        Some(pair) => {
          decode_rollup_pair(&space_fetched, pair, try_user_space_from_rollups)?.unwrap_or_default()
        }
        None => UserSpaceSummary::default(),
      };
      let mut org_space =
        decode_rollup_pair(&space_fetched, &org_pair, try_org_space_from_rollups)?
          .unwrap_or_default();
      let ancestor_spaces = decode_ancestor_spaces(&space_fetched, &ancestor_pairs)?;

      let mut month_keys = Vec::new();
      if owner != 0 {
        collect_month_keys(
          subject_scope(tenant_id, SUBJECT_USER, owner, engine),
          user_space.total_byte(),
          user_space.as_of_hour,
          report.as_of_hour,
          &mut month_keys,
        );
      }
      collect_month_keys(
        subject_scope(tenant_id, SUBJECT_TENANT, tenant_id, engine),
        org_space.total_byte(),
        org_space.as_of_hour,
        report.as_of_hour,
        &mut month_keys,
      );
      collect_ancestor_month_keys(&ancestor_spaces, engine, report.as_of_hour, &mut month_keys);
      let month_fetched = read_many_txn(&txn, &month_keys, budget).await?;

      let mut mutation_li = Vec::new();
      if owner != 0 {
        let prev_total = user_space.total_byte();
        let from_hour = user_space.as_of_hour;
        if prev_total > 0 && from_hour < report.as_of_hour {
          settle_space_months(
            subject_scope(tenant_id, SUBJECT_USER, owner, engine),
            from_hour,
            report.as_of_hour,
            prev_total,
            &month_fetched,
            &mut mutation_li,
          )?;
        }
        user_space.data_byte = apply_delta(user_space.data_byte, delta.data)?;
        user_space.meta_byte = apply_delta(user_space.meta_byte, delta.meta)?;
        user_space.obj_cnt = apply_delta(user_space.obj_cnt, delta.obj)?;
        user_space.as_of_hour = user_space.as_of_hour.max(report.as_of_hour);
        push_user_space_mutations(tenant_id, owner, engine, user_space, &mut mutation_li)?;
      }
      let prev_total = org_space.total_byte();
      let from_hour = org_space.as_of_hour;
      if prev_total > 0 && from_hour < report.as_of_hour {
        settle_space_months(
          subject_scope(tenant_id, SUBJECT_TENANT, tenant_id, engine),
          from_hour,
          report.as_of_hour,
          prev_total,
          &month_fetched,
          &mut mutation_li,
        )?;
      }
      org_space.data_byte = apply_delta(org_space.data_byte, delta.data)?;
      org_space.meta_byte = apply_delta(org_space.meta_byte, delta.meta)?;
      org_space.obj_cnt = apply_delta(org_space.obj_cnt, delta.obj)?;
      org_space.as_of_hour = org_space.as_of_hour.max(report.as_of_hour);
      push_org_space_mutations(tenant_id, engine, org_space, &mut mutation_li)?;
      push_ancestor_deltas(
        ancestor_spaces,
        engine,
        AncestorDelta {
          data: delta.data,
          meta: delta.meta,
          obj: delta.obj,
          org_meta: 0,
        },
        report.as_of_hour,
        &month_fetched,
        &mut mutation_li,
      )?;

      let mut next = current;
      next.data_byte = report.data_byte;
      next.meta_byte = report.meta_byte;
      next.obj_cnt = report.obj_cnt;
      next.as_of_hour = next.as_of_hour.max(report.as_of_hour);
      next.retired_at_hour = None;
      if recreating_retired {
        next.owner_user_id = 0;
      }
      let next_incarnation = report.incarnation.max(stored_incarnation);
      push_db_summary_with_incarnation(
        tenant_id,
        report.bucket_id.get(),
        engine,
        next,
        next_incarnation,
        &mut mutation_li,
      )?;

      let outcome = BucketReconcileOutcome {
        applied: true,
        stale_incarnation: false,
        retired: false,
        data_byte_delta: delta.data,
        meta_byte_delta: delta.meta,
        obj_cnt_delta: delta.obj,
      };
      let result = commit_txn_mutations(backend, txn, mutation_li, budget).await;
      cas_commit_result(result, outcome)
    })
    .await
  }

  /// Retires one bucket incarnation into a tombstone, subtracting every summary.
  pub async fn retire_bucket_incarnation(
    &self,
    ctx: UsageCtx<'_>,
    bucket_id: DatabaseId,
    incarnation: u64,
    at_hour: u64,
  ) -> Result<bool> {
    let UsageCtx {
      target,
      org_id,
      budget,
      abort,
    } = ctx;
    ensure_live(budget, abort)?;
    if matches!(target, UsageTarget::Sys) || bucket_id.get() == 0 || incarnation == 0 {
      return Err(Error::InvalidUsage);
    }
    let engine = target_engine_id(target);
    let tenant_id = org_id.get();
    let backend = self.client(target)?;
    let ancestor_ids = self.load_ancestor_ids(tenant_id, budget, abort).await?;
    let ancestor_ref = &ancestor_ids;
    retry_cas(budget, |_round| async move {
      ensure_live(budget, abort)?;
      let deadline = budget.effective_deadline_checked()?;
      let txn = backend
        .begin(deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let db_pair = space_pair_keys(tenant_id, SUBJECT_DB, bucket_id.get(), engine);
      let db_fetched = read_many_txn(&txn, &[db_pair.0.clone(), db_pair.1.clone()], budget).await?;
      let Some((mut db_summary, stored_incarnation)) =
        decode_rollup_pair(&db_fetched, &db_pair, db_summary_with_incarnation)?
      else {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done(false));
      };
      if db_summary.is_retired() || incarnation < stored_incarnation {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done(false));
      }
      let next_incarnation = incarnation.max(stored_incarnation);
      let org_keys = space_pair_keys(tenant_id, SUBJECT_TENANT, tenant_id, engine);
      let mut space_keys = vec![org_keys.0.clone(), org_keys.1.clone()];
      let user_pair = (db_summary.owner_user_id != 0).then(|| {
        let pair = space_pair_keys(tenant_id, SUBJECT_USER, db_summary.owner_user_id, engine);
        space_keys.push(pair.0.clone());
        space_keys.push(pair.1.clone());
        pair
      });
      let ancestor_pairs = ancestor_space_keys(ancestor_ref, engine, &mut space_keys);
      let space_fetched = read_many_txn(&txn, &space_keys, budget).await?;
      let mut user_space = match &user_pair {
        Some(pair) => {
          decode_rollup_pair(&space_fetched, pair, try_user_space_from_rollups)?.unwrap_or_default()
        }
        None => UserSpaceSummary::default(),
      };
      let mut org_space =
        decode_rollup_pair(&space_fetched, &org_keys, try_org_space_from_rollups)?
          .unwrap_or_default();
      let ancestor_spaces = decode_ancestor_spaces(&space_fetched, &ancestor_pairs)?;

      let settle_to = at_hour.max(db_summary.as_of_hour);
      let mut month_keys = Vec::new();
      if db_summary.owner_user_id != 0 {
        month_keys_for_range(
          subject_scope(tenant_id, SUBJECT_USER, db_summary.owner_user_id, engine),
          user_space.as_of_hour,
          settle_to,
          &mut month_keys,
        );
      }
      month_keys_for_range(
        subject_scope(tenant_id, SUBJECT_TENANT, tenant_id, engine),
        org_space.as_of_hour,
        settle_to,
        &mut month_keys,
      );
      for (ancestor_id, space) in &ancestor_spaces {
        month_keys_for_range(
          subject_scope(*ancestor_id, SUBJECT_TENANT, *ancestor_id, engine),
          space.as_of_hour,
          settle_to,
          &mut month_keys,
        );
      }
      let month_fetched = read_many_txn(&txn, &month_keys, budget).await?;

      let mut mutation_li = Vec::new();
      if db_summary.owner_user_id != 0 {
        settle_space_months(
          subject_scope(tenant_id, SUBJECT_USER, db_summary.owner_user_id, engine),
          user_space.as_of_hour,
          settle_to,
          user_space.total_byte(),
          &month_fetched,
          &mut mutation_li,
        )?;
        subtract_db_from_user(&mut user_space, &db_summary, settle_to);
        push_user_space_mutations(
          tenant_id,
          db_summary.owner_user_id,
          engine,
          user_space,
          &mut mutation_li,
        )?;
      }
      settle_space_months(
        subject_scope(tenant_id, SUBJECT_TENANT, tenant_id, engine),
        org_space.as_of_hour,
        settle_to,
        org_space.total_byte(),
        &month_fetched,
        &mut mutation_li,
      )?;
      subtract_db_from_org(&mut org_space, &db_summary, settle_to);
      push_org_space_mutations(tenant_id, engine, org_space, &mut mutation_li)?;
      for (ancestor_id, mut space) in ancestor_spaces {
        settle_space_months(
          subject_scope(ancestor_id, SUBJECT_TENANT, ancestor_id, engine),
          space.as_of_hour,
          settle_to,
          space.total_byte(),
          &month_fetched,
          &mut mutation_li,
        )?;
        subtract_db_from_org(&mut space, &db_summary, settle_to);
        push_org_space_mutations(ancestor_id, engine, space, &mut mutation_li)?;
      }

      db_summary.data_byte = 0;
      db_summary.meta_byte = 0;
      db_summary.table_cnt = 0;
      db_summary.obj_cnt = 0;
      db_summary.retired_at_hour = Some(settle_to);
      db_summary.as_of_hour = settle_to;
      push_db_summary_with_incarnation(
        tenant_id,
        bucket_id.get(),
        engine,
        db_summary,
        next_incarnation,
        &mut mutation_li,
      )?;
      let result = commit_txn_mutations(backend, txn, mutation_li, budget).await;
      cas_commit_result(result, true)
    })
    .await
  }

  /// Combines materialized organization stock with unsealed live delta rows.
  pub async fn read_effective_org_space(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<OrgSpaceSummary> {
    ensure_live(budget, abort)?;
    let mut space = self
      .read_org_space(target, org_id, budget, abort)
      .await?
      .unwrap_or_default();
    let engine = target_engine_id(target);
    let as_of_hour = space.as_of_hour;
    let mut data_by_db: HashMap<u64, i128> = HashMap::default();
    let mut candidate_dbs: HashSet<u64> = HashSet::default();
    let delta_range = tenant_table_range(org_id.get(), &USAGE_DELTA_SCHEMA);
    self
      .scan_stream(target, &delta_range, budget, abort, |row| {
        let decoded = decode_usage_delta_row(row.key.as_slice(), row.value.as_slice())?;
        if decoded.tenant_id != org_id.get()
          || decoded.engine_id != engine.get()
          || decoded.sealed
          || decoded.hour_ts < as_of_hour
          || decoded.subject_kind != SUBJECT_DB
        {
          return Ok(());
        }
        let entry = data_by_db.entry(decoded.subject_id).or_insert(0);
        *entry += i128::from(decoded.byte_cnt);
        if decoded.subject_id != 0 {
          candidate_dbs.insert(decoded.subject_id);
        }
        Ok(())
      })
      .await?;
    let mut meta_by_db: HashMap<u64, (i128, i128)> = HashMap::default();
    let mut org_meta_delta = 0_i128;
    let mut org_obj_delta = 0_i128;
    let meta_range = tenant_table_range(org_id.get(), &USAGE_META_DELTA_SCHEMA);
    self
      .scan_stream(target, &meta_range, budget, abort, |row| {
        let decoded = decode_usage_meta_delta_row(row.key.as_slice(), row.value.as_slice())?;
        if decoded.tenant_id != org_id.get() || decoded.sealed || decoded.hour_ts < as_of_hour {
          return Ok(());
        }
        if decoded.resource_id == 0 {
          org_meta_delta += i128::from(decoded.byte_cnt);
          org_obj_delta += i128::from(decoded.obj_cnt);
        } else {
          let entry = meta_by_db.entry(decoded.resource_id).or_insert((0, 0));
          entry.0 += i128::from(decoded.byte_cnt);
          entry.1 += i128::from(decoded.obj_cnt);
          candidate_dbs.insert(decoded.resource_id);
        }
        Ok(())
      })
      .await?;
    let mut retired: HashSet<u64> = HashSet::default();
    if !candidate_dbs.is_empty() {
      let backend = self.client(target)?;
      let deadline = budget.effective_deadline_checked()?;
      let db_ids: Vec<u64> = candidate_dbs.into_iter().collect();
      for chunk in db_ids.chunks(256) {
        let key_li: Vec<Vec<u8>> = chunk
          .iter()
          .map(|&db_id| {
            usage_rollup_key(
              org_id.get(),
              SUBJECT_DB,
              db_id,
              engine.get(),
              GRANULARITY_LIFETIME,
              0,
            )
            .into_vec()
          })
          .collect();
        let key_refs: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
        let val_li = backend
          .batch_get(&key_refs, None, deadline)
          .await
          .map_err(|err| map_kv_err(err, budget))?;
        for ((&db_id, key), value) in chunk.iter().zip(&key_li).zip(val_li) {
          let Some(raw) = value else {
            continue;
          };
          let row = decode_usage_rollup_row(key.as_slice(), raw.as_slice())?;
          if row.out_byte != u64::MAX {
            retired.insert(db_id);
          }
        }
      }
    }
    let mut net_data = 0_i128;
    for (&db_id, &delta) in &data_by_db {
      if db_id == 0 || !retired.contains(&db_id) {
        net_data += delta;
      }
    }
    let mut net_meta = 0_i128;
    let mut net_obj = org_obj_delta;
    for (&db_id, &(meta_delta, obj_delta)) in &meta_by_db {
      if !retired.contains(&db_id) {
        net_meta += meta_delta;
        net_obj += obj_delta;
      }
    }
    space.data_byte = apply_delta_floor_zero(space.data_byte, net_data)?;
    space.meta_byte = apply_delta_floor_zero(space.meta_byte, net_meta)?;
    space.org_meta_byte = apply_delta_floor_zero(space.org_meta_byte, org_meta_delta)?;
    space.obj_cnt = apply_delta_floor_zero(space.obj_cnt, net_obj)?;
    Ok(space)
  }
}
