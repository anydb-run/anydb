//! Bottommost compaction stock reconciliation and targeted prefix stock recalculation.
//!
//! Reconciliation converges the materialized database, user and organization stock
//! summaries onto one authoritative bottommost compaction report, while targeted
//! prefix recalculation rebuilds a single database's stock from a bounded key range.

use anydb_base::{DatabaseId, KeyRange, MetaUsageDelta, RawUsageDelta};
use anydb_spi_kv::{KeyRange as SpiKeyRange, KvStore, KvTxn};
use hio_exec::yield_now;
use ihash::{HashMap, HashSet};
use ordkey::next_key;

mod s3_bucket;
mod stock;
pub use s3_bucket::{BucketIncarnationReport, BucketReconcileOutcome};
use stock::{
  ActiveDb, AncestorDelta, StockDelta, ancestor_space_keys, apply_delta,
  collect_ancestor_month_keys, collect_month_keys, decode_ancestor_spaces, push_ancestor_deltas,
  push_watermark_mutation, signed_diff, space_pair_keys, subject_scope, watermark_key,
};

use crate::{
  Error, KvUsageStore, Result, UsageTarget,
  cancel::ensure_live,
  key::{SUBJECT_DB, SUBJECT_TENANT, SUBJECT_USER, UsageRollupGranularity},
  kv::{
    CasAttempt, TxnMutation, cas_commit_result, commit_txn_mutations, map_kv_err, retry_cas,
    snapshot_ts,
  },
  ops::{
    UsageCtx, db_summary_with_incarnation, decode_opt_rollup, decode_rollup_pair,
    push_db_summary_with_incarnation, push_org_space_mutations, push_user_space_mutations,
    read_many_txn, settle_space_months, target_engine_id, try_org_space_from_rollups,
    try_user_space_from_rollups,
  },
  summary::{DbSummary, UserSpaceSummary},
};

/// Rollup granularity storing the last reconciled bottommost job watermark.
///
/// The watermark row lives under `SUBJECT_TENANT` with `period_ts = 0`, keeps the last
/// reconciled `job_id` in `req_cnt` and its `as_of_hour` in `in_byte`.
pub const GRANULARITY_RECONCILE_WM: u8 = UsageRollupGranularity::ReconcileWatermark.as_u8();
/// Rows fetched per page of one bounded prefix recalculation scan.
const PREFIX_SCAN_PAGE_CNT: usize = 256;

/// Stock of one database observed by one bottommost compaction output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BottommostStockEntry {
  /// Database owning the metered space.
  pub db_id: u64,
  /// Live logical business data bytes observed in the bottommost output.
  pub data_byte: u64,
  /// Live logical metadata bytes observed in the bottommost output.
  pub meta_byte: u64,
  /// Live business entries / objects observed in the bottommost output.
  pub obj_cnt: u64,
}

/// Bottommost compaction stock report covering one organization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BottommostStockReport<'a> {
  /// Compaction job that produced the report; `0` is rejected.
  pub job_id: u64,
  /// Whether `entries` covers the complete bottommost stock rather than a partial sample.
  pub full_bottommost_coverage: bool,
  /// Hour at which the reported stock was observed.
  pub as_of_hour: u64,
  /// Per-database stock entries covered by the report.
  pub entries: &'a [BottommostStockEntry],
  /// Organization-level directory metadata bytes when the report also metered them.
  pub org_meta_byte: Option<u64>,
}

/// Result statistics of one bottommost stock reconciliation cycle.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReconcileOutcome {
  /// Whether this cycle committed a new watermark and applied its stock.
  pub applied: bool,
  /// Number of active database summaries rewritten by this cycle.
  pub adjusted_db_cnt: usize,
  /// Signed total data byte adjustment applied to the organization summary.
  pub data_byte_delta: i128,
  /// Signed total metadata byte adjustment, including organization metadata bytes.
  pub meta_byte_delta: i128,
  /// Signed total object count adjustment applied to the organization summary.
  pub obj_cnt_delta: i128,
}

/// Entry role reported by a targeted prefix recalculation classifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrefixStockKind {
  /// Business payload entry counted into `data_byte` and `obj_cnt`.
  Data,
  /// Catalog or structural metadata entry counted into `meta_byte`.
  Meta,
}

/// Parameters for recalculating one database's stock from a bounded key prefix.
#[derive(Debug, Clone, Copy)]
pub struct PrefixRecalcReq<'a> {
  /// Database owning the scanned key range.
  pub db_id: DatabaseId,
  /// Bounded key range to scan and classify.
  pub prefix_range: &'a KeyRange,
  /// Settlement hour watermark applied when `apply_reconcile` is `true`.
  pub as_of_hour: u64,
  /// Commits recalculated totals into materialized stock when `true`; dry-runs otherwise.
  pub apply_reconcile: bool,
}

/// Outcome of one targeted prefix stock recalculation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PrefixRecalcReport {
  /// Database whose stock was recalculated.
  pub db_id: DatabaseId,
  /// Number of scanned keys inside the prefix, metered or not.
  pub scanned_key_cnt: u64,
  /// Recalculated live business data bytes.
  pub data_byte: u64,
  /// Recalculated live metadata bytes.
  pub meta_byte: u64,
  /// Recalculated live business entry / object count.
  pub obj_cnt: u64,
  /// Data bytes recorded in the database summary before this call.
  pub prev_data_byte: u64,
  /// Metadata bytes recorded in the database summary before this call.
  pub prev_meta_byte: u64,
  /// Object count recorded in the database summary before this call.
  pub prev_obj_cnt: u64,
  /// Whether the recalculated stock was committed to the summaries.
  pub applied: bool,
}

/// Converts namespace byte totals into the raw and metadata usage deltas of one recalculation.
///
/// `data_bytes` becomes the signed storage byte delta, `write_rows` becomes both the written
/// row count and the written object descriptor count, and the two metadata byte totals are
/// summed into the metadata byte delta.
#[must_use]
pub fn namespace_bytes_to_usage_deltas(
  data_bytes: i64,
  catalog_meta_bytes: i64,
  obj_meta_bytes: i64,
  write_rows: i64,
) -> (RawUsageDelta, MetaUsageDelta) {
  let row_cnt = u64::try_from(write_rows).unwrap_or(0);
  let raw = RawUsageDelta::new(0, row_cnt, data_bytes);
  let meta = MetaUsageDelta::new(
    catalog_meta_bytes.saturating_add(obj_meta_bytes),
    0,
    0,
    write_rows.max(0),
  );
  (raw, meta)
}

impl<B: KvStore + 'static> KvUsageStore<B> {
  /// Converges database, user and organization stock summaries onto one bottommost report.
  ///
  /// The cycle is idempotent across replays: the report `job_id` must exceed the stored
  /// watermark before any summary is rewritten.
  pub async fn reconcile_bottommost_stock(
    &self,
    ctx: UsageCtx<'_>,
    report: BottommostStockReport<'_>,
  ) -> Result<ReconcileOutcome> {
    let UsageCtx {
      target,
      org_id,
      budget,
      abort,
    } = ctx;
    ensure_live(budget, abort)?;
    if matches!(target, UsageTarget::Sys) || report.job_id == 0 {
      return Err(Error::InvalidUsage);
    }
    if !report.full_bottommost_coverage {
      return Ok(ReconcileOutcome::default());
    }
    let mut seen: HashSet<u64> = HashSet::default();
    for entry in report.entries {
      if !seen.insert(entry.db_id) {
        return Err(Error::InvalidUsage);
      }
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

      let wm_key = watermark_key(tenant_id, engine);
      let mut read_keys = Vec::with_capacity(1 + report.entries.len() * 2);
      read_keys.push(wm_key.clone());
      for entry in report.entries {
        let pair = space_pair_keys(tenant_id, SUBJECT_DB, entry.db_id, engine);
        read_keys.push(pair.0);
        read_keys.push(pair.1);
      }
      let fetched = read_many_txn(&txn, &read_keys, budget).await?;
      let wm_row = decode_opt_rollup(
        wm_key.as_slice(),
        fetched.get(wm_key.as_slice()).and_then(Option::as_deref),
      )?;
      if report.job_id <= wm_row.map_or(0, |row| row.req_cnt) {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done(ReconcileOutcome::default()));
      }

      let mut active_li: Vec<ActiveDb> = Vec::with_capacity(report.entries.len());
      for entry in report.entries {
        let pair = space_pair_keys(tenant_id, SUBJECT_DB, entry.db_id, engine);
        let (summary, incarnation) =
          match decode_rollup_pair(&fetched, &pair, db_summary_with_incarnation)? {
            Some(pair) => pair,
            None if entry.data_byte > 0 || entry.meta_byte > 0 || entry.obj_cnt > 0 => {
              (DbSummary::default(), 0)
            }
            None => continue,
          };
        if summary.is_retired() {
          continue;
        }
        active_li.push(ActiveDb {
          db_id: entry.db_id,
          entry: *entry,
          summary,
          incarnation,
        });
      }

      let mut owner_set: HashSet<u64> = HashSet::default();
      for db in &active_li {
        if db.summary.owner_user_id != 0 {
          owner_set.insert(db.summary.owner_user_id);
        }
      }
      let org_pair = space_pair_keys(tenant_id, SUBJECT_TENANT, tenant_id, engine);
      let mut space_keys = Vec::with_capacity(owner_set.len() * 2 + 2 + ancestor_ref.len() * 2);
      for &owner in &owner_set {
        let pair = space_pair_keys(tenant_id, SUBJECT_USER, owner, engine);
        space_keys.push(pair.0);
        space_keys.push(pair.1);
      }
      space_keys.push(org_pair.0.clone());
      space_keys.push(org_pair.1.clone());
      let ancestor_pairs = ancestor_space_keys(ancestor_ref, engine, &mut space_keys);
      let space_fetched = read_many_txn(&txn, &space_keys, budget).await?;

      let mut user_map: HashMap<u64, UserSpaceSummary> = HashMap::default();
      for &owner in &owner_set {
        let pair = space_pair_keys(tenant_id, SUBJECT_USER, owner, engine);
        let space = decode_rollup_pair(&space_fetched, &pair, try_user_space_from_rollups)?
          .unwrap_or_default();
        user_map.insert(owner, space);
      }
      let mut org_space =
        decode_rollup_pair(&space_fetched, &org_pair, try_org_space_from_rollups)?
          .unwrap_or_default();
      let ancestor_spaces = decode_ancestor_spaces(&space_fetched, &ancestor_pairs)?;

      let mut owner_delta: HashMap<u64, StockDelta> = HashMap::default();
      let mut org_delta = StockDelta::default();
      let mut db_li: Vec<(ActiveDb, StockDelta)> = Vec::with_capacity(active_li.len());
      for db in &active_li {
        let delta = StockDelta::new(&db.entry, &db.summary);
        if db.summary.owner_user_id != 0 {
          owner_delta
            .entry(db.summary.owner_user_id)
            .or_default()
            .add(delta);
        }
        org_delta.add(delta);
        db_li.push((*db, delta));
      }
      let org_meta_delta = report
        .org_meta_byte
        .map_or(0, |target| signed_diff(target, org_space.org_meta_byte));
      let org_touched = !active_li.is_empty() || report.org_meta_byte.is_some();

      let mut month_keys: Vec<Vec<u8>> = Vec::new();
      for &owner in &owner_set {
        let space = user_map.get(&owner).copied().unwrap_or_default();
        collect_month_keys(
          subject_scope(tenant_id, SUBJECT_USER, owner, engine),
          space.total_byte(),
          space.as_of_hour,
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

      let mut mutation_li: Vec<TxnMutation> = Vec::new();
      let mut adjusted_db_cnt = 0_usize;
      for (db, _delta) in db_li {
        adjusted_db_cnt = adjusted_db_cnt.saturating_add(1);
        let mut next = db.summary;
        next.data_byte = db.entry.data_byte;
        next.meta_byte = db.entry.meta_byte;
        next.obj_cnt = db.entry.obj_cnt;
        next.as_of_hour = next.as_of_hour.max(report.as_of_hour);
        push_db_summary_with_incarnation(
          tenant_id,
          db.db_id,
          engine,
          next,
          db.incarnation,
          &mut mutation_li,
        )?;
      }

      for &owner in &owner_set {
        let Some(mut space) = user_map.remove(&owner) else {
          continue;
        };
        let prev_total = space.total_byte();
        let from_hour = space.as_of_hour;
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
        if let Some(delta) = owner_delta.get(&owner) {
          space.data_byte = apply_delta(space.data_byte, delta.data)?;
          space.meta_byte = apply_delta(space.meta_byte, delta.meta)?;
          space.obj_cnt = apply_delta(space.obj_cnt, delta.obj)?;
        }
        space.as_of_hour = space.as_of_hour.max(report.as_of_hour);
        push_user_space_mutations(tenant_id, owner, engine, space, &mut mutation_li)?;
      }

      if org_touched {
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
        org_space.data_byte = apply_delta(org_space.data_byte, org_delta.data)?;
        org_space.meta_byte = apply_delta(org_space.meta_byte, org_delta.meta)?;
        org_space.obj_cnt = apply_delta(org_space.obj_cnt, org_delta.obj)?;
        if let Some(target) = report.org_meta_byte {
          org_space.org_meta_byte = target;
        }
        org_space.as_of_hour = org_space.as_of_hour.max(report.as_of_hour);
        push_org_space_mutations(tenant_id, engine, org_space, &mut mutation_li)?;
        push_ancestor_deltas(
          ancestor_spaces,
          engine,
          AncestorDelta {
            data: org_delta.data,
            meta: org_delta.meta,
            obj: org_delta.obj,
            org_meta: org_meta_delta,
          },
          report.as_of_hour,
          &month_fetched,
          &mut mutation_li,
        )?;
      }

      push_watermark_mutation(
        tenant_id,
        engine,
        report.job_id,
        report.as_of_hour,
        &mut mutation_li,
      )?;
      let outcome = ReconcileOutcome {
        applied: true,
        adjusted_db_cnt,
        data_byte_delta: org_delta.data,
        meta_byte_delta: org_delta.meta + org_meta_delta,
        obj_cnt_delta: org_delta.obj,
      };
      let result = commit_txn_mutations(backend, txn, mutation_li, budget).await;
      cas_commit_result(result, outcome)
    })
    .await
  }

  /// Recalculates one database's stock from a bounded key prefix.
  ///
  /// The scan reads at one snapshot in `O(1)` memory, streaming fixed-size pages and
  /// classifying each pair. A dry run (`apply_reconcile = false`) reports the recalculated
  /// stock without committing.
  pub async fn recalculate_prefix_stock<F>(
    &self,
    ctx: UsageCtx<'_>,
    req: PrefixRecalcReq<'_>,
    mut classify: F,
  ) -> Result<PrefixRecalcReport>
  where
    F: FnMut(&[u8], &[u8]) -> Option<PrefixStockKind>,
  {
    let UsageCtx {
      target,
      org_id,
      budget,
      abort,
    } = ctx;
    let PrefixRecalcReq {
      db_id,
      prefix_range,
      as_of_hour,
      apply_reconcile,
    } = req;
    ensure_live(budget, abort)?;
    if matches!(target, UsageTarget::Sys) {
      return Err(Error::InvalidUsage);
    }
    let Some((mut cursor, end)) = prefix_range.try_to_kv_bounds() else {
      return Err(Error::InvalidUsage);
    };
    if cursor.is_empty() || end.is_empty() || cursor >= end {
      return Err(Error::InvalidUsage);
    }
    let backend = self.client(target)?;
    let ts = snapshot_ts(backend, budget).await?;
    let mut scanned_key_cnt = 0_u64;
    let mut data_byte = 0_u64;
    let mut meta_byte = 0_u64;
    let mut obj_cnt = 0_u64;
    loop {
      ensure_live(budget, abort)?;
      if cursor >= end {
        break;
      }
      let deadline = budget.effective_deadline_checked()?;
      let scan_range = SpiKeyRange::forward(cursor.clone(), end.clone(), PREFIX_SCAN_PAGE_CNT);
      let pair_li = backend
        .scan(&scan_range, Some(ts), deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      if pair_li.is_empty() {
        break;
      }
      for pair in &pair_li {
        scanned_key_cnt = scanned_key_cnt.saturating_add(1);
        let bytes = (pair.key.len() as u64).saturating_add(pair.val.len() as u64);
        match classify(&pair.key, &pair.val) {
          Some(PrefixStockKind::Data) => {
            data_byte = data_byte.saturating_add(bytes);
            obj_cnt = obj_cnt.saturating_add(1);
          }
          Some(PrefixStockKind::Meta) => {
            meta_byte = meta_byte.saturating_add(bytes);
          }
          None => {}
        }
      }
      if pair_li.len() < PREFIX_SCAN_PAGE_CNT {
        break;
      }
      let Some(last) = pair_li.last() else {
        break;
      };
      cursor = next_key(&last.key);
      yield_now().await;
    }

    let existing = self
      .read_db_summary_raw(target, org_id, db_id, budget, abort)
      .await?;
    let prev = existing.unwrap_or_default();
    let report = PrefixRecalcReport {
      db_id,
      scanned_key_cnt,
      data_byte,
      meta_byte,
      obj_cnt,
      prev_data_byte: prev.data_byte,
      prev_meta_byte: prev.meta_byte,
      prev_obj_cnt: prev.obj_cnt,
      applied: false,
    };
    if !apply_reconcile {
      return Ok(report);
    }

    let engine = target_engine_id(target);
    let tenant_id = org_id.get();
    let ancestor_ids = self.load_ancestor_ids(tenant_id, budget, abort).await?;
    let ancestor_ref = &ancestor_ids;
    let applied = retry_cas(budget, |_round| async move {
      ensure_live(budget, abort)?;
      let deadline = budget.effective_deadline_checked()?;
      let txn = backend
        .begin(deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let db_pair = space_pair_keys(tenant_id, SUBJECT_DB, db_id.get(), engine);
      let db_fetched = read_many_txn(&txn, &[db_pair.0.clone(), db_pair.1.clone()], budget).await?;
      let Some((mut db_summary, incarnation)) =
        decode_rollup_pair(&db_fetched, &db_pair, db_summary_with_incarnation)?
      else {
        let _ = txn.rollback().await;
        return Err(Error::InvalidUsage);
      };
      if db_summary.is_retired() {
        let _ = txn.rollback().await;
        return Err(Error::InvalidUsage);
      }
      let owner = db_summary.owner_user_id;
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

      let data_delta = signed_diff(data_byte, db_summary.data_byte);
      let meta_delta = signed_diff(meta_byte, db_summary.meta_byte);
      let obj_delta = signed_diff(obj_cnt, db_summary.obj_cnt);

      let mut month_keys: Vec<Vec<u8>> = Vec::new();
      if owner != 0 {
        collect_month_keys(
          subject_scope(tenant_id, SUBJECT_USER, owner, engine),
          user_space.total_byte(),
          user_space.as_of_hour,
          as_of_hour,
          &mut month_keys,
        );
      }
      collect_month_keys(
        subject_scope(tenant_id, SUBJECT_TENANT, tenant_id, engine),
        org_space.total_byte(),
        org_space.as_of_hour,
        as_of_hour,
        &mut month_keys,
      );
      collect_ancestor_month_keys(&ancestor_spaces, engine, as_of_hour, &mut month_keys);
      let month_fetched = read_many_txn(&txn, &month_keys, budget).await?;

      let mut mutation_li: Vec<TxnMutation> = Vec::new();
      if owner != 0 {
        let prev_total = user_space.total_byte();
        let from_hour = user_space.as_of_hour;
        if prev_total > 0 && from_hour < as_of_hour {
          settle_space_months(
            subject_scope(tenant_id, SUBJECT_USER, owner, engine),
            from_hour,
            as_of_hour,
            prev_total,
            &month_fetched,
            &mut mutation_li,
          )?;
        }
        user_space.data_byte = apply_delta(user_space.data_byte, data_delta)?;
        user_space.meta_byte = apply_delta(user_space.meta_byte, meta_delta)?;
        user_space.obj_cnt = apply_delta(user_space.obj_cnt, obj_delta)?;
        user_space.as_of_hour = user_space.as_of_hour.max(as_of_hour);
        push_user_space_mutations(tenant_id, owner, engine, user_space, &mut mutation_li)?;
      }
      let prev_total = org_space.total_byte();
      let from_hour = org_space.as_of_hour;
      if prev_total > 0 && from_hour < as_of_hour {
        settle_space_months(
          subject_scope(tenant_id, SUBJECT_TENANT, tenant_id, engine),
          from_hour,
          as_of_hour,
          prev_total,
          &month_fetched,
          &mut mutation_li,
        )?;
      }
      org_space.data_byte = apply_delta(org_space.data_byte, data_delta)?;
      org_space.meta_byte = apply_delta(org_space.meta_byte, meta_delta)?;
      org_space.obj_cnt = apply_delta(org_space.obj_cnt, obj_delta)?;
      org_space.as_of_hour = org_space.as_of_hour.max(as_of_hour);
      push_org_space_mutations(tenant_id, engine, org_space, &mut mutation_li)?;
      push_ancestor_deltas(
        ancestor_spaces,
        engine,
        AncestorDelta {
          data: data_delta,
          meta: meta_delta,
          obj: obj_delta,
          org_meta: 0,
        },
        as_of_hour,
        &month_fetched,
        &mut mutation_li,
      )?;

      db_summary.data_byte = data_byte;
      db_summary.meta_byte = meta_byte;
      db_summary.obj_cnt = obj_cnt;
      db_summary.as_of_hour = db_summary.as_of_hour.max(as_of_hour);
      push_db_summary_with_incarnation(
        tenant_id,
        db_id.get(),
        engine,
        db_summary,
        incarnation,
        &mut mutation_li,
      )?;

      let result = commit_txn_mutations(backend, txn, mutation_li, budget).await;
      cas_commit_result(result, true)
    })
    .await?;
    Ok(PrefixRecalcReport { applied, ..report })
  }
}
