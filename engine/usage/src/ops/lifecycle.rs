//! Database ownership lifecycle mutations over R03 `usage_rollup` (table 12).

use anydb_base::{DatabaseId, UserId};
use anydb_rel_sys::UsageRollupRow;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::EngineId;

use super::{
  GRANULARITY_META_EXTRA, SubjectScope, TxnBatchMap, UsageCtx, db_summary_from_rollups,
  decode_opt_rollup, month_keys_for_range, org_space_from_rollups, push_db_summary_mutations,
  push_org_space_mutations, push_user_space_mutations, read_many_txn, settle_space_months,
  target_engine_id, user_space_from_rollups,
};
use crate::{
  Error, KvUsageStore, Result,
  cancel::ensure_live,
  key::{GRANULARITY_LIFETIME, SUBJECT_DB, SUBJECT_TENANT, SUBJECT_USER, usage_rollup_key},
  kv::{CasAttempt, cas_commit_result, commit_txn_mutations, map_kv_err, retry_cas},
  summary::{DbSummary, OrgSpaceSummary, UserSpaceSummary, apply_signed_count},
};

fn rollup_pair_keys(
  tenant_id: u64,
  subject_kind: u8,
  subject_id: u64,
  engine: EngineId,
) -> (Vec<u8>, Vec<u8>) {
  (
    usage_rollup_key(
      tenant_id,
      subject_kind,
      subject_id,
      engine.get(),
      GRANULARITY_LIFETIME,
      0,
    )
    .into_vec(),
    usage_rollup_key(
      tenant_id,
      subject_kind,
      subject_id,
      engine.get(),
      GRANULARITY_META_EXTRA,
      0,
    )
    .into_vec(),
  )
}

fn decode_rollup_pair<T>(
  fetched: &TxnBatchMap,
  pair: &(Vec<u8>, Vec<u8>),
  build: impl FnOnce(&UsageRollupRow, Option<&UsageRollupRow>) -> T,
) -> Result<Option<T>> {
  let Some(base) = decode_opt_rollup(fetched.get(pair.0.as_slice()).and_then(Option::as_deref))?
  else {
    return Ok(None);
  };
  let extra = decode_opt_rollup(fetched.get(pair.1.as_slice()).and_then(Option::as_deref))?;
  Ok(Some(build(&base, extra.as_ref())))
}

const fn scope(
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

fn subtract_db_from_user(space: &mut UserSpaceSummary, db: &DbSummary, settle_to: u64) {
  space.data_byte = space.data_byte.saturating_sub(db.data_byte);
  space.meta_byte = space.meta_byte.saturating_sub(db.meta_byte);
  space.db_cnt = space.db_cnt.saturating_sub(1);
  space.table_cnt = space.table_cnt.saturating_sub(db.table_cnt);
  space.obj_cnt = space.obj_cnt.saturating_sub(db.obj_cnt);
  space.as_of_hour = settle_to;
}

fn subtract_db_from_org(space: &mut OrgSpaceSummary, db: &DbSummary, settle_to: u64) {
  space.data_byte = space.data_byte.saturating_sub(db.data_byte);
  space.meta_byte = space.meta_byte.saturating_sub(db.meta_byte);
  space.db_cnt = space.db_cnt.saturating_sub(1);
  space.table_cnt = space.table_cnt.saturating_sub(db.table_cnt);
  space.obj_cnt = space.obj_cnt.saturating_sub(db.obj_cnt);
  space.as_of_hour = settle_to;
}

impl<B: KvStore + 'static> KvUsageStore<B> {
  /// Registers `owner` as the storage owner of one database in O(1).
  pub async fn register_db_owner(
    &self,
    ctx: UsageCtx<'_>,
    db_id: DatabaseId,
    owner: UserId,
    at_hour: u64,
  ) -> Result<()> {
    let UsageCtx {
      target,
      org_id,
      budget,
      abort,
    } = ctx;
    ensure_live(budget, abort)?;
    if owner.get() == 0 {
      return Ok(());
    }
    let engine = target_engine_id(target);
    let backend = self.client(target)?;
    retry_cas(budget, |_round| async move {
      ensure_live(budget, abort)?;
      let deadline = budget.effective_deadline_checked()?;
      let txn = backend
        .begin(deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let db_keys = rollup_pair_keys(org_id.get(), SUBJECT_DB, db_id.get(), engine);
      let user_keys = rollup_pair_keys(org_id.get(), SUBJECT_USER, owner.get(), engine);
      let org_keys = rollup_pair_keys(org_id.get(), SUBJECT_TENANT, org_id.get(), engine);
      let key_li = [
        db_keys.0.clone(),
        db_keys.1.clone(),
        user_keys.0.clone(),
        user_keys.1.clone(),
        org_keys.0.clone(),
        org_keys.1.clone(),
      ];
      let fetched = read_many_txn(&txn, &key_li, budget).await?;

      let existing_db = decode_rollup_pair(&fetched, &db_keys, db_summary_from_rollups)?;
      if let Some(summary) = existing_db {
        if summary.retired_at_hour.is_some() {
          let _ = txn.rollback().await;
          return Err(Error::InvalidUsage);
        }
        if summary.owner_user_id == owner.get() {
          let _ = txn.rollback().await;
          return Ok(CasAttempt::Done(()));
        }
        if summary.owner_user_id != 0 {
          let _ = txn.rollback().await;
          return Err(Error::InvalidUsage);
        }
      }

      let mut user_space =
        decode_rollup_pair(&fetched, &user_keys, user_space_from_rollups)?.unwrap_or_default();
      if let Some(summary) = existing_db {
        user_space.data_byte = user_space.data_byte.saturating_add(summary.data_byte);
        user_space.meta_byte = user_space.meta_byte.saturating_add(summary.meta_byte);
        user_space.table_cnt = user_space.table_cnt.saturating_add(summary.table_cnt);
        user_space.obj_cnt = user_space.obj_cnt.saturating_add(summary.obj_cnt);
      }
      let mut org_space =
        decode_rollup_pair(&fetched, &org_keys, org_space_from_rollups)?.unwrap_or_default();

      user_space.db_cnt = apply_signed_count(user_space.db_cnt, 1)?;
      user_space.as_of_hour = user_space.as_of_hour.max(at_hour);
      org_space.db_cnt = apply_signed_count(org_space.db_cnt, 1)?;
      org_space.as_of_hour = org_space.as_of_hour.max(at_hour);

      let mut summary = existing_db.unwrap_or_default();
      summary.owner_user_id = owner.get();
      summary.as_of_hour = summary.as_of_hour.max(at_hour);

      let mut mutation_li = Vec::with_capacity(6);
      push_db_summary_mutations(org_id.get(), db_id.get(), engine, summary, &mut mutation_li)?;
      push_user_space_mutations(
        org_id.get(),
        owner.get(),
        engine,
        user_space,
        &mut mutation_li,
      )?;
      push_org_space_mutations(org_id.get(), engine, org_space, &mut mutation_li)?;
      let result = commit_txn_mutations(backend, txn, mutation_li, budget).await;
      cas_commit_result(result, ())
    })
    .await
  }

  /// Retires one database summary into a tombstone and settles idle monthly space.
  pub async fn retire_db_summary(
    &self,
    ctx: UsageCtx<'_>,
    db_id: DatabaseId,
    at_hour: u64,
  ) -> Result<()> {
    let UsageCtx {
      target,
      org_id,
      budget,
      abort,
    } = ctx;
    ensure_live(budget, abort)?;
    let engine = target_engine_id(target);
    let backend = self.client(target)?;
    retry_cas(budget, |_round| async move {
      ensure_live(budget, abort)?;
      let deadline = budget.effective_deadline_checked()?;
      let txn = backend
        .begin(deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let db_keys = rollup_pair_keys(org_id.get(), SUBJECT_DB, db_id.get(), engine);
      let db_fetched = read_many_txn(&txn, &[db_keys.0.clone(), db_keys.1.clone()], budget).await?;
      let Some(mut db_summary) =
        decode_rollup_pair(&db_fetched, &db_keys, db_summary_from_rollups)?
      else {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done(()));
      };
      if db_summary.retired_at_hour.is_some() {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done(()));
      }

      let org_keys = rollup_pair_keys(org_id.get(), SUBJECT_TENANT, org_id.get(), engine);
      let mut key_li = vec![org_keys.0.clone(), org_keys.1.clone()];
      let user_keys = (db_summary.owner_user_id != 0).then(|| {
        let pair = rollup_pair_keys(org_id.get(), SUBJECT_USER, db_summary.owner_user_id, engine);
        key_li.push(pair.0.clone());
        key_li.push(pair.1.clone());
        pair
      });
      let fetched = read_many_txn(&txn, &key_li, budget).await?;
      let mut user_space = match user_keys.as_ref() {
        Some(pair) => {
          decode_rollup_pair(&fetched, pair, user_space_from_rollups)?.unwrap_or_default()
        }
        None => UserSpaceSummary::default(),
      };
      let mut org_space =
        decode_rollup_pair(&fetched, &org_keys, org_space_from_rollups)?.unwrap_or_default();

      let settle_to = at_hour.max(db_summary.as_of_hour);
      let mut month_keys = Vec::new();
      if db_summary.owner_user_id != 0 {
        month_keys_for_range(
          scope(org_id.get(), SUBJECT_USER, db_summary.owner_user_id, engine),
          user_space.as_of_hour,
          settle_to,
          &mut month_keys,
        );
      }
      month_keys_for_range(
        scope(org_id.get(), SUBJECT_TENANT, org_id.get(), engine),
        org_space.as_of_hour,
        settle_to,
        &mut month_keys,
      );
      let month_fetched = read_many_txn(&txn, &month_keys, budget).await?;

      let mut mutation_li = Vec::new();
      if db_summary.owner_user_id != 0 {
        settle_space_months(
          scope(org_id.get(), SUBJECT_USER, db_summary.owner_user_id, engine),
          user_space.as_of_hour,
          settle_to,
          user_space.total_byte(),
          &month_fetched,
          &mut mutation_li,
        )?;
        subtract_db_from_user(&mut user_space, &db_summary, settle_to);
        push_user_space_mutations(
          org_id.get(),
          db_summary.owner_user_id,
          engine,
          user_space,
          &mut mutation_li,
        )?;
      }

      settle_space_months(
        scope(org_id.get(), SUBJECT_TENANT, org_id.get(), engine),
        org_space.as_of_hour,
        settle_to,
        org_space.total_byte(),
        &month_fetched,
        &mut mutation_li,
      )?;
      subtract_db_from_org(&mut org_space, &db_summary, settle_to);
      push_org_space_mutations(org_id.get(), engine, org_space, &mut mutation_li)?;

      db_summary.data_byte = 0;
      db_summary.meta_byte = 0;
      db_summary.table_cnt = 0;
      db_summary.obj_cnt = 0;
      db_summary.retired_at_hour = Some(settle_to);
      db_summary.as_of_hour = settle_to;
      push_db_summary_mutations(
        org_id.get(),
        db_id.get(),
        engine,
        db_summary,
        &mut mutation_li,
      )?;

      let result = commit_txn_mutations(backend, txn, mutation_li, budget).await;
      cas_commit_result(result, ())
    })
    .await
  }

  /// Transfers database space ownership from `from_owner` to `to_owner`.
  pub async fn transfer_db_owner(
    &self,
    ctx: UsageCtx<'_>,
    db_id: DatabaseId,
    from_owner: UserId,
    to_owner: UserId,
    at_hour: u64,
  ) -> Result<()> {
    let UsageCtx {
      target,
      org_id,
      budget,
      abort,
    } = ctx;
    ensure_live(budget, abort)?;
    if to_owner.get() == 0 {
      return Err(Error::InvalidUsage);
    }
    let engine = target_engine_id(target);
    let backend = self.client(target)?;
    retry_cas(budget, |_round| async move {
      ensure_live(budget, abort)?;
      let deadline = budget.effective_deadline_checked()?;
      let txn = backend
        .begin(deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let db_keys = rollup_pair_keys(org_id.get(), SUBJECT_DB, db_id.get(), engine);
      let db_fetched = read_many_txn(&txn, &[db_keys.0.clone(), db_keys.1.clone()], budget).await?;
      let Some(mut db_summary) =
        decode_rollup_pair(&db_fetched, &db_keys, db_summary_from_rollups)?
      else {
        let _ = txn.rollback().await;
        return Err(Error::InvalidUsage);
      };
      if db_summary.retired_at_hour.is_some() || db_summary.owner_user_id != from_owner.get() {
        let _ = txn.rollback().await;
        return Err(Error::InvalidUsage);
      }
      if db_summary.owner_user_id == to_owner.get() {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done(()));
      }

      let old_owner = db_summary.owner_user_id;
      let new_keys = rollup_pair_keys(org_id.get(), SUBJECT_USER, to_owner.get(), engine);
      let old_keys = if old_owner != 0 {
        rollup_pair_keys(org_id.get(), SUBJECT_USER, old_owner, engine)
      } else {
        rollup_pair_keys(org_id.get(), SUBJECT_TENANT, org_id.get(), engine)
      };
      let fetched = read_many_txn(
        &txn,
        &[
          new_keys.0.clone(),
          new_keys.1.clone(),
          old_keys.0.clone(),
          old_keys.1.clone(),
        ],
        budget,
      )
      .await?;

      let settle_to = at_hour.max(db_summary.as_of_hour);
      let mut mutation_li = Vec::new();
      let mut new_space =
        decode_rollup_pair(&fetched, &new_keys, user_space_from_rollups)?.unwrap_or_default();
      let old_user_opt = if old_owner != 0 {
        decode_rollup_pair(&fetched, &old_keys, user_space_from_rollups)?
      } else {
        None
      };

      let mut month_keys = Vec::new();
      month_keys_for_range(
        scope(org_id.get(), SUBJECT_USER, to_owner.get(), engine),
        new_space.as_of_hour,
        settle_to,
        &mut month_keys,
      );
      if let Some(old_space) = old_user_opt {
        month_keys_for_range(
          scope(org_id.get(), SUBJECT_USER, old_owner, engine),
          old_space.as_of_hour,
          settle_to,
          &mut month_keys,
        );
      }
      let month_fetched = read_many_txn(&txn, &month_keys, budget).await?;

      settle_space_months(
        scope(org_id.get(), SUBJECT_USER, to_owner.get(), engine),
        new_space.as_of_hour,
        settle_to,
        new_space.total_byte(),
        &month_fetched,
        &mut mutation_li,
      )?;

      if old_owner != 0 {
        let mut old_space = old_user_opt.unwrap_or_default();
        settle_space_months(
          scope(org_id.get(), SUBJECT_USER, old_owner, engine),
          old_space.as_of_hour,
          settle_to,
          old_space.total_byte(),
          &month_fetched,
          &mut mutation_li,
        )?;
        subtract_db_from_user(&mut old_space, &db_summary, settle_to);
        push_user_space_mutations(org_id.get(), old_owner, engine, old_space, &mut mutation_li)?;
      } else {
        let mut org_space =
          decode_rollup_pair(&fetched, &old_keys, org_space_from_rollups)?.unwrap_or_default();
        org_space.db_cnt = org_space.db_cnt.saturating_add(1);
        org_space.as_of_hour = org_space.as_of_hour.max(settle_to);
        push_org_space_mutations(org_id.get(), engine, org_space, &mut mutation_li)?;
      }

      new_space.data_byte = new_space.data_byte.saturating_add(db_summary.data_byte);
      new_space.meta_byte = new_space.meta_byte.saturating_add(db_summary.meta_byte);
      new_space.db_cnt = new_space.db_cnt.saturating_add(1);
      new_space.table_cnt = new_space.table_cnt.saturating_add(db_summary.table_cnt);
      new_space.obj_cnt = new_space.obj_cnt.saturating_add(db_summary.obj_cnt);
      new_space.as_of_hour = settle_to;
      push_user_space_mutations(
        org_id.get(),
        to_owner.get(),
        engine,
        new_space,
        &mut mutation_li,
      )?;

      db_summary.owner_user_id = to_owner.get();
      db_summary.as_of_hour = settle_to;
      push_db_summary_mutations(
        org_id.get(),
        db_id.get(),
        engine,
        db_summary,
        &mut mutation_li,
      )?;

      let result = commit_txn_mutations(backend, txn, mutation_li, budget).await;
      cas_commit_result(result, ())
    })
    .await
  }
}
