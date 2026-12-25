//! Database ownership lifecycle mutations over R03 `usage_rollup` (table 12).

use anydb_base::{DatabaseId, UserId};
use anydb_spi_kv::{KvStore, KvTxn};

use super::{
  GRANULARITY_META_EXTRA, SubjectScope, UsageCtx, db_summary_from_rollups, decode_opt_rollup,
  month_keys_for_range, org_space_from_rollups, push_db_summary_mutations,
  push_org_space_mutations, push_user_space_mutations, read_many_txn, settle_space_months,
  target_engine_id, user_space_from_rollups,
};
use crate::{
  Error, KvUsageStore, Result,
  cancel::ensure_live,
  key::{GRANULARITY_LIFETIME, SUBJECT_DB, SUBJECT_TENANT, SUBJECT_USER, usage_rollup_key},
  kv::{
    CasAttempt, budget_deadline, cas_commit_result, commit_txn_mutations, map_kv_err, retry_cas,
  },
  summary::{OrgSpaceSummary, UserSpaceSummary, apply_signed_count},
};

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
      let deadline = budget_deadline(budget)?;
      let txn = backend
        .begin(deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let db_base_key = usage_rollup_key(
        org_id.get(),
        SUBJECT_DB,
        db_id.get(),
        engine.get(),
        GRANULARITY_LIFETIME,
        0,
      );
      let db_extra_key = usage_rollup_key(
        org_id.get(),
        SUBJECT_DB,
        db_id.get(),
        engine.get(),
        GRANULARITY_META_EXTRA,
        0,
      );
      let user_base_key = usage_rollup_key(
        org_id.get(),
        SUBJECT_USER,
        owner.get(),
        engine.get(),
        GRANULARITY_LIFETIME,
        0,
      );
      let user_extra_key = usage_rollup_key(
        org_id.get(),
        SUBJECT_USER,
        owner.get(),
        engine.get(),
        GRANULARITY_META_EXTRA,
        0,
      );
      let org_base_key = usage_rollup_key(
        org_id.get(),
        SUBJECT_TENANT,
        org_id.get(),
        engine.get(),
        GRANULARITY_LIFETIME,
        0,
      );
      let org_extra_key = usage_rollup_key(
        org_id.get(),
        SUBJECT_TENANT,
        org_id.get(),
        engine.get(),
        GRANULARITY_META_EXTRA,
        0,
      );

      let fetched = read_many_txn(
        &txn,
        &[
          db_base_key.to_vec(),
          db_extra_key.to_vec(),
          user_base_key.to_vec(),
          user_extra_key.to_vec(),
          org_base_key.to_vec(),
          org_extra_key.to_vec(),
        ],
        budget,
      )
      .await?;

      let existing_db = match decode_opt_rollup(
        fetched
          .get(db_base_key.as_slice())
          .and_then(Option::as_deref),
      )? {
        Some(base) => {
          let extra = decode_opt_rollup(
            fetched
              .get(db_extra_key.as_slice())
              .and_then(Option::as_deref),
          )?;
          Some(db_summary_from_rollups(&base, extra.as_ref()))
        }
        None => None,
      };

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

      let mut user_space = match decode_opt_rollup(
        fetched
          .get(user_base_key.as_slice())
          .and_then(Option::as_deref),
      )? {
        Some(base) => {
          let extra = decode_opt_rollup(
            fetched
              .get(user_extra_key.as_slice())
              .and_then(Option::as_deref),
          )?;
          user_space_from_rollups(&base, extra.as_ref())
        }
        None => UserSpaceSummary::default(),
      };
      if let Some(summary) = existing_db {
        user_space.data_byte = user_space.data_byte.saturating_add(summary.data_byte);
        user_space.meta_byte = user_space.meta_byte.saturating_add(summary.meta_byte);
        user_space.table_cnt = user_space.table_cnt.saturating_add(summary.table_cnt);
        user_space.obj_cnt = user_space.obj_cnt.saturating_add(summary.obj_cnt);
      }
      let mut org_space = match decode_opt_rollup(
        fetched
          .get(org_base_key.as_slice())
          .and_then(Option::as_deref),
      )? {
        Some(base) => {
          let extra = decode_opt_rollup(
            fetched
              .get(org_extra_key.as_slice())
              .and_then(Option::as_deref),
          )?;
          org_space_from_rollups(&base, extra.as_ref())
        }
        None => OrgSpaceSummary::default(),
      };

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
      let deadline = budget_deadline(budget)?;
      let txn = backend
        .begin(deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let db_base_key = usage_rollup_key(
        org_id.get(),
        SUBJECT_DB,
        db_id.get(),
        engine.get(),
        GRANULARITY_LIFETIME,
        0,
      );
      let db_extra_key = usage_rollup_key(
        org_id.get(),
        SUBJECT_DB,
        db_id.get(),
        engine.get(),
        GRANULARITY_META_EXTRA,
        0,
      );
      let db_fetched =
        read_many_txn(&txn, &[db_base_key.to_vec(), db_extra_key.to_vec()], budget).await?;
      let Some(db_base) = decode_opt_rollup(
        db_fetched
          .get(db_base_key.as_slice())
          .and_then(Option::as_deref),
      )?
      else {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done(()));
      };
      let db_extra = decode_opt_rollup(
        db_fetched
          .get(db_extra_key.as_slice())
          .and_then(Option::as_deref),
      )?;
      let mut db_summary = db_summary_from_rollups(&db_base, db_extra.as_ref());
      if db_summary.retired_at_hour.is_some() {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done(()));
      }

      let mut key_li = vec![
        usage_rollup_key(
          org_id.get(),
          SUBJECT_TENANT,
          org_id.get(),
          engine.get(),
          GRANULARITY_LIFETIME,
          0,
        )
        .into_vec(),
        usage_rollup_key(
          org_id.get(),
          SUBJECT_TENANT,
          org_id.get(),
          engine.get(),
          GRANULARITY_META_EXTRA,
          0,
        )
        .into_vec(),
      ];
      if db_summary.owner_user_id != 0 {
        key_li.push(
          usage_rollup_key(
            org_id.get(),
            SUBJECT_USER,
            db_summary.owner_user_id,
            engine.get(),
            GRANULARITY_LIFETIME,
            0,
          )
          .into_vec(),
        );
        key_li.push(
          usage_rollup_key(
            org_id.get(),
            SUBJECT_USER,
            db_summary.owner_user_id,
            engine.get(),
            GRANULARITY_META_EXTRA,
            0,
          )
          .into_vec(),
        );
      }
      let fetched = read_many_txn(&txn, &key_li, budget).await?;
      let mut user_space = if db_summary.owner_user_id != 0 {
        let ubase = usage_rollup_key(
          org_id.get(),
          SUBJECT_USER,
          db_summary.owner_user_id,
          engine.get(),
          GRANULARITY_LIFETIME,
          0,
        );
        let uextra = usage_rollup_key(
          org_id.get(),
          SUBJECT_USER,
          db_summary.owner_user_id,
          engine.get(),
          GRANULARITY_META_EXTRA,
          0,
        );
        match decode_opt_rollup(fetched.get(ubase.as_slice()).and_then(Option::as_deref))? {
          Some(b) => user_space_from_rollups(
            &b,
            decode_opt_rollup(fetched.get(uextra.as_slice()).and_then(Option::as_deref))?.as_ref(),
          ),
          None => UserSpaceSummary::default(),
        }
      } else {
        UserSpaceSummary::default()
      };
      let obase = usage_rollup_key(
        org_id.get(),
        SUBJECT_TENANT,
        org_id.get(),
        engine.get(),
        GRANULARITY_LIFETIME,
        0,
      );
      let oextra = usage_rollup_key(
        org_id.get(),
        SUBJECT_TENANT,
        org_id.get(),
        engine.get(),
        GRANULARITY_META_EXTRA,
        0,
      );
      let mut org_space =
        match decode_opt_rollup(fetched.get(obase.as_slice()).and_then(Option::as_deref))? {
          Some(b) => org_space_from_rollups(
            &b,
            decode_opt_rollup(fetched.get(oextra.as_slice()).and_then(Option::as_deref))?.as_ref(),
          ),
          None => OrgSpaceSummary::default(),
        };

      let settle_to = at_hour.max(db_summary.as_of_hour);
      let mut month_keys = Vec::new();
      if db_summary.owner_user_id != 0 {
        month_keys_for_range(
          SubjectScope {
            tenant_id: org_id.get(),
            subject_kind: SUBJECT_USER,
            subject_id: db_summary.owner_user_id,
            engine,
          },
          user_space.as_of_hour,
          settle_to,
          &mut month_keys,
        );
      }
      month_keys_for_range(
        SubjectScope {
          tenant_id: org_id.get(),
          subject_kind: SUBJECT_TENANT,
          subject_id: org_id.get(),
          engine,
        },
        org_space.as_of_hour,
        settle_to,
        &mut month_keys,
      );
      let month_fetched = read_many_txn(&txn, &month_keys, budget).await?;

      let mut mutation_li = Vec::new();
      if db_summary.owner_user_id != 0 {
        settle_space_months(
          SubjectScope {
            tenant_id: org_id.get(),
            subject_kind: SUBJECT_USER,
            subject_id: db_summary.owner_user_id,
            engine,
          },
          user_space.as_of_hour,
          settle_to,
          user_space.total_byte(),
          &month_fetched,
          &mut mutation_li,
        )?;
        user_space.data_byte = user_space.data_byte.saturating_sub(db_summary.data_byte);
        user_space.meta_byte = user_space.meta_byte.saturating_sub(db_summary.meta_byte);
        user_space.db_cnt = user_space.db_cnt.saturating_sub(1);
        user_space.table_cnt = user_space.table_cnt.saturating_sub(db_summary.table_cnt);
        user_space.obj_cnt = user_space.obj_cnt.saturating_sub(db_summary.obj_cnt);
        user_space.as_of_hour = settle_to;
        push_user_space_mutations(
          org_id.get(),
          db_summary.owner_user_id,
          engine,
          user_space,
          &mut mutation_li,
        )?;
      }

      settle_space_months(
        SubjectScope {
          tenant_id: org_id.get(),
          subject_kind: SUBJECT_TENANT,
          subject_id: org_id.get(),
          engine,
        },
        org_space.as_of_hour,
        settle_to,
        org_space.total_byte(),
        &month_fetched,
        &mut mutation_li,
      )?;
      org_space.data_byte = org_space.data_byte.saturating_sub(db_summary.data_byte);
      org_space.meta_byte = org_space.meta_byte.saturating_sub(db_summary.meta_byte);
      org_space.db_cnt = org_space.db_cnt.saturating_sub(1);
      org_space.table_cnt = org_space.table_cnt.saturating_sub(db_summary.table_cnt);
      org_space.obj_cnt = org_space.obj_cnt.saturating_sub(db_summary.obj_cnt);
      org_space.as_of_hour = settle_to;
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
      let deadline = budget_deadline(budget)?;
      let txn = backend
        .begin(deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let db_base_key = usage_rollup_key(
        org_id.get(),
        SUBJECT_DB,
        db_id.get(),
        engine.get(),
        GRANULARITY_LIFETIME,
        0,
      );
      let db_extra_key = usage_rollup_key(
        org_id.get(),
        SUBJECT_DB,
        db_id.get(),
        engine.get(),
        GRANULARITY_META_EXTRA,
        0,
      );
      let db_fetched =
        read_many_txn(&txn, &[db_base_key.to_vec(), db_extra_key.to_vec()], budget).await?;
      let Some(db_base) = decode_opt_rollup(
        db_fetched
          .get(db_base_key.as_slice())
          .and_then(Option::as_deref),
      )?
      else {
        let _ = txn.rollback().await;
        return Err(Error::InvalidUsage);
      };
      let db_extra = decode_opt_rollup(
        db_fetched
          .get(db_extra_key.as_slice())
          .and_then(Option::as_deref),
      )?;
      let mut db_summary = db_summary_from_rollups(&db_base, db_extra.as_ref());
      if db_summary.retired_at_hour.is_some() || db_summary.owner_user_id != from_owner.get() {
        let _ = txn.rollback().await;
        return Err(Error::InvalidUsage);
      }
      if db_summary.owner_user_id == to_owner.get() {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done(()));
      }

      let new_owner = to_owner;

      let old_owner = db_summary.owner_user_id;
      let mut key_li = vec![
        usage_rollup_key(
          org_id.get(),
          SUBJECT_USER,
          new_owner.get(),
          engine.get(),
          GRANULARITY_LIFETIME,
          0,
        )
        .into_vec(),
        usage_rollup_key(
          org_id.get(),
          SUBJECT_USER,
          new_owner.get(),
          engine.get(),
          GRANULARITY_META_EXTRA,
          0,
        )
        .into_vec(),
      ];
      if old_owner != 0 {
        key_li.push(
          usage_rollup_key(
            org_id.get(),
            SUBJECT_USER,
            old_owner,
            engine.get(),
            GRANULARITY_LIFETIME,
            0,
          )
          .into_vec(),
        );
        key_li.push(
          usage_rollup_key(
            org_id.get(),
            SUBJECT_USER,
            old_owner,
            engine.get(),
            GRANULARITY_META_EXTRA,
            0,
          )
          .into_vec(),
        );
      } else {
        key_li.push(
          usage_rollup_key(
            org_id.get(),
            SUBJECT_TENANT,
            org_id.get(),
            engine.get(),
            GRANULARITY_LIFETIME,
            0,
          )
          .into_vec(),
        );
        key_li.push(
          usage_rollup_key(
            org_id.get(),
            SUBJECT_TENANT,
            org_id.get(),
            engine.get(),
            GRANULARITY_META_EXTRA,
            0,
          )
          .into_vec(),
        );
      }
      let fetched = read_many_txn(&txn, &key_li, budget).await?;

      let settle_to = at_hour.max(db_summary.as_of_hour);
      let mut mutation_li = Vec::new();
      let mut new_space = {
        let nb = usage_rollup_key(
          org_id.get(),
          SUBJECT_USER,
          new_owner.get(),
          engine.get(),
          GRANULARITY_LIFETIME,
          0,
        );
        let ne = usage_rollup_key(
          org_id.get(),
          SUBJECT_USER,
          new_owner.get(),
          engine.get(),
          GRANULARITY_META_EXTRA,
          0,
        );
        match decode_opt_rollup(fetched.get(nb.as_slice()).and_then(Option::as_deref))? {
          Some(b) => user_space_from_rollups(
            &b,
            decode_opt_rollup(fetched.get(ne.as_slice()).and_then(Option::as_deref))?.as_ref(),
          ),
          None => UserSpaceSummary::default(),
        }
      };

      let mut month_keys = Vec::new();
      month_keys_for_range(
        SubjectScope {
          tenant_id: org_id.get(),
          subject_kind: SUBJECT_USER,
          subject_id: new_owner.get(),
          engine,
        },
        new_space.as_of_hour,
        settle_to,
        &mut month_keys,
      );
      if old_owner != 0 {
        let ob = usage_rollup_key(
          org_id.get(),
          SUBJECT_USER,
          old_owner,
          engine.get(),
          GRANULARITY_LIFETIME,
          0,
        );
        let oe = usage_rollup_key(
          org_id.get(),
          SUBJECT_USER,
          old_owner,
          engine.get(),
          GRANULARITY_META_EXTRA,
          0,
        );
        if let Some(b) = decode_opt_rollup(fetched.get(ob.as_slice()).and_then(Option::as_deref))? {
          let old_space = user_space_from_rollups(
            &b,
            decode_opt_rollup(fetched.get(oe.as_slice()).and_then(Option::as_deref))?.as_ref(),
          );
          month_keys_for_range(
            SubjectScope {
              tenant_id: org_id.get(),
              subject_kind: SUBJECT_USER,
              subject_id: old_owner,
              engine,
            },
            old_space.as_of_hour,
            settle_to,
            &mut month_keys,
          );
        }
      }
      let month_fetched = read_many_txn(&txn, &month_keys, budget).await?;

      settle_space_months(
        SubjectScope {
          tenant_id: org_id.get(),
          subject_kind: SUBJECT_USER,
          subject_id: new_owner.get(),
          engine,
        },
        new_space.as_of_hour,
        settle_to,
        new_space.total_byte(),
        &month_fetched,
        &mut mutation_li,
      )?;

      if old_owner != 0 {
        let ob = usage_rollup_key(
          org_id.get(),
          SUBJECT_USER,
          old_owner,
          engine.get(),
          GRANULARITY_LIFETIME,
          0,
        );
        let oe = usage_rollup_key(
          org_id.get(),
          SUBJECT_USER,
          old_owner,
          engine.get(),
          GRANULARITY_META_EXTRA,
          0,
        );
        let mut old_space =
          match decode_opt_rollup(fetched.get(ob.as_slice()).and_then(Option::as_deref))? {
            Some(b) => user_space_from_rollups(
              &b,
              decode_opt_rollup(fetched.get(oe.as_slice()).and_then(Option::as_deref))?.as_ref(),
            ),
            None => UserSpaceSummary::default(),
          };
        settle_space_months(
          SubjectScope {
            tenant_id: org_id.get(),
            subject_kind: SUBJECT_USER,
            subject_id: old_owner,
            engine,
          },
          old_space.as_of_hour,
          settle_to,
          old_space.total_byte(),
          &month_fetched,
          &mut mutation_li,
        )?;
        old_space.data_byte = old_space.data_byte.saturating_sub(db_summary.data_byte);
        old_space.meta_byte = old_space.meta_byte.saturating_sub(db_summary.meta_byte);
        old_space.db_cnt = old_space.db_cnt.saturating_sub(1);
        old_space.table_cnt = old_space.table_cnt.saturating_sub(db_summary.table_cnt);
        old_space.obj_cnt = old_space.obj_cnt.saturating_sub(db_summary.obj_cnt);
        old_space.as_of_hour = settle_to;
        push_user_space_mutations(org_id.get(), old_owner, engine, old_space, &mut mutation_li)?;
      } else {
        let ob = usage_rollup_key(
          org_id.get(),
          SUBJECT_TENANT,
          org_id.get(),
          engine.get(),
          GRANULARITY_LIFETIME,
          0,
        );
        let oe = usage_rollup_key(
          org_id.get(),
          SUBJECT_TENANT,
          org_id.get(),
          engine.get(),
          GRANULARITY_META_EXTRA,
          0,
        );
        let mut org_space =
          match decode_opt_rollup(fetched.get(ob.as_slice()).and_then(Option::as_deref))? {
            Some(b) => org_space_from_rollups(
              &b,
              decode_opt_rollup(fetched.get(oe.as_slice()).and_then(Option::as_deref))?.as_ref(),
            ),
            None => OrgSpaceSummary::default(),
          };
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
        new_owner.get(),
        engine,
        new_space,
        &mut mutation_li,
      )?;

      db_summary.owner_user_id = new_owner.get();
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
