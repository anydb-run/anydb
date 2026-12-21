//! Database ownership lifecycle mutations over materialized usage summaries.

use anydb_base::{DatabaseId, UserId};
use anydb_catalog::commit_mutation_li_at;
use anydb_kv::{KvClient, MutationEntry};

use super::{MonthSettleWindow, UsageCtx, decode_opt, read_many, read_one, settle_space_months};
use crate::{
  Error, Result, TiKvUsageStore,
  cancel::ensure_live,
  key::{db_summary_key, org_summary_key, user_summary_key},
  summary::{DbSummary, OrgSpaceSummary, UserSpaceSummary, apply_signed_count},
  tikv::{CasAttempt, REQUEST_SOURCE, cas_commit_result, retry_cas},
};

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Registers `owner` as the storage owner of one database in O(1).
  ///
  /// Registration is the single authority that adds one database to the
  /// owner's and organization's `db_cnt`.
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout, corruption, conflict or backend failures.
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
    let backend = self.client(target)?;
    let initial_ts = backend.tso().await?;
    retry_cas(budget, |round| {
      let this = self;
      async move {
        let start_ts = if round == 0 {
          initial_ts
        } else {
          backend.tso().await?
        };
        let db_key = db_summary_key(org_id.get(), db_id.get());
        let user_key = user_summary_key(org_id.get(), owner.get(), 0);
        let org_key = org_summary_key(org_id.get(), 0);
        let fetched = read_many(
          backend,
          &[db_key.to_vec(), user_key.to_vec(), org_key.to_vec()],
          start_ts,
          budget,
        )
        .await?;
        let db_raw = fetched.get(db_key.as_slice()).and_then(Option::as_deref);
        let mutation_li = match db_raw {
          Some(raw) => {
            let mut summary = DbSummary::decode(raw)?;
            if summary.retired_at_hour.is_some() {
              return Err(Error::InvalidUsage);
            }
            if summary.owner_user_id == owner.get() {
              return Ok(CasAttempt::Done(()));
            }
            if summary.owner_user_id != 0 {
              return Err(Error::InvalidUsage);
            }
            if summary.has_usage() {
              return this
                .transfer_db_owner(ctx, db_id, UserId::new(0), owner, at_hour)
                .await
                .map(CasAttempt::Done);
            }
            summary.owner_user_id = owner.get();
            summary.as_of_hour = summary.as_of_hour.max(at_hour);
            let old_user = decode_opt(fetched.get(user_key.as_slice()), UserSpaceSummary::decode)?;
            let old_org = decode_opt(fetched.get(org_key.as_slice()), OrgSpaceSummary::decode)?;
            let next_user = UserSpaceSummary {
              as_of_hour: old_user.as_of_hour.max(at_hour),
              db_cnt: apply_signed_count(old_user.db_cnt, 1)?,
              ..old_user
            };
            let next_org = OrgSpaceSummary {
              as_of_hour: old_org.as_of_hour.max(at_hour),
              db_cnt: apply_signed_count(old_org.db_cnt, 1)?,
              ..old_org
            };
            vec![
              MutationEntry::put(db_key.as_slice(), &summary.encode()),
              MutationEntry::put(user_key.as_slice(), &next_user.encode()),
              MutationEntry::put(org_key.as_slice(), &next_org.encode()),
            ]
          }
          None => {
            let summary = DbSummary {
              owner_user_id: owner.get(),
              as_of_hour: at_hour,
              ..DbSummary::default()
            };
            let old_user = decode_opt(fetched.get(user_key.as_slice()), UserSpaceSummary::decode)?;
            let old_org = decode_opt(fetched.get(org_key.as_slice()), OrgSpaceSummary::decode)?;
            let next_user = UserSpaceSummary {
              as_of_hour: old_user.as_of_hour.max(at_hour),
              db_cnt: apply_signed_count(old_user.db_cnt, 1)?,
              ..old_user
            };
            let next_org = OrgSpaceSummary {
              as_of_hour: old_org.as_of_hour.max(at_hour),
              db_cnt: apply_signed_count(old_org.db_cnt, 1)?,
              ..old_org
            };
            vec![
              MutationEntry::put(db_key.as_slice(), &summary.encode()),
              MutationEntry::put(user_key.as_slice(), &next_user.encode()),
              MutationEntry::put(org_key.as_slice(), &next_org.encode()),
            ]
          }
        };
        let result = commit_mutation_li_at(
          backend,
          start_ts,
          mutation_li,
          db_key.as_slice(),
          budget,
          REQUEST_SOURCE,
        )
        .await;
        cas_commit_result(result, ())
      }
    })
    .await
  }
  /// Atomically retires one database summary and writes off its owner and org space.
  ///
  /// The summary key is retained as an explicit tombstone so later residual
  /// deltas cannot recreate a zombie database.
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout, corruption, conflict or backend failures.
  pub async fn retire_db_summary(
    &self,
    ctx: UsageCtx<'_>,
    db_id: DatabaseId,
    at_hour: u64,
  ) -> Result<Option<DbSummary>> {
    let UsageCtx {
      target,
      org_id,
      budget,
      abort,
    } = ctx;
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let initial_ts = backend.tso().await?;
    retry_cas(budget, |round| async move {
      let start_ts = if round == 0 {
        initial_ts
      } else {
        backend.tso().await?
      };
      let db_key = db_summary_key(org_id.get(), db_id.get());
      let Some(db_raw) = read_one(backend, db_key.as_slice(), start_ts, budget).await? else {
        return Ok(CasAttempt::Done(None));
      };
      let summary = DbSummary::decode(&db_raw)?;
      if summary.retired_at_hour.is_some() {
        return Ok(CasAttempt::Done(Some(summary)));
      }
      let owner_id = summary.owner_user_id;
      let counted = owner_id != 0;
      let user_key = user_summary_key(org_id.get(), owner_id, 0);
      let org_key = org_summary_key(org_id.get(), 0);
      let fetched = read_many(
        backend,
        &[user_key.to_vec(), org_key.to_vec()],
        start_ts,
        budget,
      )
      .await?;
      let old_user = decode_opt(fetched.get(user_key.as_slice()), UserSpaceSummary::decode)?;
      let old_org = decode_opt(fetched.get(org_key.as_slice()), OrgSpaceSummary::decode)?;
      let next_user = UserSpaceSummary {
        as_of_hour: old_user.as_of_hour.max(at_hour),
        db_cnt: apply_signed_count(old_user.db_cnt, if counted { -1 } else { 0 })?,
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
        db_cnt: apply_signed_count(old_org.db_cnt, if counted { -1 } else { 0 })?,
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
      let mut next_db = summary;
      next_db.as_of_hour = next_db.as_of_hour.max(at_hour);
      next_db.data_byte = 0;
      next_db.meta_byte = 0;
      next_db.table_cnt = 0;
      next_db.obj_cnt = 0;
      next_db.retired_at_hour = Some(at_hour);
      let mut mutation_li = vec![
        MutationEntry::put(db_key.as_slice(), &next_db.encode()),
        MutationEntry::put(user_key.as_slice(), &next_user.encode()),
        MutationEntry::put(org_key.as_slice(), &next_org.encode()),
      ];
      if summary.has_usage() || old_user.total_byte() != next_user.total_byte() {
        settle_space_months(
          backend,
          MonthSettleWindow {
            ts: start_ts,
            budget,
            space_as_of: old_user.as_of_hour,
            at_hour,
            old_total: old_user.total_byte(),
          },
          |month| user_summary_key(org_id.get(), owner_id, month),
          &mut mutation_li,
        )
        .await?;
      }
      if summary.has_usage() {
        settle_space_months(
          backend,
          MonthSettleWindow {
            ts: start_ts,
            budget,
            space_as_of: old_org.as_of_hour,
            at_hour,
            old_total: old_org.total_byte(),
          },
          |month| org_summary_key(org_id.get(), month),
          &mut mutation_li,
        )
        .await?;
      }
      let result = commit_mutation_li_at(
        backend,
        start_ts,
        mutation_li,
        db_key.as_slice(),
        budget,
        REQUEST_SOURCE,
      )
      .await;
      cas_commit_result(result, Some(next_db))
    })
    .await
  }

  /// Atomically transfers one database summary between two user owners.
  ///
  /// # Errors
  ///
  /// Returns cancellation, timeout, corruption, conflict or backend failures.
  pub async fn transfer_db_owner(
    &self,
    ctx: UsageCtx<'_>,
    db_id: DatabaseId,
    old_user: UserId,
    new_user: UserId,
    at_hour: u64,
  ) -> Result<()> {
    let UsageCtx {
      target,
      org_id,
      budget,
      abort,
    } = ctx;
    ensure_live(budget, abort)?;
    if old_user == new_user {
      return Ok(());
    }
    let backend = self.client(target)?;
    let initial_ts = backend.tso().await?;
    retry_cas(budget, |round| async move {
      let start_ts = if round == 0 {
        initial_ts
      } else {
        backend.tso().await?
      };
      let db_key = db_summary_key(org_id.get(), db_id.get());
      let Some(db_raw) = read_one(backend, db_key.as_slice(), start_ts, budget).await? else {
        return Err(Error::InvalidUsage);
      };
      let mut summary = DbSummary::decode(&db_raw)?;
      if summary.retired_at_hour.is_some() {
        return Err(Error::InvalidUsage);
      }
      if summary.owner_user_id == new_user.get() {
        return Ok(CasAttempt::Done(()));
      }
      if summary.owner_user_id != old_user.get() {
        return Err(Error::InvalidUsage);
      }
      let placeholder = old_user.get() == 0;
      let old_key = user_summary_key(org_id.get(), old_user.get(), 0);
      let new_key = user_summary_key(org_id.get(), new_user.get(), 0);
      let org_key = org_summary_key(org_id.get(), 0);
      let fetched = read_many(
        backend,
        &[old_key.to_vec(), new_key.to_vec(), org_key.to_vec()],
        start_ts,
        budget,
      )
      .await?;
      let old_space = decode_opt(fetched.get(old_key.as_slice()), UserSpaceSummary::decode)?;
      let new_space = decode_opt(fetched.get(new_key.as_slice()), UserSpaceSummary::decode)?;
      let data = i64::try_from(summary.data_byte).unwrap_or(i64::MAX);
      let meta = i64::try_from(summary.meta_byte).unwrap_or(i64::MAX);
      let tables = i64::try_from(summary.table_cnt).unwrap_or(i64::MAX);
      let objs = i64::try_from(summary.obj_cnt).unwrap_or(i64::MAX);
      let next_old = UserSpaceSummary {
        as_of_hour: old_space.as_of_hour.max(at_hour),
        db_cnt: apply_signed_count(old_space.db_cnt, if placeholder { 0 } else { -1 })?,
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
      summary.owner_user_id = new_user.get();
      summary.as_of_hour = summary.as_of_hour.max(at_hour);
      let mut mutation_li = vec![
        MutationEntry::put(db_key.as_slice(), &summary.encode()),
        MutationEntry::put(old_key.as_slice(), &next_old.encode()),
        MutationEntry::put(new_key.as_slice(), &next_new.encode()),
      ];
      if summary.has_usage() {
        settle_space_months(
          backend,
          MonthSettleWindow {
            ts: start_ts,
            budget,
            space_as_of: old_space.as_of_hour,
            at_hour,
            old_total: old_space.total_byte(),
          },
          |month| user_summary_key(org_id.get(), old_user.get(), month),
          &mut mutation_li,
        )
        .await?;
        settle_space_months(
          backend,
          MonthSettleWindow {
            ts: start_ts,
            budget,
            space_as_of: new_space.as_of_hour,
            at_hour,
            old_total: new_space.total_byte(),
          },
          |month| user_summary_key(org_id.get(), new_user.get(), month),
          &mut mutation_li,
        )
        .await?;
      }
      if placeholder {
        let old_org = decode_opt(fetched.get(org_key.as_slice()), OrgSpaceSummary::decode)?;
        let next_org = OrgSpaceSummary {
          as_of_hour: old_org.as_of_hour.max(at_hour),
          db_cnt: apply_signed_count(old_org.db_cnt, 1)?,
          ..old_org
        };
        mutation_li.push(MutationEntry::put(org_key.as_slice(), &next_org.encode()));
      }
      let result = commit_mutation_li_at(
        backend,
        start_ts,
        mutation_li,
        db_key.as_slice(),
        budget,
        REQUEST_SOURCE,
      )
      .await;
      cas_commit_result(result, ())
    })
    .await
  }
}
