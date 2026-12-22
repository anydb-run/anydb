//! Durable database retirement state machine.

use anydb_base::{DatabaseId, EngineKind, OrgId, PrefixRange, TimeoutBudget, Tso, UserId};
use anydb_catalog::CatalogMutation;
use anydb_kv_spi::{KeyRange, KvStore, KvTxn, WriteCond};
use ordkey::next_key;

use super::super::{
  OrgMetaRecorder, OrgStore, hlc_to_tso_u64, provision::parse_install_locator, retry_cas,
};
use crate::{
  DbReservation, DbRetireTask, Error, OrgRole, Result,
  error::{budget_deadline, check_budget, map_kv_err},
  key::{
    db_install_key, db_name_key, db_org_index_key, db_request_key, db_resource_key,
    db_retire_all_prefix, db_retire_key, decode_u64_be, grant_db_prefix, grant_key, grant_rev_key,
    grant_user_prefix, org_key, org_rbac_fence_key, org_role_key, parse_db_retire_key,
    parse_grant_key, parse_grant_rev_key, user_key, user_name_key, user_org_index_key,
  },
  model::{DbResource, DbRetirePhase, UserRecord},
  retire::{DbRetireTarget, cleanup_db_batch, prepare_db_retire},
};

/// Maximum directory rows removed by one retirement batch.
const RETIRE_BATCH_ROWS: u32 = 64;
/// Cursor stage removing forward database grants.
const DIR_STAGE_GRANT_DB: u8 = 0;
/// Cursor stage removing reverse grants of the dedicated login.
const DIR_STAGE_GRANT_USER: u8 = 1;
/// Cursor stage tombstoning request tickets of the retired generation.
const DIR_STAGE_TICKET: u8 = 2;
/// Cursor stage deleting the remaining resource rows atomically.
const DIR_STAGE_FINAL: u8 = 3;

/// One bounded page of durable database-retirement tasks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbRetirePage {
  /// Decoded retirement tasks on this page.
  pub task_li: Vec<DbRetireTask>,
  /// Key cursor for the next page, or `None` when the prefix is exhausted.
  pub next_cursor: Option<Vec<u8>>,
}

/// Decodes one database-retirement task row and verifies its key identity.
fn decode_db_retire_task(key: &[u8], raw: &[u8]) -> Result<DbRetireTask> {
  let Some((org_id, engine, db_id, generation)) = parse_db_retire_key(key) else {
    return Err(Error::CorruptKey);
  };
  let task = DbRetireTask::decode(raw)?;
  if task.org_id != org_id
    || task.engine != engine
    || task.db_id != db_id
    || task.generation != generation
  {
    return Err(Error::CorruptValue);
  }
  Ok(task)
}

/// Decodes one directory-finalization cursor into its stage and key cursor.
fn decode_dir_cursor(raw: &[u8]) -> Result<(u8, Vec<u8>)> {
  let Some((stage, cursor)) = raw.split_first() else {
    return Ok((DIR_STAGE_GRANT_DB, Vec::new()));
  };
  if *stage > DIR_STAGE_FINAL {
    return Err(Error::CorruptValue);
  }
  Ok((*stage, cursor.to_vec()))
}

/// Encodes one directory-finalization stage and continuation cursor.
fn encode_dir_cursor(stage: u8, cursor: Vec<u8>) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + cursor.len());
  out.push(stage);
  out.extend_from_slice(&cursor);
  out
}

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Retires one database generation and drives it to completion.
  ///
  /// The first transaction freezes login, marks the resource retired and writes
  /// one deduplicated task. Engine prepare, bounded data cleanup and final
  /// directory removal are resumable from the durable task on failure or
  /// process restart.
  pub async fn delete_db(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    generation: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let engine = self
      .start_db_retire(org_id, db_id, generation, budget)
      .await?;
    self
      .drive_db_retire(org_id, engine, db_id, generation, budget)
      .await
  }

  /// Retries every pending database retirement task on this thread.
  pub async fn resume_db_retire(&self, budget: TimeoutBudget) -> Result<usize> {
    let mut done = 0_usize;
    let mut first_err = None;
    let mut cursor = Vec::new();
    loop {
      check_budget(&budget)?;
      let page = self
        .pending_db_retire_page(&cursor, super::super::SCAN_LIMIT, budget)
        .await?;
      for task in page.task_li {
        match self
          .drive_db_retire(
            task.org_id,
            task.engine,
            task.db_id,
            task.generation,
            budget,
          )
          .await
        {
          Ok(()) => done = done.saturating_add(1),
          Err(err) => {
            if first_err.is_none() {
              first_err = Some(err);
            }
          }
        }
      }
      let Some(next) = page.next_cursor else {
        break;
      };
      cursor = next;
    }
    if let Some(err) = first_err {
      return Err(err);
    }
    Ok(done)
  }

  /// Lists every durable database retirement task.
  pub async fn pending_db_retire_li(&self, budget: TimeoutBudget) -> Result<Vec<DbRetireTask>> {
    let mut task_li = Vec::new();
    let mut cursor = Vec::new();
    loop {
      let page = self
        .pending_db_retire_page(&cursor, super::super::SCAN_LIMIT, budget)
        .await?;
      task_li.extend(page.task_li);
      let Some(next) = page.next_cursor else {
        break;
      };
      cursor = next;
    }
    Ok(task_li)
  }

  /// Lists one bounded page of durable database retirement tasks.
  pub async fn pending_db_retire_page(
    &self,
    cursor: &[u8],
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<DbRetirePage> {
    check_budget(&budget)?;
    let txn = self.begin_txn(budget).await?;
    let prefix = db_retire_all_prefix();
    let res = self
      .scan_prefix_page_txn(&txn, &prefix, cursor, limit, budget)
      .await;
    let _ = txn.rollback().await;
    let (pair_li, next_cursor) = res?;
    let mut task_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      task_li.push(decode_db_retire_task(&key, &raw)?);
    }
    Ok(DbRetirePage {
      task_li,
      next_cursor,
    })
  }

  /// Reads one durable retirement task.
  pub async fn get_db_retire_task(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    db_id: DatabaseId,
    generation: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<DbRetireTask>> {
    check_budget(&budget)?;
    let Some(raw) = self
      .get_one(&db_retire_key(org_id, engine, db_id, generation), budget)
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(DbRetireTask::decode(&raw)?))
  }

  /// Freezes one database generation and writes its deduplicated retire task.
  async fn start_db_retire(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    generation: u64,
    budget: TimeoutBudget,
  ) -> Result<EngineKind> {
    let mut attempt = 1;
    loop {
      check_budget(&budget)?;
      let txn = self.begin_txn(budget).await?;
      let ts = hlc_to_tso_u64(txn.start_ts())?;
      let prepare = async {
        let resource_key = db_resource_key(org_id, db_id);
        let Some(raw) = self.get_one_txn(&txn, &resource_key, budget).await? else {
          return Err(Error::Retired);
        };
        let resource = DbResource::decode(&raw)?;
        if resource.org_id != org_id || resource.db_id != db_id || resource.generation != generation
        {
          return Err(Error::Retired);
        }
        let engine = resource.engine;
        let task_key = db_retire_key(org_id, engine, db_id, generation);
        if resource.is_retired() {
          if self.get_one_txn(&txn, &task_key, budget).await?.is_none() {
            return Err(Error::CorruptKey);
          }
          return Ok(Ok(engine));
        }
        let Some(_meta) = self.org_txn(&txn, org_id, budget).await? else {
          return Err(Error::UnknownOrg);
        };
        let Some(install_raw) = self
          .get_one_txn(&txn, &db_install_key(org_id, generation), budget)
          .await?
        else {
          return Err(Error::CorruptKey);
        };
        let locator = parse_install_locator(&install_raw)?;
        if locator.db_id != db_id {
          return Err(Error::CorruptValue);
        }
        let name_key = db_name_key(org_id, resource.namespace, engine, resource.name.as_str());
        let Some(name_raw) = self.get_one_txn(&txn, &name_key, budget).await? else {
          return Err(Error::CorruptKey);
        };
        if decode_u64_be(&name_raw)? != generation {
          return Err(Error::CorruptKey);
        }
        let mut retired = resource.clone();
        retired.retired_at = Some(Tso::new(ts));
        let mut mutation_li = vec![
          CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
          CatalogMutation::lock(&name_key).with_cond(WriteCond::IfPresent),
          CatalogMutation::put(&resource_key, &retired.encode()?).with_cond(WriteCond::IfPresent),
        ];
        let role_key = org_role_key(org_id, engine, locator.role_id);
        if let Some(role_raw) = self.get_one_txn(&txn, &role_key, budget).await? {
          let mut role = OrgRole::decode(&role_raw)?;
          if role.org_id != org_id
            || role.engine != engine
            || role.role_id != locator.role_id
            || role.allowed_db_id != Some(db_id)
          {
            return Err(Error::CorruptValue);
          }
          if role.can_login {
            role.can_login = false;
            mutation_li.push(
              CatalogMutation::put(&role_key, &role.encode()?).with_cond(WriteCond::IfPresent),
            );
          }
        }
        let task = DbRetireTask {
          org_id,
          engine,
          db_id,
          generation,
          phase: DbRetirePhase::Prepare,
          cursor: Vec::new(),
        };
        mutation_li
          .push(CatalogMutation::put(&task_key, &task.encode()?).with_cond(WriteCond::IfAbsent));
        Ok(Err((engine, mutation_li)))
      }
      .await;
      let (engine, mutation_li) = match prepare {
        Ok(Ok(engine)) => {
          let _ = txn.rollback().await;
          return Ok(engine);
        }
        Ok(Err(write)) => write,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
        Ok(_) => return Ok(engine),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Drives one durable retirement task from its persisted phase.
  async fn drive_db_retire(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    db_id: DatabaseId,
    generation: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let task_key = db_retire_key(org_id, engine, db_id, generation);
    loop {
      check_budget(&budget)?;
      let Some(raw) = self.get_one(&task_key, budget).await? else {
        return Ok(());
      };
      let task = DbRetireTask::decode(&raw)?;
      if task.org_id != org_id
        || task.engine != engine
        || task.db_id != db_id
        || task.generation != generation
      {
        return Err(Error::CorruptValue);
      }
      match task.phase {
        DbRetirePhase::Prepare => {
          if prepare_db_retire(
            DbRetireTarget::new(org_id, engine, db_id, generation),
            budget,
          )
          .await?
          .is_none()
          {
            return Err(Error::DbRetirePending {
              org_id,
              engine,
              db_id,
            });
          }
          self
            .advance_db_retire(&task, DbRetirePhase::Cleanup, Vec::new(), budget)
            .await?;
        }
        DbRetirePhase::Cleanup => {
          let Some(batch) = cleanup_db_batch(
            DbRetireTarget::new(org_id, engine, db_id, generation),
            &task.cursor,
            budget,
          )
          .await?
          else {
            return Err(Error::DbRetirePending {
              org_id,
              engine,
              db_id,
            });
          };
          let (phase, cursor) = if batch.done {
            (DbRetirePhase::Directory, Vec::new())
          } else {
            (DbRetirePhase::Cleanup, batch.cursor)
          };
          self.advance_db_retire(&task, phase, cursor, budget).await?;
        }
        DbRetirePhase::Directory => {
          self.finalize_db_directory(&task, budget).await?;
          return Ok(());
        }
      }
    }
  }

  /// Compare-and-swap one task progress update.
  async fn advance_db_retire(
    &self,
    expected: &DbRetireTask,
    phase: DbRetirePhase,
    cursor: Vec<u8>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let task_key = db_retire_key(
      expected.org_id,
      expected.engine,
      expected.db_id,
      expected.generation,
    );
    let mut attempt = 1;
    loop {
      check_budget(&budget)?;
      let txn = self.begin_txn(budget).await?;
      let prepare = async {
        let Some(raw) = self.get_one_txn(&txn, &task_key, budget).await? else {
          return Ok(None);
        };
        let current = DbRetireTask::decode(&raw)?;
        if current != *expected {
          // Another driver already advanced or finished this task.
          return Ok(None);
        }
        let mut next = current;
        next.phase = phase;
        next.cursor = cursor.clone();
        Ok(Some(vec![
          CatalogMutation::put(&task_key, &next.encode()?).with_cond(WriteCond::IfPresent),
        ]))
      }
      .await;
      let Some(mutation_li) = (match prepare {
        Ok(opt) => opt,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      }) else {
        let _ = txn.rollback().await;
        return Ok(());
      };
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
        Ok(_) => return Ok(()),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Scans one bounded page of a directory-finalization prefix.
  async fn scan_retire_page_txn(
    &self,
    txn: &B::Txn,
    prefix: &[u8],
    cursor: &[u8],
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let end = PrefixRange::new(prefix)
      .end()
      .map(<[u8]>::to_vec)
      .ok_or(Error::CorruptKey)?;
    let begin = if cursor.is_empty() {
      prefix.to_vec()
    } else {
      cursor.to_vec()
    };
    if !begin.starts_with(prefix) || begin >= end {
      return Err(Error::CorruptKey);
    }
    let deadline = budget_deadline(budget)?;
    let range = KeyRange::forward(begin, end, RETIRE_BATCH_ROWS as usize);
    Ok(
      txn
        .scan(&range, deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?
        .into_iter()
        .map(|pair| (pair.key, pair.val))
        .collect(),
    )
  }

  /// Returns the dedicated login user of an install when it still belongs to
  /// the retiring database generation.
  async fn retire_dedicated_user_txn(
    &self,
    txn: &B::Txn,
    org_id: OrgId,
    db_id: DatabaseId,
    generation: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<UserId>> {
    let Some(install_raw) = self
      .get_one_txn(txn, &db_install_key(org_id, generation), budget)
      .await?
    else {
      return Ok(None);
    };
    let locator = parse_install_locator(&install_raw)?;
    if locator.db_id != db_id {
      return Err(Error::CorruptValue);
    }
    let login = format!("db_{}", db_id.get());
    let key = user_key(org_id, locator.user_id);
    let Some(raw) = self.get_one_txn(txn, &key, budget).await? else {
      return Ok(None);
    };
    let Ok(user_row) = UserRecord::decode(&raw) else {
      return Ok(None);
    };
    let matched = user_row.org_id == org_id
      && user_row.user_id == locator.user_id
      && user_row.name.as_str() == login.as_str()
      && user_row.dedicated_db_id == Some(db_id);
    Ok(matched.then_some(locator.user_id))
  }

  /// Removes directory rows of one retired generation in bounded, resumable
  /// batches and deletes the resource row only in the final atomic step.
  async fn finalize_db_directory(&self, task: &DbRetireTask, budget: TimeoutBudget) -> Result<()> {
    let org_id = task.org_id;
    let engine = task.engine;
    let db_id = task.db_id;
    let generation = task.generation;
    let task_key = db_retire_key(org_id, engine, db_id, generation);
    let resource_key = db_resource_key(org_id, db_id);
    let mut attempt = 1;
    loop {
      check_budget(&budget)?;
      let txn = self.begin_txn(budget).await?;
      let ts = hlc_to_tso_u64(txn.start_ts())?;
      let prepare = async {
        let Some(task_raw) = self.get_one_txn(&txn, &task_key, budget).await? else {
          return Ok(None);
        };
        let current = DbRetireTask::decode(&task_raw)?;
        if current.org_id != org_id
          || current.engine != engine
          || current.db_id != db_id
          || current.generation != generation
        {
          return Err(Error::CorruptValue);
        }
        let Some(resource_raw) = self.get_one_txn(&txn, &resource_key, budget).await? else {
          return Ok(Some((
            vec![CatalogMutation::delete(&task_key).with_cond(WriteCond::IfPresent)],
            true,
          )));
        };
        let resource = DbResource::decode(&resource_raw)?;
        if resource.org_id != org_id
          || resource.db_id != db_id
          || resource.engine != engine
          || resource.generation != generation
        {
          return Err(Error::CorruptValue);
        }
        let (mut stage, mut cursor) = decode_dir_cursor(&current.cursor)?;
        loop {
          match stage {
            DIR_STAGE_GRANT_DB => {
              let prefix = grant_db_prefix(org_id, db_id);
              let pair_li = self
                .scan_retire_page_txn(&txn, &prefix, &cursor, budget)
                .await?;
              if pair_li.is_empty() {
                stage = DIR_STAGE_GRANT_USER;
                cursor.clear();
                continue;
              }
              let full = pair_li.len() == RETIRE_BATCH_ROWS as usize;
              let next_cursor = if full {
                next_key(&pair_li.last().ok_or(Error::CorruptKey)?.0)
              } else {
                Vec::new()
              };
              let next_stage = if full {
                DIR_STAGE_GRANT_DB
              } else {
                DIR_STAGE_GRANT_USER
              };
              let mut mutation_li = Vec::with_capacity(pair_li.len() * 2 + 1);
              for (fwd_key, _) in &pair_li {
                let Some((_, grant_db, grant_user)) = parse_grant_key(fwd_key) else {
                  return Err(Error::CorruptKey);
                };
                if grant_db != db_id {
                  return Err(Error::CorruptKey);
                }
                mutation_li.push(CatalogMutation::delete(fwd_key));
                mutation_li.push(CatalogMutation::delete(&grant_rev_key(
                  org_id, grant_user, grant_db,
                )));
              }
              let mut next = current.clone();
              next.cursor = encode_dir_cursor(next_stage, next_cursor);
              mutation_li.push(
                CatalogMutation::put(&task_key, &next.encode()?).with_cond(WriteCond::IfPresent),
              );
              return Ok(Some((mutation_li, false)));
            }
            DIR_STAGE_GRANT_USER => {
              let Some(user_id) = self
                .retire_dedicated_user_txn(&txn, org_id, db_id, generation, budget)
                .await?
              else {
                stage = DIR_STAGE_TICKET;
                cursor.clear();
                continue;
              };
              let prefix = grant_user_prefix(org_id, user_id);
              let pair_li = self
                .scan_retire_page_txn(&txn, &prefix, &cursor, budget)
                .await?;
              if pair_li.is_empty() {
                stage = DIR_STAGE_TICKET;
                cursor.clear();
                continue;
              }
              let full = pair_li.len() == RETIRE_BATCH_ROWS as usize;
              let next_cursor = if full {
                next_key(&pair_li.last().ok_or(Error::CorruptKey)?.0)
              } else {
                Vec::new()
              };
              let next_stage = if full {
                DIR_STAGE_GRANT_USER
              } else {
                DIR_STAGE_TICKET
              };
              let mut mutation_li = Vec::with_capacity(pair_li.len() * 2 + 1);
              for (rev_key, _) in &pair_li {
                let Some((_, _, grant_db)) = parse_grant_rev_key(rev_key) else {
                  return Err(Error::CorruptKey);
                };
                mutation_li.push(CatalogMutation::delete(rev_key));
                mutation_li.push(CatalogMutation::delete(&grant_key(org_id, grant_db, user_id)));
              }
              let mut next = current.clone();
              next.cursor = encode_dir_cursor(next_stage, next_cursor);
              mutation_li.push(
                CatalogMutation::put(&task_key, &next.encode()?).with_cond(WriteCond::IfPresent),
              );
              return Ok(Some((mutation_li, false)));
            }
            DIR_STAGE_TICKET => {
              // Keep one tombstone per ticket row so replaying an old ticket is
              // explicitly rejected instead of matching a later resource. The
              // install handoff records `(source, binding, ticket)` directly so
              // tombstoning is a single O(1) point write instead of scanning every
              // historical ticket tombstone in the org.
              let install_key = db_install_key(org_id, generation);
              let mut mutation_li = Vec::with_capacity(2);
              if let Some(install_raw) = self.get_one_txn(&txn, &install_key, budget).await? {
                let locator = parse_install_locator(&install_raw)?;
                if locator.db_id != db_id {
                  return Err(Error::CorruptValue);
                }
                let req_key =
                  db_request_key(org_id, locator.source, resource.namespace, locator.ticket);
                if let Some(req_raw) = self.get_one_txn(&txn, &req_key, budget).await?
                  && req_raw.as_slice() != [0]
                {
                  let row = DbReservation::decode(org_id, &req_raw)?;
                  if row.token == generation && row.engine == engine {
                    mutation_li
                      .push(CatalogMutation::put(&req_key, &[0]).with_cond(WriteCond::IfPresent));
                  }
                }
              }
              if mutation_li.is_empty() {
                stage = DIR_STAGE_FINAL;
                cursor.clear();
                continue;
              }
              let mut next = current.clone();
              next.cursor = encode_dir_cursor(DIR_STAGE_FINAL, Vec::new());
              mutation_li.push(
                CatalogMutation::put(&task_key, &next.encode()?).with_cond(WriteCond::IfPresent),
              );
              return Ok(Some((mutation_li, false)));
            }
            DIR_STAGE_FINAL => {
              let mut mutation_li = Vec::new();
              if self.get_one_txn(&txn, &org_key(org_id), budget).await?.is_some() {
                mutation_li
                  .push(CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent));
                mutation_li.push(CatalogMutation::put(
                  &org_rbac_fence_key(org_id),
                  &ts.to_be_bytes(),
                ));
              }
              let name_key =
                db_name_key(org_id, resource.namespace, engine, resource.name.as_str());
              if let Some(name_raw) = self.get_one_txn(&txn, &name_key, budget).await?
                && decode_u64_be(&name_raw)? == generation
              {
                mutation_li.push(CatalogMutation::delete(&name_key).with_cond(WriteCond::IfPresent));
              }
              let install_key = db_install_key(org_id, generation);
              if let Some(install_raw) = self.get_one_txn(&txn, &install_key, budget).await? {
                let locator = parse_install_locator(&install_raw)?;
                if locator.db_id != db_id {
                  return Err(Error::CorruptValue);
                }
                let login = format!("db_{}", db_id.get());
                let role_key = org_role_key(org_id, engine, locator.role_id);
                if let Some(role_raw) = self.get_one_txn(&txn, &role_key, budget).await? {
                  let role = OrgRole::decode(&role_raw)?;
                  if role.org_id != org_id
                    || role.engine != engine
                    || role.role_id != locator.role_id
                    || role.allowed_db_id != Some(db_id)
                  {
                    return Err(Error::CorruptValue);
                  }
                  self
                    .append_role_delete_mutations_txn(&txn, &role, budget, &mut mutation_li)
                    .await?;
                }
                let user_key = user_key(org_id, locator.user_id);
                if let Some(raw) = self.get_one_txn(&txn, &user_key, budget).await?
                  && let Ok(user_row) = UserRecord::decode(&raw)
                  && user_row.org_id == org_id
                  && user_row.user_id == locator.user_id
                  && user_row.name.as_str() == login.as_str()
                  && user_row.dedicated_db_id == Some(db_id)
                {
                  mutation_li
                    .push(CatalogMutation::delete(&user_key).with_cond(WriteCond::IfPresent));
                  mutation_li.push(CatalogMutation::delete(&user_org_index_key(locator.user_id)));
                  let name_key = user_name_key(org_id, &login);
                  if let Some(raw) = self.get_one_txn(&txn, &name_key, budget).await?
                    && decode_u64_be(&raw)? == locator.user_id.get()
                  {
                    mutation_li
                      .push(CatalogMutation::delete(&name_key).with_cond(WriteCond::IfPresent));
                  }
                }
                mutation_li
                  .push(CatalogMutation::delete(&install_key).with_cond(WriteCond::IfPresent));
              }
              mutation_li.push(CatalogMutation::delete(&resource_key).with_cond(WriteCond::IfPresent));
              mutation_li.push(CatalogMutation::delete(&db_org_index_key(db_id)));
              mutation_li.push(CatalogMutation::delete(&task_key).with_cond(WriteCond::IfPresent));
              return Ok(Some((mutation_li, true)));
            }
            _ => return Err(Error::CorruptValue),
          }
        }
      }
      .await;
      let Some((mutation_li, final_step)) = (match prepare {
        Ok(opt) => opt,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      }) else {
        let _ = txn.rollback().await;
        return Ok(());
      };
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
        Ok(_) if final_step => return Ok(()),
        Ok(_) => {
          attempt = 1;
        }
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }
}
