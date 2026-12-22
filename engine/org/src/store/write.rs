//! Org deletion, durability and incremental ACL row writes.
//!
//! Deletion first commits a durable task that freezes the org and records the
//! deletion intent before any irreversible engine operation. Recovery scans
//! that task, rechecks ownership, captures the reclaim token of every engine,
//! removes the org directory together with the advanced task phase, and only
//! reports success after every engine cleanup record has been completed and
//! removed. ACL writes touch only the row they own, and the commit timestamp
//! they return is what the CDC stream publishes to invalidate cached snapshots.

use anydb_base::{EngineKind, OrgId, PrefixRange, RoleId, TimeoutBudget, Tso};
use anydb_catalog::CatalogMutation;
use anydb_kv_spi::{KeyRange, KvStore, KvTxn, WriteCond};
use ordkey::next_key;

use super::{OrgMetaRecorder, OrgStore, retry_cas};
use crate::{
  Error,
  destroy::{finish_org_destroy, has_org_destroy_hook, prepare_org_destroy},
  error::{Result, budget_deadline, check_budget, map_kv_err},
  key::{
    acl_doc_key, acl_doc_prefix, acl_key, db_resource_prefix, engine_alloc_prefix,
    org_destroy_all_prefix, org_destroy_key, org_key, org_name_key, org_rbac_fence_key,
  },
  model::{
    AclDoc, AclDocKind, AclRecord, DbResource, EngineAllocation, OrgDestroyPhase, OrgDestroyStep,
    OrgDestroyTask, OrgMetaRow,
  },
};

mod acl;
mod task;
pub use task::OrgDestroyPage;
use task::*;

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Records the durable deletion intent and freezes the org before callers run
  /// irreversible work that precedes the org directory removal.
  ///
  /// `DROP ORG` calls this before tearing down its PostgreSQL databases. The
  /// commit both marks the org suspended (the shared r7t1e revocation path) and
  /// writes the intent task, so a crash after this point is discovered by
  /// [`Self::resume_org_destroy`] without reissuing the delete command.
  pub async fn begin_org_destroy(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<()> {
    self.begin_org_destroy_intent(org_id, budget).await
  }

  /// Records that the caller completed engine-side operations that precede the
  /// org directory removal, so recovery does not repeat them.
  pub async fn mark_org_destroy_dbs_cleared(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let key = org_destroy_key(org_id);
    let mut attempt = 1;
    loop {
      let txn = self.begin_txn(budget).await?;
      let prepare = async {
        let Some(raw) = self.get_one_txn(&txn, &key, budget).await? else {
          return Ok(None);
        };
        let mut task = OrgDestroyTask::decode(&raw)?;
        if task.org_id != org_id {
          return Err(Error::CorruptKey);
        }
        if task.dbs_cleared {
          return Ok(None);
        }
        task.dbs_cleared = true;
        Ok(Some(vec![
          CatalogMutation::put(&key, &task.encode()?).with_cond(WriteCond::IfPresent),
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

  /// Reads one durable org-destroy task.
  pub async fn get_org_destroy_task(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgDestroyTask>> {
    let key = org_destroy_key(org_id);
    let Some(raw) = self.get_one(&key, budget).await? else {
      return Ok(None);
    };
    let task = OrgDestroyTask::decode(&raw)?;
    if task.org_id != org_id {
      return Err(Error::CorruptKey);
    }
    Ok(Some(task))
  }

  /// Deletes every row of one org and finishes every engine cleanup.
  ///
  /// The intent and frozen org state commit first, then every engine captures
  /// its reclaim token, the org directory is removed together with the
  /// advanced task phase, and finally every engine cleanup is driven to
  /// completion. The call reports success only after the task is removed; an
  /// offline or failing engine leaves the task durable for recovery.
  pub async fn delete_org(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<()> {
    // A direct delete has not torn down any engine-side database resources
    // yet, so the task must record `dbs_cleared = false` and let each engine
    // preparation mark its own progress.
    self.begin_org_destroy_intent(org_id, budget).await?;
    let Some(task) = self.get_org_destroy_task(org_id, budget).await? else {
      return Ok(());
    };
    self.drive_org_destroy(org_id, task, budget).await
  }

  /// Commits the deletion intent and freezes one org in a single transaction.
  ///
  /// An existing task is preserved so a retry never rewinds durable progress.
  /// A missing org without a task is treated as an idempotent delete.
  async fn begin_org_destroy_intent(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<()> {
    let task_key = org_destroy_key(org_id);
    let main_key = org_key(org_id);
    let mut attempt = 1;
    loop {
      let txn = self.begin_txn(budget).await?;
      let prepare = async {
        let task_raw = self.get_one_txn(&txn, &task_key, budget).await?;
        let main_raw = self.get_one_txn(&txn, &main_key, budget).await?;
        if let Some(raw) = task_raw {
          let task = OrgDestroyTask::decode(&raw)?;
          if task.org_id != org_id {
            return Err(Error::CorruptKey);
          }
          if let Some(main_raw) = main_raw {
            let meta_row = OrgMetaRow::decode(&main_raw)?;
            if meta_row.meta.org_id != org_id || meta_row.meta.name.as_str() != task.name.as_str() {
              return Err(Error::CorruptKey);
            }
            if meta_row.meta.suspended {
              return Ok(None);
            }
            let mut meta = meta_row.meta.clone();
            meta.suspended = true;
            let row = OrgMetaRow {
              meta,
              commit_ts: Tso::ZERO,
            };
            return Ok(Some(vec![
              CatalogMutation::put(&main_key, &row.encode()?).with_cond(WriteCond::IfPresent),
            ]));
          }
          return Ok(None);
        }
        let Some(main_raw) = main_raw else {
          return Ok(None);
        };
        let meta_row = OrgMetaRow::decode(&main_raw)?;
        if meta_row.meta.org_id != org_id {
          return Err(Error::CorruptKey);
        }
        let mut meta = meta_row.meta.clone();
        meta.suspended = true;
        let name = meta.name.clone();
        let row = OrgMetaRow {
          meta,
          commit_ts: Tso::ZERO,
        };
        // A fresh task has not torn down any engine-side database work yet;
        // `mark_org_destroy_dbs_cleared` advances that flag only after an engine
        // or the drop command finished it.
        let task = OrgDestroyTask {
          org_id,
          name,
          phase: OrgDestroyPhase::Intent,
          dbs_cleared: false,
          step_li: Vec::new(),
        };
        Ok(Some(vec![
          CatalogMutation::put(&main_key, &row.encode()?).with_cond(WriteCond::IfPresent),
          CatalogMutation::put(&task_key, &task.encode()?).with_cond(WriteCond::IfAbsent),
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

  /// Drives one durable org-destroy task to the next recoverable boundary.
  async fn drive_org_destroy(
    &self,
    org_id: OrgId,
    task: OrgDestroyTask,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if task.org_id != org_id {
      return Err(Error::CorruptKey);
    }
    validate_destroy_step_li(&task.step_li)?;
    match task.phase {
      OrgDestroyPhase::Intent => self.drive_org_destroy_intent(org_id, task, budget).await,
      OrgDestroyPhase::DirectoryDeleted => self.finish_org_destroy_task(org_id, task, budget).await,
    }
  }

  /// Rechecks ownership, prepares engines and removes the org directory.
  async fn drive_org_destroy_intent(
    &self,
    org_id: OrgId,
    task: OrgDestroyTask,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let txn = self.begin_txn(budget).await?;
    let main_key = org_key(org_id);
    let main_raw = match self.get_one_txn(&txn, &main_key, budget).await {
      Ok(Some(raw)) => raw,
      Ok(None) => {
        let _ = txn.rollback().await;
        return Err(Error::OrgDestroy(String::from(
          "org directory vanished before destroy commit",
        )));
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let meta_row = match OrgMetaRow::decode(&main_raw) {
      Ok(row) => row,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if meta_row.meta.org_id != org_id || meta_row.meta.name.as_str() != task.name.as_str() {
      let _ = txn.rollback().await;
      return Err(Error::CorruptKey);
    }
    if !meta_row.meta.suspended {
      let mut meta = meta_row.meta.clone();
      meta.suspended = true;
      let row = OrgMetaRow {
        meta,
        commit_ts: Tso::ZERO,
      };
      let encoded = match row.encode() {
        Ok(raw) => raw,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let mutation_li =
        vec![CatalogMutation::put(&main_key, &encoded).with_cond(WriteCond::IfPresent)];
      self.mutate_meta_txn(txn, mutation_li, budget).await?;
    } else {
      let _ = txn.rollback().await;
    }
    let engine_li = self.destroy_manifest_engines(org_id, budget).await?;
    let mut step_li = Vec::with_capacity(engine_li.len());
    for engine in engine_li {
      let reclaim_token = prepare_org_destroy(engine, org_id, budget)
        .await?
        .unwrap_or(0);
      step_li.push(OrgDestroyStep {
        engine,
        reclaim_token,
      });
    }
    // Engine prepare hooks may update the task (the PostgreSQL hook records
    // that its pre-directory database work completed), so re-read the durable
    // record before committing the directory transaction.
    let task_now = self
      .get_org_destroy_task(org_id, budget)
      .await?
      .ok_or_else(|| Error::OrgDestroy(String::from("org destroy task vanished during prepare")))?;
    if task_now.org_id != org_id || task_now.name.as_str() != task.name.as_str() {
      return Err(Error::CorruptKey);
    }
    if task_now.phase == OrgDestroyPhase::DirectoryDeleted {
      return self.finish_org_destroy_task(org_id, task_now, budget).await;
    }
    self
      .commit_org_directory_delete(org_id, task_now, step_li, budget)
      .await
  }

  /// Scans and validates the resource manifest of one org being destroyed.
  ///
  /// A database resource whose engine has no allocation is an incomplete
  /// manifest: the org stays frozen with its intent task pending instead of
  /// guessing a reclaim scope.
  async fn destroy_manifest_engines(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<EngineKind>> {
    let txn = self.begin_txn(budget).await?;
    let res = async {
      let alloc_pair = self
        .scan_all_txn(&txn, engine_alloc_prefix(org_id), budget)
        .await?;
      let mut alloc_li = [false; EngineKind::ALL.len()];
      for (_, raw) in &alloc_pair {
        let allocation = EngineAllocation::decode(raw)?;
        if allocation.org_id != org_id {
          return Err(Error::CorruptKey);
        }
        let idx = allocation.engine as usize;
        if alloc_li[idx] {
          return Err(Error::CorruptKey);
        }
        alloc_li[idx] = true;
      }
      let prefix = db_resource_prefix(org_id);
      let end = PrefixRange::new(&prefix)
        .end()
        .map(<[u8]>::to_vec)
        .unwrap_or_default();
      let mut cursor = prefix;
      loop {
        let deadline = budget_deadline(budget)?;
        let range = KeyRange::forward(cursor.clone(), end.clone(), 256);
        let pair_li = txn
          .scan(&range, deadline)
          .await
          .map_err(|err| map_kv_err(err, budget))?;
        let Some(last) = pair_li.last() else {
          break;
        };
        let full = pair_li.len() == 256;
        cursor = next_key(&last.key);
        for pair in &pair_li {
          let resource = DbResource::decode(&pair.val)?;
          if resource.org_id != org_id {
            return Err(Error::CorruptKey);
          }
          if !alloc_li[resource.engine as usize] {
            return Err(Error::OrgDestroy(String::from(
              "org resource manifest is incomplete: database resource lacks engine allocation",
            )));
          }
        }
        if !full {
          break;
        }
      }
      let mut engine_li = Vec::new();
      for (idx, engine) in EngineKind::ALL.iter().enumerate() {
        if alloc_li[idx] || has_org_destroy_hook(*engine) {
          engine_li.push(*engine);
        }
      }
      Ok(engine_li)
    }
    .await;
    let _ = txn.rollback().await;
    res
  }

  /// Removes the frozen org directory and advances the task phase atomically.
  async fn commit_org_directory_delete(
    &self,
    org_id: OrgId,
    task: OrgDestroyTask,
    step_li: Vec<OrgDestroyStep>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.cleanup_org_directory_batches(org_id, budget).await?;
    let txn = self.begin_txn(budget).await?;
    let task_name = task.name.clone();
    let prepare = async {
      let main_key = org_key(org_id);
      let Some(main_raw) = self.get_one_txn(&txn, &main_key, budget).await? else {
        return Err(Error::OrgDestroy(String::from(
          "org directory vanished before destroy commit",
        )));
      };
      let meta_row = OrgMetaRow::decode(&main_raw)?;
      if meta_row.meta.org_id != org_id
        || meta_row.meta.name.as_str() != task_name.as_str()
        || !meta_row.meta.suspended
      {
        return Err(Error::CorruptKey);
      }
      let alloc_pair = self
        .scan_all_txn(&txn, engine_alloc_prefix(org_id), budget)
        .await?;
      for (_, raw) in &alloc_pair {
        let allocation = EngineAllocation::decode(raw)?;
        if allocation.org_id != org_id {
          return Err(Error::CorruptKey);
        }
      }
      let mut key_li = vec![
        main_key,
        org_name_key(meta_row.meta.name.as_str()),
        org_rbac_fence_key(org_id),
      ];
      key_li.extend(alloc_pair.into_iter().map(|(key, _)| key));
      let mut mutation_li: Vec<CatalogMutation> = key_li
        .iter()
        .enumerate()
        .map(|(idx, key)| {
          let entry = CatalogMutation::delete(key);
          if idx == 0 {
            entry.with_cond(WriteCond::IfPresent)
          } else {
            entry
          }
        })
        .collect();
      mutation_li.push(CatalogMutation::delete(&org_destroy_progress_key(org_id)));
      let mut next_task = task;
      next_task.phase = OrgDestroyPhase::DirectoryDeleted;
      next_task.step_li = step_li;
      let task_key = org_destroy_key(org_id);
      mutation_li
        .push(CatalogMutation::put(&task_key, &next_task.encode()?).with_cond(WriteCond::IfPresent));
      Ok((mutation_li, next_task))
    }
    .await;
    let (mutation_li, next_task) = match prepare {
      Ok(res) => res,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    self.mutate_meta_txn(txn, mutation_li, budget).await?;
    self
      .finish_org_destroy_task(org_id, next_task, budget)
      .await
  }

  /// Removes every child directory row in bounded, resumable transactions.
  ///
  /// Each round scans one fixed-snapshot page of the current stage and commits
  /// its deletions together with the advanced progress row, so a crash resumes
  /// from the last committed cursor instead of rescanning the whole org.
  async fn cleanup_org_directory_batches(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let progress_key = org_destroy_progress_key(org_id);
    let mut attempt = 1;
    'round: loop {
      check_budget(&budget)?;
      let txn = self.begin_txn(budget).await?;
      let prepare = async {
        let progress_raw = self.get_one_txn(&txn, &progress_key, budget).await?;
        let progress_present = progress_raw.is_some();
        let (mut stage, mut cursor) = match progress_raw {
          Some(raw) => decode_destroy_progress(&raw)?,
          None => (0_u32, Vec::new()),
        };
        while stage < DESTROY_STAGE_CNT {
          let prefix = destroy_stage_prefix(stage, org_id)?;
          let end = PrefixRange::new(&prefix)
            .end()
            .map(<[u8]>::to_vec)
            .ok_or(Error::CorruptKey)?;
          let begin = if cursor.is_empty() {
            prefix.clone()
          } else {
            cursor.clone()
          };
          if !begin.starts_with(&prefix) || begin >= end {
            return Err(Error::CorruptKey);
          }
          let deadline = budget_deadline(budget)?;
          let range = KeyRange::forward(begin, end, DESTROY_BATCH_ROWS as usize);
          let pair_li = txn
            .scan(&range, deadline)
            .await
            .map_err(|err| map_kv_err(err, budget))?;
          if pair_li.is_empty() {
            stage += 1;
            cursor.clear();
            continue;
          }
          let full = pair_li.len() == DESTROY_BATCH_ROWS as usize;
          let next_stage = if full { stage } else { stage + 1 };
          let next_cursor = if full {
            pair_li
              .last()
              .map(|pair| next_key(&pair.key))
              .ok_or(Error::CorruptKey)?
          } else {
            Vec::new()
          };
          let mut mutation_li = Vec::with_capacity(pair_li.len() * 2 + 2);
          mutation_li.push(
            CatalogMutation::put(
              &progress_key,
              &encode_destroy_progress(next_stage, &next_cursor),
            )
            .with_cond(if progress_present {
              WriteCond::IfPresent
            } else {
              WriteCond::IfAbsent
            }),
          );
          for pair in &pair_li {
            push_destroy_stage_mutation(stage, org_id, &pair.key, &pair.val, &mut mutation_li)?;
          }
          return Ok(Some(mutation_li));
        }
        Ok(None)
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
        Ok(_) => {
          attempt = 1;
          continue 'round;
        }
        Err(err) => {
          retry_cas(&mut attempt, err, budget).await?;
          continue 'round;
        }
      }
    }
  }

  /// Finishes every captured engine step and removes the task only on success.
  async fn finish_org_destroy_task(
    &self,
    org_id: OrgId,
    task: OrgDestroyTask,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if self.get_one(&org_key(org_id), budget).await?.is_some() {
      return Err(Error::OrgDestroy(String::from(
        "org directory still present after destroy commit",
      )));
    }
    let mut pending = false;
    let mut first_err = None;
    for step in &task.step_li {
      match finish_org_destroy(step.engine, org_id, step.reclaim_token, budget).await {
        Ok(true) => {}
        Ok(false) => pending = true,
        Err(err) => {
          pending = true;
          if first_err.is_none() {
            first_err = Some(err);
          }
        }
      }
    }
    if pending {
      return Err(first_err.unwrap_or(Error::OrgDestroyPending { org_id }));
    }
    self.delete_org_destroy_task(org_id, budget).await
  }

  /// Lists every durable org-destroy task awaiting cleanup.
  pub async fn pending_destroy_li(&self, budget: TimeoutBudget) -> Result<Vec<OrgDestroyTask>> {
    let mut task_li = Vec::new();
    let mut cursor = Vec::new();
    loop {
      let page = self
        .pending_destroy_page(&cursor, super::SCAN_LIMIT, budget)
        .await?;
      task_li.extend(page.task_li);
      let Some(next) = page.next_cursor else {
        break;
      };
      cursor = next;
    }
    Ok(task_li)
  }

  /// Lists one bounded page of durable org-destroy tasks awaiting cleanup.
  pub async fn pending_destroy_page(
    &self,
    cursor: &[u8],
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<OrgDestroyPage> {
    check_budget(&budget)?;
    let txn = self.begin_txn(budget).await?;
    let prefix = org_destroy_all_prefix();
    let res = self
      .scan_prefix_page_txn(&txn, &prefix, cursor, limit, budget)
      .await;
    let _ = txn.rollback().await;
    let (pair_li, next_cursor) = res?;
    let mut task_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      if let Some(task) = decode_org_destroy_task(&key, &raw)? {
        task_li.push(task);
      }
    }
    Ok(OrgDestroyPage {
      task_li,
      next_cursor,
    })
  }

  /// Whether `org_id` still has any pending engine cleanup task.
  ///
  /// Any durable task blocks recreating the same org id, including one whose
  /// engine is offline and has no reclaim token yet. Otherwise a later runtime
  /// would advance and reclaim the old generation after the new org already
  /// wrote into the shared namespace.
  pub async fn pending_org_destroy(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<bool> {
    Ok(self.get_org_destroy_task(org_id, budget).await?.is_some())
  }

  /// Retries every pending org-destroy task and takes over interrupted ones.
  ///
  /// A task in the intent phase rewinds through ownership verification, engine
  /// preparation and the directory transaction; a task past the directory
  /// removal replays only the idempotent engine finish. Tasks whose engine is
  /// offline or failing stay durable and the first failure is returned after
  /// all other tasks have been attempted.
  pub async fn resume_org_destroy(&self, budget: TimeoutBudget) -> Result<usize> {
    let mut done = 0_usize;
    let mut first_err = None;
    let mut cursor = Vec::new();
    loop {
      check_budget(&budget)?;
      let page = self
        .pending_destroy_page(&cursor, super::SCAN_LIMIT, budget)
        .await?;
      for task in page.task_li {
        let org_id = task.org_id;
        match self.drive_org_destroy(org_id, task, budget).await {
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

  /// Removes one completed org-destroy task.
  async fn delete_org_destroy_task(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<()> {
    let key = org_destroy_key(org_id);
    let progress_key = org_destroy_progress_key(org_id);
    self
      .mutate_meta(
        vec![
          CatalogMutation::delete(&key),
          CatalogMutation::delete(&progress_key),
        ],
        budget,
      )
      .await?;
    Ok(())
  }

  /// Mutates one RBAC row only while the owning org still accepts writes.
  ///
  /// The org main row is locked in the same transaction, so a concurrent
  /// suspend or destroy intent conflicts and the retry observes the gate.
  async fn mutate_active_org_row(
    &self,
    org_id: OrgId,
    key: Vec<u8>,
    value: Option<&[u8]>,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let mut attempt = 1;
    loop {
      let txn = self.begin_txn(budget).await?;
      if let Err(err) = self.active_org_txn(&txn, org_id, budget).await {
        let _ = txn.rollback().await;
        return Err(err);
      }
      let row = match value {
        Some(raw) => CatalogMutation::put(&key, raw),
        None => CatalogMutation::delete(&key),
      };
      let mutation_li = vec![
        CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
        row,
      ];
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
        Ok(commit_ts) => return Ok(Tso::new(commit_ts)),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }
}
