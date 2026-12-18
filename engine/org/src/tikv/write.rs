//! Org deletion, durability and incremental ACL row writes.
//!
//! Deletion first commits a durable task that freezes the org and records the
//! deletion intent before any irreversible engine operation. Recovery scans
//! that task, rechecks ownership, captures the reclaim token of every engine,
//! removes the org directory together with the advanced task phase, and only
//! reports success after every engine cleanup record has been completed and
//! removed. ACL writes touch only the row they own, and the commit timestamp
//! they return is what the CDC stream publishes to invalidate cached snapshots.

use anydb_base::{EngineKind, OrgId, RoleId, TimeoutBudget, Tso, cas_backoff_wait};
use anydb_catalog::is_cas_conflict;
use anydb_kv::{KvClient, MutationEntry};
use anydb_kv_proto::kvrpcpb::Assertion;

use super::{MAX_CAS_ROUND, TiKvOrgStore};
use crate::{
  Error,
  destroy::{finish_org_destroy, has_org_destroy_hook, prepare_org_destroy},
  error::Result,
  key::{
    acl_doc_key, acl_doc_org_prefix, acl_doc_prefix, acl_key, acl_prefix, conn_lease_org_prefix,
    db_install_org_prefix, db_name_org_prefix, db_org_index_key, db_request_org_prefix,
    db_resource_prefix, db_retire_prefix, engine_alloc_prefix, grant_org_prefix,
    grant_rev_org_prefix, org_binding_key, org_binding_org_prefix, org_destroy_all_prefix,
    org_destroy_key, org_key, org_name_key, org_rbac_fence_key, org_role_prefix,
    parse_db_resource_key, parse_org_binding_org_key, parse_org_destroy_key, parse_user_key,
    platform_binding_prefix, user_name_org_prefix, user_org_index_key, user_org_prefix,
  },
  model::{
    AclDoc, AclDocKind, AclRecord, DbResource, EngineAllocation, OrgDestroyPhase, OrgDestroyStep,
    OrgDestroyTask, OrgMetaRow,
  },
};

/// Whether one store error is an optimistic conflict that can be retried.
fn is_cas_conflict_err(error: &crate::Error) -> bool {
  matches!(error, Error::Kv(err) if is_cas_conflict(err))
}

/// Rejects duplicate engine steps in one durable org-destroy task.
fn validate_destroy_step_li(step_li: &[OrgDestroyStep]) -> Result<()> {
  let mut seen = [false; EngineKind::ALL.len()];
  for step in step_li {
    let idx = step.engine as usize;
    if idx >= seen.len() || seen[idx] {
      return Err(Error::CorruptValue);
    }
    seen[idx] = true;
  }
  Ok(())
}

impl<B: KvClient + Clone + 'static> TiKvOrgStore<B> {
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
    for attempt in 0..MAX_CAS_ROUND {
      let ts = self.backend.tso().await?;
      let Some(raw) = self.get_one(&key, ts, budget).await? else {
        return Ok(());
      };
      let mut task = OrgDestroyTask::decode(&raw)?;
      if task.org_id != org_id {
        return Err(Error::CorruptKey);
      }
      if task.dbs_cleared {
        return Ok(());
      }
      task.dbs_cleared = true;
      let mutation_li =
        vec![MutationEntry::put(&key, &task.encode()?).with_assertion(Assertion::Exist)];
      match self.mutate(ts, mutation_li, &key, budget).await {
        Ok(_) => return Ok(()),
        Err(err) if is_cas_conflict_err(&err) && attempt + 1 < MAX_CAS_ROUND => {
          cas_backoff_wait(attempt, budget).await?;
        }
        Err(err) => return Err(err),
      }
    }
    Err(Error::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  /// Reads one durable org-destroy task.
  pub async fn get_org_destroy_task(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgDestroyTask>> {
    let ts = self.backend.tso().await?;
    let key = org_destroy_key(org_id);
    let Some(raw) = self.get_one(&key, ts, budget).await? else {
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
    for attempt in 0..MAX_CAS_ROUND {
      let ts = self.backend.tso().await?;
      let task_raw = self.get_one(&task_key, ts, budget).await?;
      let main_raw = self.get_one(&main_key, ts, budget).await?;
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
            return Ok(());
          }
          let mut meta = meta_row.meta.clone();
          meta.suspended = true;
          let row = OrgMetaRow {
            meta,
            commit_ts: Tso::ZERO,
          };
          let mutation_li =
            vec![MutationEntry::put(&main_key, &row.encode()?).with_assertion(Assertion::Exist)];
          match self.mutate(ts, mutation_li, &main_key, budget).await {
            Ok(_) => return Ok(()),
            Err(err) if is_cas_conflict_err(&err) && attempt + 1 < MAX_CAS_ROUND => {
              cas_backoff_wait(attempt, budget).await?;
            }
            Err(err) => return Err(err),
          }
        } else {
          return Ok(());
        }
        continue;
      }
      let Some(main_raw) = main_raw else {
        return Ok(());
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
      let mutation_li = vec![
        MutationEntry::put(&main_key, &row.encode()?).with_assertion(Assertion::Exist),
        MutationEntry::put(&task_key, &task.encode()?).with_assertion(Assertion::NotExist),
      ];
      match self.mutate(ts, mutation_li, &main_key, budget).await {
        Ok(_) => return Ok(()),
        Err(err) if is_cas_conflict_err(&err) && attempt + 1 < MAX_CAS_ROUND => {
          cas_backoff_wait(attempt, budget).await?;
        }
        Err(err) => return Err(err),
      }
    }
    Err(Error::Conflict {
      attempt: MAX_CAS_ROUND,
    })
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
    let ts = self.backend.tso().await?;
    let main_key = org_key(org_id);
    let Some(main_raw) = self.get_one(&main_key, ts, budget).await? else {
      return Err(Error::OrgDestroy(String::from(
        "org directory vanished before destroy commit",
      )));
    };
    let meta_row = OrgMetaRow::decode(&main_raw)?;
    if meta_row.meta.org_id != org_id || meta_row.meta.name.as_str() != task.name.as_str() {
      return Err(Error::CorruptKey);
    }
    if !meta_row.meta.suspended {
      let mut meta = meta_row.meta.clone();
      meta.suspended = true;
      let row = OrgMetaRow {
        meta,
        commit_ts: Tso::ZERO,
      };
      let mutation_li =
        vec![MutationEntry::put(&main_key, &row.encode()?).with_assertion(Assertion::Exist)];
      self.mutate(ts, mutation_li, &main_key, budget).await?;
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
    let ts = self.backend.tso().await?;
    let alloc_pair = self
      .scan_all(engine_alloc_prefix(org_id), ts, budget)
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
    let resource_pair = self
      .scan_all(db_resource_prefix(org_id), ts, budget)
      .await?;
    for (_, raw) in &resource_pair {
      let resource = DbResource::decode(raw)?;
      if resource.org_id != org_id {
        return Err(Error::CorruptKey);
      }
      if !alloc_li[resource.engine as usize] {
        return Err(Error::OrgDestroy(String::from(
          "org resource manifest is incomplete: database resource lacks engine allocation",
        )));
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

  /// Removes the frozen org directory and advances the task phase atomically.
  async fn commit_org_directory_delete(
    &self,
    org_id: OrgId,
    task: OrgDestroyTask,
    step_li: Vec<OrgDestroyStep>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let ts = self.backend.tso().await?;
    let main_key = org_key(org_id);
    let Some(main_raw) = self.get_one(&main_key, ts, budget).await? else {
      return Err(Error::OrgDestroy(String::from(
        "org directory vanished before destroy commit",
      )));
    };
    let meta_row = OrgMetaRow::decode(&main_raw)?;
    if meta_row.meta.org_id != org_id
      || meta_row.meta.name.as_str() != task.name.as_str()
      || !meta_row.meta.suspended
    {
      return Err(Error::CorruptKey);
    }
    let alloc_pair = self
      .scan_all(engine_alloc_prefix(org_id), ts, budget)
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
    // Remove every source binding owned by this org so an old binding can never
    // resolve to a later organization that reuses the same identifier.
    for (key, _) in self
      .scan_all(org_binding_org_prefix(org_id), ts, budget)
      .await?
    {
      let Some((owner, source, binding)) = parse_org_binding_org_key(&key) else {
        return Err(Error::CorruptKey);
      };
      if owner != org_id {
        return Err(Error::CorruptKey);
      }
      key_li.push(key);
      key_li.push(org_binding_key(source, binding));
    }
    for begin in [
      org_role_prefix(org_id),
      acl_prefix(org_id),
      platform_binding_prefix(org_id),
      acl_doc_org_prefix(org_id),
      conn_lease_org_prefix(org_id),
      db_install_org_prefix(org_id),
      db_name_org_prefix(org_id),
      user_org_prefix(org_id),
      user_name_org_prefix(org_id),
      grant_org_prefix(org_id),
      grant_rev_org_prefix(org_id),
      db_resource_prefix(org_id),
      db_retire_prefix(org_id),
    ] {
      let pair_li = self.scan_all(begin, ts, budget).await?;
      for (key, _) in pair_li {
        if let Some((owner, db_id)) = parse_db_resource_key(&key)
          && owner == org_id
        {
          key_li.push(db_org_index_key(db_id));
        } else if let Some((owner, user_id)) = parse_user_key(&key)
          && owner == org_id
        {
          key_li.push(user_org_index_key(user_id));
        }
        key_li.push(key);
      }
    }
    let mut tombstone_li = Vec::new();
    for (key, raw) in self
      .scan_all(db_request_org_prefix(org_id), ts, budget)
      .await?
    {
      if raw != [0] {
        tombstone_li.push(key);
      }
    }
    let primary = key_li[0].clone();
    let mut mutation_li: Vec<MutationEntry> = key_li
      .iter()
      .enumerate()
      .map(|(idx, key)| {
        let entry = MutationEntry::delete(key);
        if idx == 0 {
          entry.with_assertion(Assertion::Exist)
        } else {
          entry
        }
      })
      .collect();
    for key in tombstone_li {
      mutation_li.push(MutationEntry::put(&key, &[0]).with_assertion(Assertion::Exist));
    }
    let mut next_task = task;
    next_task.phase = OrgDestroyPhase::DirectoryDeleted;
    next_task.step_li = step_li;
    let task_key = org_destroy_key(org_id);
    mutation_li
      .push(MutationEntry::put(&task_key, &next_task.encode()?).with_assertion(Assertion::Exist));
    self.mutate(ts, mutation_li, &primary, budget).await?;
    self
      .finish_org_destroy_task(org_id, next_task, budget)
      .await
  }

  /// Finishes every captured engine step and removes the task only on success.
  async fn finish_org_destroy_task(
    &self,
    org_id: OrgId,
    task: OrgDestroyTask,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let ts = self.backend.tso().await?;
    if self.get_one(&org_key(org_id), ts, budget).await?.is_some() {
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
    let read_ts = self.backend.tso().await?;
    let pair_li = self
      .scan_all(org_destroy_all_prefix(), read_ts, budget)
      .await?;
    let mut task_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some(org_id) = parse_org_destroy_key(&key) else {
        return Err(Error::CorruptKey);
      };
      let task = OrgDestroyTask::decode(&raw)?;
      if task.org_id != org_id {
        return Err(Error::CorruptKey);
      }
      task_li.push(task);
    }
    Ok(task_li)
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
    let task_li = self.pending_destroy_li(budget).await?;
    let mut done = 0_usize;
    let mut first_err = None;
    for task in task_li {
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
    if let Some(err) = first_err {
      return Err(err);
    }
    Ok(done)
  }

  /// Removes one completed org-destroy task.
  async fn delete_org_destroy_task(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<()> {
    let key = org_destroy_key(org_id);
    let start_ts = self.backend.tso().await?;
    self
      .mutate(start_ts, vec![MutationEntry::delete(&key)], &key, budget)
      .await?;
    Ok(())
  }

  /// Upserts one ACL record into `<prefix>_sys` and returns its commit timestamp.
  ///
  /// The commit timestamp is what the CDC stream publishes, so every peer drops
  /// the stale org snapshot and reloads the new ACL without an explicit
  /// invalidation RPC.
  pub async fn upsert_acl(&self, record: &AclRecord, budget: TimeoutBudget) -> Result<Tso> {
    let key = acl_key(
      record.org_id,
      record.engine,
      record.role_id,
      record.pattern.as_str(),
    );
    let start_ts = self.backend.tso().await?;
    let mutation_li = vec![MutationEntry::put(&key, &record.encode()?)];
    Ok(Tso::new(
      self.mutate(start_ts, mutation_li, &key, budget).await?,
    ))
  }

  /// Deletes one ACL record and returns its commit timestamp.
  pub async fn delete_acl(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    role_id: RoleId,
    pattern: &str,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let key = acl_key(org_id, engine, role_id, pattern);
    let start_ts = self.backend.tso().await?;
    let mutation_li = vec![MutationEntry::delete(&key)];
    Ok(Tso::new(
      self.mutate(start_ts, mutation_li, &key, budget).await?,
    ))
  }

  /// Upserts one generic ACL document and returns its commit timestamp.
  pub async fn upsert_acl_doc(&self, doc: &AclDoc, budget: TimeoutBudget) -> Result<Tso> {
    let key = acl_doc_key(doc.org_id, doc.engine, doc.kind.as_u8(), doc.name.as_str());
    let start_ts = self.backend.tso().await?;
    let mutation_li = vec![MutationEntry::put(&key, &doc.encode()?)];
    Ok(Tso::new(
      self.mutate(start_ts, mutation_li, &key, budget).await?,
    ))
  }

  /// Deletes one generic ACL document and returns its commit timestamp.
  pub async fn delete_acl_doc(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    kind: AclDocKind,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let key = acl_doc_key(org_id, engine, kind.as_u8(), name);
    let start_ts = self.backend.tso().await?;
    let mutation_li = vec![MutationEntry::delete(&key)];
    Ok(Tso::new(
      self.mutate(start_ts, mutation_li, &key, budget).await?,
    ))
  }

  /// Lists every generic ACL document of one engine inside an org.
  pub async fn acl_doc_li(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    budget: TimeoutBudget,
  ) -> Result<Vec<AclDoc>> {
    let read_ts = self.backend.tso().await?;
    let pair_li = self
      .scan_all(acl_doc_prefix(org_id, engine), read_ts, budget)
      .await?;
    let mut doc_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      doc_li.push(AclDoc::decode(&raw)?);
    }
    Ok(doc_li)
  }
}
