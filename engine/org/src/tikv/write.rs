//! Org deletion, durability and incremental ACL row writes.
//!
//! Deletion first commits a durable task that freezes the org and records the
//! deletion intent before any irreversible engine operation. Recovery scans
//! that task, rechecks ownership, captures the reclaim token of every engine,
//! removes the org directory together with the advanced task phase, and only
//! reports success after every engine cleanup record has been completed and
//! removed. ACL writes touch only the row they own, and the commit timestamp
//! they return is what the CDC stream publishes to invalidate cached snapshots.

use std::time::Instant;

use anydb_base::{
  EngineKind, OrgId, PrefixRange, RoleId, TimeoutBudget, Tso, cas_backoff_wait, next_key,
};
use anydb_catalog::is_cas_conflict;
use anydb_kv::{KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::ID_LEN;

use super::{MAX_CAS_ROUND, TiKvOrgStore};
use crate::{
  Error,
  destroy::{finish_org_destroy, has_org_destroy_hook, prepare_org_destroy},
  error::{Result, check_budget},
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

/// Maximum source rows removed by one org-directory cleanup round.
const DESTROY_BATCH_ROWS: u32 = 64;
/// Number of cleanup stages before the final directory transaction.
const DESTROY_STAGE_CNT: u32 = 15;
/// Cleanup stage that removes reversed org source bindings.
const DESTROY_STAGE_BINDING: u32 = 13;
/// Cleanup stage that turns database tickets into tombstones.
const DESTROY_STAGE_REQUEST: u32 = 14;
/// Trailing tag of the resumable org-destroy cleanup progress row.
const DESTROY_PROGRESS_TAG: u8 = b'p';
/// Format byte of the org-destroy cleanup progress payload.
const DESTROY_PROGRESS_FORMAT: u8 = 1;

/// Whether one store error is an optimistic conflict that can be retried.
fn is_cas_conflict_err(error: &crate::Error) -> bool {
  matches!(error, Error::Kv(err) if is_cas_conflict(err))
}

/// Key of the cleanup progress row of one org-destroy task.
///
/// The row lives in the same task table as its durable task and is ignored by
/// the task listing parser, so progress commits atomically with each batch.
fn org_destroy_progress_key(org_id: OrgId) -> Vec<u8> {
  let mut key = org_destroy_key(org_id);
  key.push(DESTROY_PROGRESS_TAG);
  key
}

/// Parses one org-destroy progress key into its org id.
fn parse_org_destroy_progress_key(key: &[u8]) -> Option<OrgId> {
  let prefix = org_destroy_all_prefix();
  if key.len() != prefix.len() + ID_LEN + 1 || !key.starts_with(&prefix) {
    return None;
  }
  if *key.last()? != DESTROY_PROGRESS_TAG {
    return None;
  }
  let raw: [u8; ID_LEN] = key
    .get(prefix.len()..prefix.len() + ID_LEN)?
    .try_into()
    .ok()?;
  Some(OrgId::new(u64::from_be_bytes(raw)))
}

/// Encodes one org-destroy cleanup progress payload.
fn encode_destroy_progress(stage: u32, cursor: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + 4 + cursor.len());
  out.push(DESTROY_PROGRESS_FORMAT);
  out.extend_from_slice(&stage.to_be_bytes());
  out.extend_from_slice(cursor);
  out
}

/// Decodes one org-destroy cleanup progress payload.
fn decode_destroy_progress(raw: &[u8]) -> Result<(u32, Vec<u8>)> {
  if raw.len() < 5 || raw[0] != DESTROY_PROGRESS_FORMAT {
    return Err(Error::CorruptValue);
  }
  let stage_raw: [u8; 4] = raw[1..5].try_into().map_err(|_| Error::CorruptValue)?;
  let stage = u32::from_be_bytes(stage_raw);
  if stage > DESTROY_STAGE_CNT {
    return Err(Error::CorruptValue);
  }
  Ok((stage, raw[5..].to_vec()))
}

/// Prefix scanned by one cleanup stage of an org deletion.
fn destroy_stage_prefix(stage: u32, org_id: OrgId) -> Result<Vec<u8>> {
  let prefix = match stage {
    0 => org_role_prefix(org_id),
    1 => acl_prefix(org_id),
    2 => platform_binding_prefix(org_id),
    3 => acl_doc_org_prefix(org_id),
    4 => conn_lease_org_prefix(org_id),
    5 => db_install_org_prefix(org_id),
    6 => db_name_org_prefix(org_id),
    7 => user_org_prefix(org_id),
    8 => user_name_org_prefix(org_id),
    9 => grant_org_prefix(org_id),
    10 => grant_rev_org_prefix(org_id),
    11 => db_resource_prefix(org_id),
    12 => db_retire_prefix(org_id),
    DESTROY_STAGE_BINDING => org_binding_org_prefix(org_id),
    DESTROY_STAGE_REQUEST => db_request_org_prefix(org_id),
    _ => return Err(Error::CorruptValue),
  };
  Ok(prefix)
}

/// Builds the bounded mutations of one scanned row in a cleanup stage.
fn push_destroy_stage_mutation(
  stage: u32,
  org_id: OrgId,
  key: &[u8],
  raw: &[u8],
  mutation_li: &mut Vec<MutationEntry>,
) -> Result<()> {
  if stage == DESTROY_STAGE_REQUEST {
    // Keep one tombstone per ticket row so an old ticket can never match a
    // later resource with the same org identifier.
    if raw != [0] {
      mutation_li.push(MutationEntry::put(key, &[0]).with_assertion(Assertion::Exist));
    }
    return Ok(());
  }
  if stage == DESTROY_STAGE_BINDING {
    let Some((owner, source, binding)) = parse_org_binding_org_key(key) else {
      return Err(Error::CorruptKey);
    };
    if owner != org_id {
      return Err(Error::CorruptKey);
    }
    mutation_li.push(MutationEntry::delete(key));
    mutation_li.push(MutationEntry::delete(&org_binding_key(source, binding)));
    return Ok(());
  }
  // Derived reverse indexes go with their owning directory row, so one
  // bounded mutation list never leaves an index pointing at a removed row.
  if let Some((owner, db_id)) = parse_db_resource_key(key)
    && owner == org_id
  {
    mutation_li.push(MutationEntry::delete(&db_org_index_key(db_id)));
  } else if let Some((owner, user_id)) = parse_user_key(key)
    && owner == org_id
  {
    mutation_li.push(MutationEntry::delete(&user_org_index_key(user_id)));
  }
  mutation_li.push(MutationEntry::delete(key));
  Ok(())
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
    self.cleanup_org_directory_batches(org_id, budget).await?;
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
    mutation_li.push(MutationEntry::delete(&org_destroy_progress_key(org_id)));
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
    let mut attempt = 0_u32;
    'round: loop {
      check_budget(&budget)?;
      let ts = self.backend.tso().await?;
      let progress_raw = self.get_one(&progress_key, ts, budget).await?;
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
        let pair_li = self
          .backend
          .scan(ScanReq {
            begin,
            end,
            limit: DESTROY_BATCH_ROWS,
            ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: 0,
            not_fill_cache: true,
            request_source: super::REQUEST_SOURCE.into(),
            budget,
            now: Instant::now(),
          })
          .await?;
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
            .map(|(key, _)| next_key(key))
            .ok_or(Error::CorruptKey)?
        } else {
          Vec::new()
        };
        let mut mutation_li = Vec::with_capacity(pair_li.len() * 2 + 2);
        mutation_li.push(
          MutationEntry::put(
            &progress_key,
            &encode_destroy_progress(next_stage, &next_cursor),
          )
          .with_assertion(if progress_present {
            Assertion::Exist
          } else {
            Assertion::NotExist
          }),
        );
        for (key, raw) in &pair_li {
          push_destroy_stage_mutation(stage, org_id, key, raw, &mut mutation_li)?;
        }
        match self.mutate(ts, mutation_li, &progress_key, budget).await {
          Ok(_) => {
            attempt = 0;
            continue 'round;
          }
          Err(err) if is_cas_conflict_err(&err) && attempt + 1 < MAX_CAS_ROUND => {
            cas_backoff_wait(attempt, budget).await?;
            attempt = attempt.saturating_add(1);
            continue 'round;
          }
          Err(err) if is_cas_conflict_err(&err) => {
            return Err(Error::Conflict {
              attempt: MAX_CAS_ROUND,
            });
          }
          Err(err) => return Err(err),
        }
      }
      return Ok(());
    }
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
      if parse_org_destroy_progress_key(&key).is_some() {
        continue;
      }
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
    let progress_key = org_destroy_progress_key(org_id);
    let start_ts = self.backend.tso().await?;
    self
      .mutate(
        start_ts,
        vec![
          MutationEntry::delete(&key),
          MutationEntry::delete(&progress_key),
        ],
        &key,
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
      let start_ts = self.backend.tso().await?;
      self.active_org_at(org_id, start_ts, budget).await?;
      let row = match value {
        Some(raw) => MutationEntry::put(&key, raw),
        None => MutationEntry::delete(&key),
      };
      let mutation_li = vec![
        MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
        row,
      ];
      match self.mutate(start_ts, mutation_li, &key, budget).await {
        Ok(commit_ts) => return Ok(Tso::new(commit_ts)),
        Err(Error::Kv(err)) if is_cas_conflict(&err) && attempt < MAX_CAS_ROUND => {
          cas_backoff_wait(attempt, budget).await?;
          attempt += 1;
        }
        Err(Error::Kv(err)) if is_cas_conflict(&err) => {
          return Err(Error::Conflict { attempt });
        }
        Err(err) => return Err(err),
      }
    }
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
    let raw = record.encode()?;
    self
      .mutate_active_org_row(record.org_id, key, Some(&raw), budget)
      .await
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
    self
      .mutate_active_org_row(org_id, key, None, budget)
      .await
  }

  /// Upserts one generic ACL document and returns its commit timestamp.
  pub async fn upsert_acl_doc(&self, doc: &AclDoc, budget: TimeoutBudget) -> Result<Tso> {
    let key = acl_doc_key(doc.org_id, doc.engine, doc.kind.as_u8(), doc.name.as_str());
    let raw = doc.encode()?;
    self
      .mutate_active_org_row(doc.org_id, key, Some(&raw), budget)
      .await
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
    self
      .mutate_active_org_row(org_id, key, None, budget)
      .await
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
