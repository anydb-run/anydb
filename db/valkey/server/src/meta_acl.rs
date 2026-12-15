//! Runtime ACL CAS persistence and login resolution over `<prefix>_sys`.

use core::{slice::from_ref, str::from_utf8};

use anydb_base::{EngineKind, TenantId, TimeoutBudget, Tso, cas_backoff_wait, strinc};
use anydb_kv::{GcPd, KvClient, MutationEntry, TiKvTxn, TxnCfg, TxnMode};
use anydb_tenant::{
  AclDoc, AclDocKind, Error as AnydbTenantError, TenantRole, acl_doc_key, acl_doc_prefix,
};
use anydb_valkey_proto::CmdArg;
use hio::r#trait::RemoteWake;
use ihash::{HashSet, HashSetExt};

use crate::{
  auth::{AclRoleRecord, AclUserRecord},
  error::{Error, Result},
  meta_codec::{decode_acl_role, decode_acl_user, encode_acl_role, encode_acl_user},
  meta_kv::META_CAS_MAX_RETRY,
  meta_store::{cas_retryable, commit_cas_or_retry, kv_error, lock_and_fetch_or_retry},
  server::ValkeyServer,
};

/// Result of one `ACL DELUSER` batch.
pub(crate) enum AclDelUserOutcome {
  /// Deleted `removed` documents at `commit_tso`; both are zero when none existed.
  Removed { removed: u64, commit_tso: Tso },
  /// One requested name is a resident role whose authoritative row must stay.
  ResidentRole(Box<str>),
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Reloads `tenant_name`'s runtime ACL documents when CDC marked them dirty.
  ///
  /// The dirty flag is set by [`ValkeyCdcHandle`](crate::pubsub_hub::ValkeyCdcHandle)
  /// when a peer commits a `SYS_TENANT_ACL_DOC` row, so a steady-state command
  /// performs no metadata round trip. `force` bypasses the flag for a local
  /// write or a credential miss.
  ///
  /// The returned snapshot TSO is the scan's read timestamp when the scan ran,
  /// so a caller can record which ACL commits its refreshed policy already
  /// covers. A no-op returns `None`.
  ///
  /// # Errors
  ///
  /// Returns storage or wire decoding failures without replacing the in-memory table.
  pub(crate) async fn sync_acl_if_dirty(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    force: bool,
  ) -> Result<Option<Tso>> {
    // A feed reconnect bumps the global generation, so a tenant that loaded
    // its table below the current generation must reload even when it never
    // ran a script and was never explicitly marked dirty.
    let resync_gen = self.acl_sync.borrow().resync_gen;
    let synced_gen = self
      .acl_sync
      .borrow()
      .synced_gen
      .get(&tenant_id)
      .copied()
      .unwrap_or(0);
    // A feed reconnect forces the reload even without a dirty flag. The scan
    // snapshot then becomes the tenant baseline that every older parked session
    // is measured against.
    let resync = synced_gen < resync_gen;
    if !force && !self.acl_sync.borrow().dirty.contains(&tenant_id) && !resync {
      return Ok(None);
    }
    // The control-plane client is the same one the CAS writes through, so a
    // read never observes a different keyspace than the commit it follows.
    let client = self.control_client();
    let begin = acl_doc_prefix(tenant_id, EngineKind::Valkey);
    let end = strinc(&begin).ok_or(Error::Protocol("valkey ACL prefix overflow"))?;
    let txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .map_err(|err| kv_error("valkey ACL scan begin failed", err))?;
    let snapshot_tso = txn.start_ts();
    let mut cursor = begin;
    let mut record_li = Vec::new();
    let mut role_li = Vec::new();
    while cursor < end {
      let page = txn
        .scan(&cursor, &end, 1_024)
        .await
        .map_err(|err| kv_error("valkey ACL scan failed", err))?;
      let page_len = page.len();
      if page_len == 0 {
        break;
      }
      if let Some((last, _)) = page.last() {
        let mut next = Vec::with_capacity(last.len().saturating_add(1));
        next.extend_from_slice(last);
        next.push(0);
        cursor = next;
      }
      for (_, raw) in page {
        let doc =
          AclDoc::decode(&raw).map_err(|_| Error::Protocol("corrupt valkey ACL document"))?;
        match doc.kind {
          AclDocKind::User => record_li.push(decode_acl_user(
            tenant_id,
            tenant_name,
            doc.name.as_str(),
            &doc.rule_raw,
          )?),
          AclDocKind::Role => role_li.push(decode_acl_role(
            tenant_name,
            doc.name.as_str(),
            &doc.rule_raw,
          )?),
          _ => continue,
        }
      }
      if page_len < 1_024 {
        break;
      }
    }
    drop(txn);
    self.auth().replace_tenant_role_li(tenant_name, role_li);
    self.auth().replace_tenant_user_li(tenant_name, record_li)?;
    self
      .auth()
      .refresh_tenant_if_present(tenant_id, TimeoutBudget::empty())
      .await?;
    self.acl_sync.borrow_mut().dirty.remove(&tenant_id);
    self
      .acl_sync
      .borrow_mut()
      .synced_gen
      .insert(tenant_id, resync_gen);
    if resync {
      // Every parked session scanned before this snapshot may have missed a
      // row the down feed never delivered, so the baseline advances
      // monotonically and forces those sessions through a full login.
      let mut sync = self.acl_sync.borrow_mut();
      let slot = sync.resync_tso.entry(tenant_id).or_insert(0);
      *slot = (*slot).max(snapshot_tso);
    }
    Ok(Some(Tso::new(snapshot_tso)))
  }

  /// Applies one runtime ACL user with a transaction-scoped read-check-write CAS.
  ///
  /// The document is read inside the transaction that writes it, so two peers
  /// merging different clauses into the same user cannot overwrite each other:
  /// the loser conflicts at prewrite and retries from a fresh snapshot.
  async fn cas_set_acl_user(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    user_name: &str,
    clause_li: &[Vec<u8>],
  ) -> Result<(AclUserRecord, Tso, Option<TenantRole>)> {
    let key = acl_doc_key(
      tenant_id,
      EngineKind::Valkey,
      AclDocKind::User.as_u8(),
      user_name,
    );
    let guard = acl_guard_key(tenant_id);
    let client = self.control_client();
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), acl_txn_cfg(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey ACL txn begin failed", err))?;
      txn.ensure_primary(&guard);
      // Every ACL writer takes the tenant guard, then the user document and
      // only then any role document. The fixed `guard -> doc -> role` order
      // removes the cross-region cycle a batched lock could form.
      let Some(_) = lock_and_fetch_or_retry(
        &mut txn,
        from_ref(&guard),
        attempt,
        "valkey ACL guard lock failed",
      )
      .await?
      else {
        continue;
      };
      let Some(value_li) = lock_and_fetch_or_retry(
        &mut txn,
        from_ref(&key),
        attempt,
        "valkey ACL document lock failed",
      )
      .await?
      else {
        continue;
      };
      let existing = decode_existing_user(
        tenant_id,
        tenant_name,
        user_name,
        value_li.first().and_then(|value| value.as_deref()),
      );
      let existing = finish_acl_txn(&mut txn, existing).await?;
      let updated = self
        .auth()
        .preview_set_user_from(tenant_name, user_name, clause_li, existing);
      let updated = finish_acl_txn(&mut txn, updated).await?;
      // Every role reference is locked and rechecked under the tenant guard, so
      // a concurrent `ACL DELROLE` can never leave a dangling assignment.
      if !updated.role_name_li.is_empty() {
        let role_key_li: Vec<Vec<u8>> = updated
          .role_name_li
          .iter()
          .map(|name| {
            acl_doc_key(
              tenant_id,
              EngineKind::Valkey,
              AclDocKind::Role.as_u8(),
              name.as_str(),
            )
          })
          .collect();
        let Some(role_value_li) = lock_and_fetch_or_retry(
          &mut txn,
          &role_key_li,
          attempt,
          "valkey ACL role lock failed",
        )
        .await?
        else {
          continue;
        };
        if role_value_li.iter().any(Option::is_none) {
          let _ = txn.rollback_in_place().await;
          return Err(Error::Protocol("unknown ACL role"));
        }
      }
      // The authoritative `SYS_TENANT_ROLE` row is written while the guard is
      // still held, so a concurrent `SETUSER`/`DELUSER` can never leave the ACL
      // document and the role row describing different users.
      let role = match self.auth().persist_runtime_role(&updated, tenant_id).await {
        Ok(role) => role,
        Err(err) => {
          let _ = txn.rollback_in_place().await;
          if cas_retryable(&err) && attempt + 1 < META_CAS_MAX_RETRY {
            cas_backoff_wait(attempt, TimeoutBudget::empty())
              .await
              .map_err(Error::Base)?;
            continue;
          }
          return Err(err);
        }
      };
      let doc = acl_doc_from_record(tenant_id, &updated);
      let doc = finish_acl_txn(&mut txn, doc).await?;
      let recorded = txn
        .record_mutation_li(vec![MutationEntry::put(&key, &doc)], &key)
        .map_err(|err| kv_error("valkey ACL document record failed", err));
      finish_acl_txn(&mut txn, recorded).await?;
      let Some(commit_ts) =
        commit_cas_or_retry(&mut txn, attempt, "valkey ACL document commit failed").await?
      else {
        continue;
      };
      return Ok((updated, Tso::new(commit_ts), role));
    }
    Err(Error::Protocol(
      "valkey ACL document commit retry exhausted",
    ))
  }

  /// Applies `ACL SETUSER` by CAS-updating the tenant ACL document.
  ///
  /// # Errors
  ///
  /// Returns clause validation, codec, or KV commit errors without diverging local memory.
  pub(crate) async fn apply_acl_set_user(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    user_name: &str,
    clause_li: &[Vec<u8>],
  ) -> Result<Tso> {
    let _snapshot_tso = self.sync_acl_if_dirty(tenant_id, tenant_name, true).await?;
    let (updated, commit_tso, role) = self
      .cas_set_acl_user(tenant_id, tenant_name, user_name, clause_li)
      .await?;
    if let Some(role) = role {
      self.auth().install_runtime_role(role)?;
    }
    self.auth().upsert_user(updated);
    self.advance_acl_change_tso(tenant_id, commit_tso.get());
    self.advance_acl_user_change_tso(tenant_id, user_name, commit_tso.get());
    Ok(commit_tso)
  }

  /// Deletes a batch of runtime ACL users from `<prefix>_sys`.
  ///
  /// The tenant guard and the target rows are locked before they are read, so
  /// the batch commits once and serializes with every other ACL writer.
  ///
  /// # Errors
  ///
  /// Returns storage errors without mutating in-memory users on a failed delete.
  pub(crate) async fn apply_acl_del_user_li(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    raw_name_li: &[CmdArg<'_>],
  ) -> Result<AclDelUserOutcome> {
    let mut name_li = Vec::with_capacity(raw_name_li.len());
    let mut seen = HashSet::with_capacity(raw_name_li.len());
    for raw in raw_name_li {
      if let Ok(name) = from_utf8(raw.as_bytes())
        && seen.insert(name)
      {
        name_li.push(name);
      }
    }
    if name_li.is_empty() {
      return Ok(AclDelUserOutcome::Removed {
        removed: 0,
        commit_tso: Tso::ZERO,
      });
    }
    let key_li: Vec<Vec<u8>> = name_li
      .iter()
      .map(|name| {
        acl_doc_key(
          tenant_id,
          EngineKind::Valkey,
          AclDocKind::User.as_u8(),
          name,
        )
      })
      .collect();
    let guard = acl_guard_key(tenant_id);
    let client = self.control_client();
    'attempt: for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), acl_txn_cfg(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey ACL delete txn begin failed", err))?;
      txn.ensure_primary(&guard);
      let Some(_) = lock_and_fetch_or_retry(
        &mut txn,
        from_ref(&guard),
        attempt,
        "valkey ACL delete lock failed",
      )
      .await?
      else {
        continue;
      };
      // The guard waits for in-flight ACL writers, so this scan sees every commit.
      let synced = self.sync_acl_if_dirty(tenant_id, tenant_name, true).await;
      let snapshot_tso = finish_acl_txn(&mut txn, synced).await?;
      // A resident role needs its authoritative row; deleting only its override fakes success.
      for name in &name_li {
        if self.auth().is_resident_role(tenant_name, name) {
          let _ = txn.rollback_in_place().await;
          return Ok(AclDelUserOutcome::ResidentRole(Box::from(*name)));
        }
      }
      let Some(value_li) =
        lock_and_fetch_or_retry(&mut txn, &key_li, attempt, "valkey ACL delete lock failed")
          .await?
      else {
        continue;
      };
      let existing_li: Vec<&str> = name_li
        .iter()
        .zip(value_li.iter())
        .filter(|(_, value)| value.is_some())
        .map(|(name, _)| *name)
        .collect();
      if existing_li.is_empty() {
        // The scan observed the absence, so parked sessions of the requested
        // names must not resume even though this node deleted no row.
        let tso = snapshot_tso.map_or(0, Tso::get);
        for name in &name_li {
          self.advance_acl_user_change_tso(tenant_id, name, tso);
        }
        let _ = txn.rollback_in_place().await;
        return Ok(AclDelUserOutcome::Removed {
          removed: 0,
          commit_tso: Tso::ZERO,
        });
      }
      // The locked rows are decoded here, so the role rows dropped below are
      // exactly the ones the same transaction is about to delete.
      let mut deleted_record_li = Vec::with_capacity(existing_li.len());
      for (name, value) in name_li.iter().zip(value_li.iter()) {
        let Some(raw) = value else {
          continue;
        };
        let record = AclDoc::decode(raw)
          .map_err(|_| Error::Protocol("corrupt valkey ACL document"))
          .and_then(|doc| decode_acl_user(tenant_id, tenant_name, name, &doc.rule_raw));
        match record {
          Ok(record) => deleted_record_li.push(record),
          Err(err) => {
            let _ = txn.rollback_in_place().await;
            return Err(err);
          }
        }
      }
      // Dropping the authoritative role rows inside the guard critical section
      // keeps the ACL document and the role table in step even when a peer
      // concurrently runs `SETUSER`/`DELUSER` on the same tenant.
      for record in &deleted_record_li {
        if !record.is_runtime_role {
          continue;
        }
        if let Err(err) = self
          .auth()
          .persist_drop_runtime_role(tenant_id, record.role_id)
          .await
        {
          let _ = txn.rollback_in_place().await;
          if cas_retryable(&err) && attempt + 1 < META_CAS_MAX_RETRY {
            cas_backoff_wait(attempt, TimeoutBudget::empty())
              .await
              .map_err(Error::Base)?;
            continue 'attempt;
          }
          return Err(err);
        }
      }
      let mutation_li: Vec<MutationEntry> = key_li
        .iter()
        .zip(value_li.iter())
        .filter(|(_, value)| value.is_some())
        .map(|(key, _)| MutationEntry::delete(key))
        .collect();
      let recorded = txn
        .record_mutation_li(mutation_li, &key_li[0])
        .map_err(|err| kv_error("valkey ACL delete record failed", err));
      finish_acl_txn(&mut txn, recorded).await?;
      let Some(commit_ts) =
        commit_cas_or_retry(&mut txn, attempt, "valkey ACL delete commit failed").await?
      else {
        continue;
      };
      let commit_tso = Tso::new(commit_ts);
      let removed = u64::try_from(existing_li.len())
        .map_err(|_| Error::Protocol("valkey ACL delete count overflow"))?;
      for record in &deleted_record_li {
        if record.is_runtime_role {
          self
            .auth()
            .install_drop_runtime_role(tenant_id, record.role_id)?;
        }
      }
      for name in &existing_li {
        let _removed = self.auth().del_user(tenant_name, name);
      }
      // Revoke every requested name, including one a peer already removed.
      for name in &name_li {
        self.advance_acl_user_change_tso(tenant_id, name, commit_tso.get());
      }
      self.advance_acl_change_tso(tenant_id, commit_tso.get());
      return Ok(AclDelUserOutcome::Removed {
        removed,
        commit_tso,
      });
    }
    Err(Error::Protocol("valkey ACL delete retry exhausted"))
  }

  /// Applies one runtime RBAC role with a transaction-scoped CAS.
  async fn cas_set_acl_role(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    role_name: &str,
    clause_li: &[Vec<u8>],
  ) -> Result<(AclRoleRecord, Tso)> {
    let key = acl_doc_key(
      tenant_id,
      EngineKind::Valkey,
      AclDocKind::Role.as_u8(),
      role_name,
    );
    let guard = acl_guard_key(tenant_id);
    let client = self.control_client();
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), acl_txn_cfg(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey ACL role txn begin failed", err))?;
      txn.ensure_primary(&guard);
      let Some(_) = lock_and_fetch_or_retry(
        &mut txn,
        from_ref(&guard),
        attempt,
        "valkey ACL role lock failed",
      )
      .await?
      else {
        continue;
      };
      let Some(value_li) = lock_and_fetch_or_retry(
        &mut txn,
        from_ref(&key),
        attempt,
        "valkey ACL role lock failed",
      )
      .await?
      else {
        continue;
      };
      let existing = decode_existing_role(
        tenant_name,
        role_name,
        value_li.first().and_then(|value| value.as_deref()),
      );
      let existing = finish_acl_txn(&mut txn, existing).await?;
      let updated = self
        .auth()
        .preview_set_role_from(tenant_name, role_name, clause_li, existing);
      let updated = finish_acl_txn(&mut txn, updated).await?;
      let doc = acl_doc_from_role(tenant_id, &updated);
      let doc = finish_acl_txn(&mut txn, doc).await?;
      let recorded = txn
        .record_mutation_li(vec![MutationEntry::put(&key, &doc)], &key)
        .map_err(|err| kv_error("valkey ACL role document record failed", err));
      finish_acl_txn(&mut txn, recorded).await?;
      let Some(commit_ts) =
        commit_cas_or_retry(&mut txn, attempt, "valkey ACL role document commit failed").await?
      else {
        continue;
      };
      return Ok((updated, Tso::new(commit_ts)));
    }
    Err(Error::Protocol(
      "valkey ACL role document commit retry exhausted",
    ))
  }

  /// Applies `ACL SETROLE` by CAS-updating the tenant role document.
  ///
  /// # Errors
  ///
  /// Returns clause validation, codec, or KV commit errors without diverging local memory.
  pub(crate) async fn apply_acl_set_role(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    role_name: &str,
    clause_li: &[Vec<u8>],
  ) -> Result<Tso> {
    let _snapshot_tso = self.sync_acl_if_dirty(tenant_id, tenant_name, true).await?;
    let (updated, commit_tso) = self
      .cas_set_acl_role(tenant_id, tenant_name, role_name, clause_li)
      .await?;
    self.auth().upsert_role(updated);
    self.advance_acl_change_tso(tenant_id, commit_tso.get());
    // Every member inherits the edited selectors, so its parked sessions reject
    // the stale policy on resume.
    for user in self.auth().user_name_li_with_role(tenant_name, role_name) {
      self.advance_acl_user_change_tso(tenant_id, &user, commit_tso.get());
    }
    Ok(commit_tso)
  }

  /// Deletes a batch of runtime RBAC roles from `<prefix>_sys`.
  ///
  /// The tenant guard, every target role row and the member scan are serialized
  /// inside one pessimistic transaction. A concurrent `ACL SETUSER ... role=r1`
  /// therefore either commits before the scan (and blocks the delete) or waits
  /// for this commit and then fails its own role existence assertion, so no
  /// user can ever reference a deleted role.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] when a role is still assigned, or a storage
  /// error without mutating in-memory roles on a failed delete.
  pub(crate) async fn apply_acl_del_role_li(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    raw_name_li: &[CmdArg<'_>],
  ) -> Result<(u64, Tso)> {
    let mut name_li = Vec::with_capacity(raw_name_li.len());
    let mut seen = HashSet::with_capacity(raw_name_li.len());
    for raw in raw_name_li {
      if let Ok(name) = from_utf8(raw.as_bytes())
        && seen.insert(name)
      {
        name_li.push(name);
      }
    }
    if name_li.is_empty() {
      return Ok((0, Tso::ZERO));
    }
    let _snapshot_tso = self.sync_acl_if_dirty(tenant_id, tenant_name, true).await?;
    let guard = acl_guard_key(tenant_id);
    let client = self.control_client();
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), acl_txn_cfg(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey ACL role delete txn begin failed", err))?;
      txn.ensure_primary(&guard);
      let Some(_) = lock_and_fetch_or_retry(
        &mut txn,
        from_ref(&guard),
        attempt,
        "valkey ACL role delete lock failed",
      )
      .await?
      else {
        continue;
      };
      // The guard serializes this delete with every `ACL SETUSER` of the
      // tenant. Acquiring it waited for any in-flight writer to commit, so a
      // fresh scan now observes every member that was just added.
      let synced = self.sync_acl_if_dirty(tenant_id, tenant_name, true).await;
      finish_acl_txn(&mut txn, synced).await?;
      for name in &name_li {
        if !self
          .auth()
          .user_name_li_with_role(tenant_name, name)
          .is_empty()
        {
          let _ = txn.rollback_in_place().await;
          return Err(Error::Protocol("ACL role is assigned to one or more users"));
        }
      }
      let key_li: Vec<Vec<u8>> = name_li
        .iter()
        .map(|name| {
          acl_doc_key(
            tenant_id,
            EngineKind::Valkey,
            AclDocKind::Role.as_u8(),
            name,
          )
        })
        .collect();
      let Some(value_li) = lock_and_fetch_or_retry(
        &mut txn,
        &key_li,
        attempt,
        "valkey ACL role delete lock failed",
      )
      .await?
      else {
        continue;
      };
      let existing_li: Vec<&str> = name_li
        .iter()
        .zip(value_li.iter())
        .filter(|(_, value)| value.is_some())
        .map(|(name, _)| *name)
        .collect();
      if existing_li.is_empty() {
        let _ = txn.rollback_in_place().await;
        return Ok((0, Tso::ZERO));
      }
      let mutation_li: Vec<MutationEntry> = key_li
        .iter()
        .zip(value_li.iter())
        .filter(|(_, value)| value.is_some())
        .map(|(key, _)| MutationEntry::delete(key))
        .collect();
      let recorded = txn
        .record_mutation_li(mutation_li, &key_li[0])
        .map_err(|err| kv_error("valkey ACL role delete record failed", err));
      finish_acl_txn(&mut txn, recorded).await?;
      let Some(commit_ts) =
        commit_cas_or_retry(&mut txn, attempt, "valkey ACL role delete commit failed").await?
      else {
        continue;
      };
      let commit_tso = Tso::new(commit_ts);
      let removed = u64::try_from(existing_li.len())
        .map_err(|_| Error::Protocol("valkey ACL role delete count overflow"))?;
      for name in existing_li {
        // Read members before the row disappears; a racing grant may still use it.
        for user in self.auth().user_name_li_with_role(tenant_name, name) {
          self.advance_acl_user_change_tso(tenant_id, &user, commit_tso.get());
        }
        let _removed = self.auth().del_role(tenant_name, name);
      }
      self.advance_acl_change_tso(tenant_id, commit_tso.get());
      return Ok((removed, commit_tso));
    }
    Err(Error::Protocol("valkey ACL role delete retry exhausted"))
  }
}

/// Rolls back the pessimistic locks of a failed ACL transaction.
///
/// The rollback is awaited instead of relying on `Drop`, because a dropped
/// transaction only schedules its rollback on the background group. A caller
/// that retries immediately (or the next command on the same tenant) must not
/// wait for a guard lock that this transaction still holds.
async fn finish_acl_txn<B: KvClient + Clone + 'static, T>(
  txn: &mut TiKvTxn<B>,
  result: Result<T>,
) -> Result<T> {
  if result.is_err() {
    let _ = txn.rollback_in_place().await;
  }
  result
}

/// Decodes the existing user row read under the tenant guard.
fn decode_existing_user(
  tenant_id: TenantId,
  tenant_name: &str,
  user_name: &str,
  raw: Option<&[u8]>,
) -> Result<Option<AclUserRecord>> {
  let Some(raw) = raw else {
    return Ok(None);
  };
  let doc = AclDoc::decode(raw).map_err(|_| Error::Protocol("corrupt valkey ACL document"))?;
  decode_acl_user(tenant_id, tenant_name, user_name, &doc.rule_raw).map(Some)
}

/// Decodes the existing role row read under the tenant guard.
fn decode_existing_role(
  tenant_name: &str,
  role_name: &str,
  raw: Option<&[u8]>,
) -> Result<Option<AclRoleRecord>> {
  let Some(raw) = raw else {
    return Ok(None);
  };
  let doc = AclDoc::decode(raw).map_err(|_| Error::Protocol("corrupt valkey ACL document"))?;
  decode_acl_role(tenant_name, role_name, &doc.rule_raw).map(Some)
}

/// Reserved tenant-level serialization row of every ACL mutation.
///
/// The prefix is outside the ACL document range, so the ACL scan never tries to
/// decode it, while every peer using the same bytes serializes its writes.
fn acl_guard_key(tenant_id: TenantId) -> Vec<u8> {
  const GUARD_PREFIX: &[u8] = b"\x00anydb_valkey_acl_guard\x00";
  let mut key = Vec::with_capacity(GUARD_PREFIX.len() + 8);
  key.extend_from_slice(GUARD_PREFIX);
  key.extend_from_slice(&tenant_id.get().to_be_bytes());
  key
}

/// Pessimistic transaction configuration used by ACL read-check-write CAS.
fn acl_txn_cfg() -> TxnCfg {
  TxnCfg {
    mode: TxnMode::Pessimistic,
    ..TxnCfg::optimistic()
  }
}

/// Encodes one runtime ACL user as its `<prefix>_sys` document row.
fn acl_doc_from_record(tenant_id: TenantId, record: &AclUserRecord) -> Result<Vec<u8>> {
  AclDoc {
    tenant_id,
    engine: EngineKind::Valkey,
    kind: AclDocKind::User,
    name: record.name.clone(),
    verifier_li: record.verifier_li.clone(),
    selector_li: Vec::new(),
    rbac_role_li: record.role_name_li.clone(),
    rule_raw: encode_acl_user(tenant_id, record)?,
    commit_ts: Tso::ZERO,
  }
  .encode()
  .map_err(tenant_error)
}

/// Encodes one runtime RBAC role as its `<prefix>_sys` document row.
fn acl_doc_from_role(tenant_id: TenantId, record: &AclRoleRecord) -> Result<Vec<u8>> {
  AclDoc {
    tenant_id,
    engine: EngineKind::Valkey,
    kind: AclDocKind::Role,
    name: record.name.clone(),
    verifier_li: Vec::new(),
    selector_li: Vec::new(),
    rbac_role_li: Vec::new(),
    rule_raw: encode_acl_role(record)?,
    commit_ts: Tso::ZERO,
  }
  .encode()
  .map_err(tenant_error)
}

/// Maps one tenant control-plane failure onto the server error.
fn tenant_error(err: anydb_tenant::Error) -> Error {
  match err {
    AnydbTenantError::Base(base) => Error::Base(base),
    _ => Error::Protocol("valkey ACL metadata operation failed"),
  }
}
