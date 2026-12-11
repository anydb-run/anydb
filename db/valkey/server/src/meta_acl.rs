//! Runtime ACL CAS persistence and login resolution over `<prefix>_sys`.

use core::{result::Result as CoreResult, str::from_utf8};

use anydb_base::{EngineKind, TenantId, TimeoutBudget, Tso, cas_backoff_wait, now_ms, strinc};
use anydb_engine_spi::EngineLoginReq;
use anydb_kv::{KvClient, MutationEntry, TiKvTxn, TxnCfg, TxnMode};
use anydb_tenant::{AclDoc, AclDocKind, Error as AnydbTenantError, acl_doc_key, acl_doc_prefix};
use anydb_valkey_proto::CmdArg;
use hio::sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use crate::{
  auth::{AclRoleRecord, AclUserRecord, ValkeyAclUser},
  error::{Error, Result},
  meta_codec::{decode_acl_role, decode_acl_user, encode_acl_role, encode_acl_user},
  meta_kv::{META_CAS_MAX_RETRY, SESSION_ACL_COOLDOWN_MS},
  meta_store::{AuthRefreshCtx, kv_error},
  server::ValkeyServer,
  session::AclSyncClock,
};

/// Result of one `ACL DELUSER` batch.
pub(crate) enum AclDelUserOutcome {
  /// Deleted `removed` documents at `commit_tso`; both are zero when none existed.
  Removed { removed: u64, commit_tso: Tso },
  /// One requested name is a resident role whose authoritative row must stay.
  ResidentRole(Box<str>),
}

impl<B: KvClient + 'static, W: hio::RemoteWake> ValkeyServer<B, W> {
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
    let resync_gen = self.acl_resync_gen.get();
    let synced_gen = self
      .acl_synced_gen
      .borrow()
      .get(&tenant_id)
      .copied()
      .unwrap_or(0);
    if !force && !self.acl_dirty.borrow().contains(&tenant_id) && synced_gen >= resync_gen {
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
    self.acl_dirty.borrow_mut().remove(&tenant_id);
    self
      .acl_synced_gen
      .borrow_mut()
      .insert(tenant_id, resync_gen);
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
  ) -> Result<(AclUserRecord, Tso)> {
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
      // The tenant guard serializes every ACL mutation, and the user row is
      // locked before it is read so two peers cannot merge clauses over the
      // same stale document.
      let lock_key_li = [guard.clone(), key.clone()];
      let locked = txn
        .lock_and_fetch_li(&lock_key_li, false, false)
        .await
        .map_err(|err| kv_error("valkey ACL document lock failed", err));
      let value_li = finish_acl_txn(&mut txn, locked).await?;
      let existing = decode_existing_user(
        tenant_id,
        tenant_name,
        user_name,
        value_li.get(1).and_then(|value| value.as_deref()),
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
        let locked = txn
          .lock_and_fetch_li(&role_key_li, false, false)
          .await
          .map_err(|err| kv_error("valkey ACL role lock failed", err));
        let role_value_li = finish_acl_txn(&mut txn, locked).await?;
        if role_value_li.iter().any(Option::is_none) {
          let _ = txn.rollback().await;
          return Err(Error::Protocol("unknown ACL role"));
        }
      }
      let doc = acl_doc_from_record(tenant_id, &updated);
      let doc = finish_acl_txn(&mut txn, doc).await?;
      let recorded = txn
        .record_mutation_li(vec![MutationEntry::put(&key, &doc)], &key)
        .map_err(|err| kv_error("valkey ACL document record failed", err));
      finish_acl_txn(&mut txn, recorded).await?;
      match txn.commit().await {
        Ok(outcome) => return Ok((updated, Tso::new(outcome.commit_ts))),
        Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
          let _ = txn.rollback().await;
          cas_backoff_wait(attempt, TimeoutBudget::empty())
            .await
            .map_err(Error::Base)?;
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(kv_error("valkey ACL document commit failed", err));
        }
      }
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
    let (updated, commit_tso) = self
      .cas_set_acl_user(tenant_id, tenant_name, user_name, clause_li)
      .await?;
    self
      .auth()
      .publish_runtime_role(&updated, tenant_id)
      .await?;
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
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), acl_txn_cfg(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey ACL delete txn begin failed", err))?;
      txn.ensure_primary(&guard);
      let guard_li = [guard.clone()];
      let locked = txn
        .lock_and_fetch_li(&guard_li, false, false)
        .await
        .map_err(|err| kv_error("valkey ACL delete lock failed", err));
      finish_acl_txn(&mut txn, locked).await?;
      // The guard waits for in-flight ACL writers, so this scan sees every commit.
      let synced = self.sync_acl_if_dirty(tenant_id, tenant_name, true).await;
      let snapshot_tso = finish_acl_txn(&mut txn, synced).await?;
      // A resident role needs its authoritative row; deleting only its override fakes success.
      for name in &name_li {
        if self.auth().is_resident_role(tenant_name, name) {
          let _ = txn.rollback().await;
          return Ok(AclDelUserOutcome::ResidentRole(Box::from(*name)));
        }
      }
      let locked = txn
        .lock_and_fetch_li(&key_li, false, false)
        .await
        .map_err(|err| kv_error("valkey ACL delete lock failed", err));
      let value_li = finish_acl_txn(&mut txn, locked).await?;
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
        let _ = txn.rollback().await;
        return Ok(AclDelUserOutcome::Removed {
          removed: 0,
          commit_tso: Tso::ZERO,
        });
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
      match txn.commit().await {
        Ok(outcome) => {
          let commit_tso = Tso::new(outcome.commit_ts);
          let removed = u64::try_from(existing_li.len())
            .map_err(|_| Error::Protocol("valkey ACL delete count overflow"))?;
          for name in &existing_li {
            if let Some(record) = self.auth().user(tenant_name, name)
              && record.is_runtime_role
            {
              self
                .auth()
                .drop_runtime_role(tenant_id, record.role_id)
                .await?;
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
        Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
          let _ = txn.rollback().await;
          cas_backoff_wait(attempt, TimeoutBudget::empty())
            .await
            .map_err(Error::Base)?;
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(kv_error("valkey ACL delete commit failed", err));
        }
      }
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
      let lock_key_li = [guard.clone(), key.clone()];
      let locked = txn
        .lock_and_fetch_li(&lock_key_li, false, false)
        .await
        .map_err(|err| kv_error("valkey ACL role lock failed", err));
      let value_li = finish_acl_txn(&mut txn, locked).await?;
      let existing = decode_existing_role(
        tenant_name,
        role_name,
        value_li.get(1).and_then(|value| value.as_deref()),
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
      match txn.commit().await {
        Ok(outcome) => return Ok((updated, Tso::new(outcome.commit_ts))),
        Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
          let _ = txn.rollback().await;
          cas_backoff_wait(attempt, TimeoutBudget::empty())
            .await
            .map_err(Error::Base)?;
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(kv_error("valkey ACL role document commit failed", err));
        }
      }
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
      let guard_li = [guard.clone()];
      let locked = txn
        .lock_and_fetch_li(&guard_li, false, false)
        .await
        .map_err(|err| kv_error("valkey ACL role delete lock failed", err));
      finish_acl_txn(&mut txn, locked).await?;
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
          let _ = txn.rollback().await;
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
      let locked = txn
        .lock_and_fetch_li(&key_li, false, false)
        .await
        .map_err(|err| kv_error("valkey ACL role delete lock failed", err));
      let value_li = finish_acl_txn(&mut txn, locked).await?;
      let existing_li: Vec<&str> = name_li
        .iter()
        .zip(value_li.iter())
        .filter(|(_, value)| value.is_some())
        .map(|(name, _)| *name)
        .collect();
      if existing_li.is_empty() {
        let _ = txn.rollback().await;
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
      match txn.commit().await {
        Ok(outcome) => {
          let commit_tso = Tso::new(outcome.commit_ts);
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
        Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
          let _ = txn.rollback().await;
          cas_backoff_wait(attempt, TimeoutBudget::empty())
            .await
            .map_err(Error::Base)?;
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(kv_error("valkey ACL role delete commit failed", err));
        }
      }
    }
    Err(Error::Protocol("valkey ACL role delete retry exhausted"))
  }

  /// Resolves one login using pure tenant routing before authenticating against KV-synced ACLs.
  pub(crate) async fn resolve_login_synced(
    &self,
    req: &EngineLoginReq<'_>,
    peer_host: Option<&str>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
    sync: &mut AclSyncClock,
  ) -> CoreResult<ValkeyAclUser, Error> {
    let (tenant_id, tenant_name) = self.auth().resolve_tenant(req, timeout, abort).await?;
    let now = now_ms();
    let session_fresh = sync.stamp.is_some_and(|(tid, at_ms)| {
      tid == tenant_id && now.saturating_sub(at_ms) < SESSION_ACL_COOLDOWN_MS
    });
    // A dirty tenant or a feed reconnect means the cached table is known to be
    // stale, so the cooldown can never suppress the mandatory reload.
    let must_sync = self.acl_dirty.borrow().contains(&tenant_id) || {
      let synced_gen = self
        .acl_synced_gen
        .borrow()
        .get(&tenant_id)
        .copied()
        .unwrap_or(0);
      synced_gen < self.acl_resync_gen.get()
    };
    if must_sync || !session_fresh {
      // A cold session reloads the tenant ACL documents once, so a login sees
      // every peer commit even before its CDC event reaches this core. A hot
      // session relies on the dirty flag instead of polling.
      if let Some(snapshot_tso) = self
        .sync_acl_if_dirty(tenant_id, tenant_name.as_str(), true)
        .await?
      {
        sync.watermark = Some((tenant_id, snapshot_tso));
      }
      sync.stamp = Some((tenant_id, now));
    }
    let res = self
      .auth()
      .resolve_with_host(req, peer_host, timeout, abort)
      .await;
    if res.is_ok() {
      return res;
    }
    // A failed resolve may mean a peer just committed an ACL document and this
    // core has not consumed its CDC event yet, so reload once before
    // reporting the authentication failure.
    if let Some(snapshot_tso) = self
      .sync_acl_if_dirty(tenant_id, tenant_name.as_str(), true)
      .await?
    {
      sync.watermark = Some((tenant_id, snapshot_tso));
    }
    sync.stamp = Some((tenant_id, now_ms()));
    // The retry is the authoritative outcome: a credential that only exists in
    // the refreshed snapshot must succeed, and a retry failure (for example a
    // storage fault) must reach the caller instead of the first stale error.
    self
      .auth()
      .resolve_with_host(req, peer_host, timeout, abort)
      .await
  }

  /// Refreshes ACL overrides once after a password verification miss.
  pub(crate) async fn refresh_acl_after_auth_miss(
    &self,
    ctx: AuthRefreshCtx<'_>,
    sync: &mut AclSyncClock,
  ) -> Result<Option<ValkeyAclUser>> {
    let AuthRefreshCtx {
      req,
      peer_host,
      budget,
      abort,
      tenant_id,
      tenant_name,
    } = ctx;
    if let Some(snapshot_tso) = self.sync_acl_if_dirty(tenant_id, tenant_name, true).await? {
      sync.watermark = Some((tenant_id, snapshot_tso));
    }
    sync.stamp = Some((tenant_id, now_ms()));
    match self
      .auth()
      .resolve_with_host(req, peer_host, budget, abort)
      .await
    {
      Ok(user) => Ok(Some(user)),
      Err(Error::Auth) => Ok(None),
      Err(err) => Err(err),
    }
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
    let _ = txn.rollback().await;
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
