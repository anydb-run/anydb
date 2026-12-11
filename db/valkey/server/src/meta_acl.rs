//! Runtime ACL CAS persistence and login resolution over `<prefix>_sys`.

use core::{result::Result as CoreResult, str::from_utf8};

use anydb_base::{EngineKind, TenantId, TimeoutBudget, Tso, cas_backoff_wait, now_ms, strinc};
use anydb_engine_spi::EngineLoginReq;
use anydb_kv::{KvClient, MutationEntry, TiKvTxn, TxnCfg};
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
    let client = self.control_client();
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey ACL txn begin failed", err))?;
      let raw = txn
        .get(&key)
        .await
        .map_err(|err| kv_error("valkey ACL document read failed", err))?;
      let existing = match raw {
        Some(raw) => {
          let doc =
            AclDoc::decode(&raw).map_err(|_| Error::Protocol("corrupt valkey ACL document"))?;
          Some(decode_acl_user(
            tenant_id,
            tenant_name,
            user_name,
            &doc.rule_raw,
          )?)
        }
        None => None,
      };
      let updated =
        self
          .auth()
          .preview_set_user_from(tenant_name, user_name, clause_li, existing)?;
      let doc = acl_doc_from_record(tenant_id, &updated)?;
      txn
        .record_mutation_li(vec![MutationEntry::put(&key, &doc)], &key)
        .map_err(|err| kv_error("valkey ACL document record failed", err))?;
      match txn.commit().await {
        Ok(outcome) => return Ok((updated, Tso::new(outcome.commit_ts))),
        Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty())
            .await
            .map_err(Error::Base)?;
        }
        Err(err) => return Err(kv_error("valkey ACL document commit failed", err)),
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
    Ok(commit_tso)
  }

  /// Deletes a batch of runtime ACL users from `<prefix>_sys`.
  ///
  /// Every document delete commits in one transaction, so a failure never
  /// leaves the in-memory table and KV state split across a partial batch.
  ///
  /// # Errors
  ///
  /// Returns storage errors without mutating in-memory users on a failed delete.
  pub(crate) async fn apply_acl_del_user_li(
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
    let runtime_li: Vec<AclUserRecord> = name_li
      .iter()
      .filter_map(|name| self.auth().user(tenant_name, name))
      .collect();
    if runtime_li.is_empty() {
      return Ok((0, Tso::ZERO));
    }
    let existing_li: Vec<&str> = runtime_li
      .iter()
      .map(|record| record.name.as_str())
      .collect();
    let key_li: Vec<Vec<u8>> = existing_li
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
    let mutation_li: Vec<MutationEntry> = key_li
      .iter()
      .map(|key| MutationEntry::delete(key))
      .collect();
    let primary = key_li
      .first()
      .ok_or(Error::Protocol("valkey ACL delete batch is empty"))?;
    let client = self.control_client();
    let mut commit_tso = Tso::ZERO;
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey ACL delete txn begin failed", err))?;
      txn
        .record_mutation_li(mutation_li.clone(), primary)
        .map_err(|err| kv_error("valkey ACL delete record failed", err))?;
      match txn.commit().await {
        Ok(outcome) => {
          commit_tso = Tso::new(outcome.commit_ts);
          break;
        }
        Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty())
            .await
            .map_err(Error::Base)?;
        }
        Err(err) => return Err(kv_error("valkey ACL delete commit failed", err)),
      }
    }
    if commit_tso == Tso::ZERO {
      return Err(Error::Protocol("valkey ACL delete retry exhausted"));
    }
    let removed = u64::try_from(existing_li.len())
      .map_err(|_| Error::Protocol("valkey ACL delete count overflow"))?;
    for name in existing_li {
      let _removed = self.auth().del_user(tenant_name, name);
    }
    for record in runtime_li {
      if !self
        .auth()
        .is_resident_role(tenant_name, record.name.as_str())
      {
        self
          .auth()
          .drop_runtime_role(tenant_id, record.role_id)
          .await?;
      }
    }
    Ok((removed, commit_tso))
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
    let client = self.control_client();
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey ACL role txn begin failed", err))?;
      let raw = txn
        .get(&key)
        .await
        .map_err(|err| kv_error("valkey ACL role document read failed", err))?;
      let existing = match raw {
        Some(raw) => {
          let doc =
            AclDoc::decode(&raw).map_err(|_| Error::Protocol("corrupt valkey ACL document"))?;
          Some(decode_acl_role(tenant_name, role_name, &doc.rule_raw)?)
        }
        None => None,
      };
      let updated =
        self
          .auth()
          .preview_set_role_from(tenant_name, role_name, clause_li, existing)?;
      let doc = acl_doc_from_role(tenant_id, &updated)?;
      txn
        .record_mutation_li(vec![MutationEntry::put(&key, &doc)], &key)
        .map_err(|err| kv_error("valkey ACL role document record failed", err))?;
      match txn.commit().await {
        Ok(outcome) => return Ok((updated, Tso::new(outcome.commit_ts))),
        Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty())
            .await
            .map_err(Error::Base)?;
        }
        Err(err) => return Err(kv_error("valkey ACL role document commit failed", err)),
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
    Ok(commit_tso)
  }

  /// Deletes a batch of runtime RBAC roles from `<prefix>_sys`.
  ///
  /// A role still assigned to a user is rejected before any document is
  /// deleted, so a member never references a role that no longer exists.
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
  ) -> Result<u64> {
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
      return Ok(0);
    }
    let _snapshot_tso = self.sync_acl_if_dirty(tenant_id, tenant_name, true).await?;
    for name in &name_li {
      if !self
        .auth()
        .user_name_li_with_role(tenant_name, name)
        .is_empty()
      {
        return Err(Error::Protocol("ACL role is assigned to one or more users"));
      }
    }
    let existing_li: Vec<&str> = name_li
      .into_iter()
      .filter(|name| self.auth().role(tenant_name, name).is_some())
      .collect();
    if existing_li.is_empty() {
      return Ok(0);
    }
    let key_li: Vec<Vec<u8>> = existing_li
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
    let mutation_li: Vec<MutationEntry> = key_li
      .iter()
      .map(|key| MutationEntry::delete(key))
      .collect();
    let primary = key_li
      .first()
      .ok_or(Error::Protocol("valkey ACL role delete batch is empty"))?;
    let client = self.control_client();
    let mut committed = false;
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey ACL role delete txn begin failed", err))?;
      txn
        .record_mutation_li(mutation_li.clone(), primary)
        .map_err(|err| kv_error("valkey ACL role delete record failed", err))?;
      match txn.commit().await {
        Ok(_) => {
          committed = true;
          break;
        }
        Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty())
            .await
            .map_err(Error::Base)?;
        }
        Err(err) => return Err(kv_error("valkey ACL role delete commit failed", err)),
      }
    }
    if !committed {
      return Err(Error::Protocol("valkey ACL role delete retry exhausted"));
    }
    let removed = u64::try_from(existing_li.len())
      .map_err(|_| Error::Protocol("valkey ACL role delete count overflow"))?;
    for name in existing_li {
      let _removed = self.auth().del_role(tenant_name, name);
    }
    Ok(removed)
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
    if !session_fresh {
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
    let retried = self
      .auth()
      .resolve_with_host(req, peer_host, timeout, abort)
      .await;
    if retried.is_ok() {
      return retried;
    }
    res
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
