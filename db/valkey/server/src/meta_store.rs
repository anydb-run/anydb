//! Stateless KV-backed metadata synchronization and CAS write operations for [`ValkeyServer`].

use core::{result::Result as CoreResult, str::from_utf8};
use std::{rc::Rc, time::Instant};

use anydb_base::{
  EngineKind, Error as BaseError, TenantId, TimeoutBudget, Tso, cas_backoff_wait, now_ms,
};
use anydb_engine_spi::EngineLoginReq;
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode, TiKvTxn, TxnCfg};
use anydb_tenant::{AclDoc, AclDocKind, Error as AnydbTenantError};
use anydb_valkey_lua::{Error as LuaError, FunctionRegistry, LuaVm, ScriptStore};
use anydb_valkey_proto::CmdArg;
use anydb_valkey_store::SHA1_LEN;
use hio::sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use crate::{
  auth::{AclUserRecord, ValkeyAclUser},
  command_lua::FunctionLoadHost,
  error::{Error, Result},
  function_restore::{FunctionRestoreMode, decode_function_restore},
  meta_codec::{
    decode_acl_user, decode_epoch, encode_acl_user, func_entry_key, func_entry_name,
    func_epoch_key, func_range, script_entry_key, script_epoch_key, script_range,
  },
  meta_kv::{CasOutcome, EpochScan, META_CAS_MAX_RETRY, SESSION_ACL_COOLDOWN_MS, within_cooldown},
  server::ValkeyServer,
};

/// Minimum interval between cold-start function-registry probes.
///
/// A zero window keeps every `FCALL` observing a peer `FUNCTION DELETE` before
/// its CDC event arrives; the local registry is still reset eagerly by CDC.
const FUNC_SYNC_COOLDOWN_MS: u64 = 0;

/// Lookup inputs for refreshing ACL state after a credential mismatch.
pub(crate) struct AuthRefreshCtx<'a> {
  pub(crate) req: &'a EngineLoginReq<'a>,
  pub(crate) peer_host: Option<&'a str>,
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: &'a AbortToken,
  pub(crate) tenant_id: TenantId,
  pub(crate) tenant_name: &'a str,
}

impl<B: KvClient + 'static> ValkeyServer<B> {
  /// Synchronizes `tenant_id`'s local [`FunctionRegistry`] from KV if its epoch changed.
  ///
  /// # Errors
  ///
  /// Returns storage, decoding, abort, or Lua compilation failures without mutating local state.
  pub(crate) async fn sync_func_if_stale(
    &self,
    tenant_id: TenantId,
    abort: &AbortToken,
    force: bool,
  ) -> Result<bool> {
    if abort.is_aborted() {
      return Err(Error::Base(BaseError::Canceled));
    }
    let backend = &self.backend;
    let now = now_ms();
    let (local_epoch, last_sync_ms) = self
      .lua
      .borrow()
      .get(&tenant_id)
      .map_or((0, 0), |state| (state.func_epoch, state.last_sync_ms));
    // A CDC invalidation clears the local epoch, so the cooldown only suppresses
    // repeated cold-start probes; a peer change still reaches the registry even
    // inside the window because the next force sync observes the new epoch.
    if !force && within_cooldown(last_sync_ms, FUNC_SYNC_COOLDOWN_MS, now) {
      return Ok(false);
    }
    let (begin, end) = func_range(tenant_id);
    let epoch_key = func_epoch_key(tenant_id);
    let Some((remote_epoch, raw_li)) = backend
      .sync_tenant_raw_li(
        EpochScan {
          epoch_key: epoch_key.clone(),
          begin,
          end,
        },
        local_epoch,
      )
      .await?
    else {
      self
        .lua
        .borrow_mut()
        .entry(tenant_id)
        .or_default()
        .last_sync_ms = now;
      return Ok(false);
    };
    let mut fresh = FunctionRegistry::new();
    let mut vm = LuaVm::with_shared_env(&self.lua_env, FunctionLoadHost);
    let mut seen_lib = HashSet::with_capacity(raw_li.len());
    for (raw_key, code) in raw_li {
      if abort.is_aborted() {
        return Err(Error::Base(BaseError::Canceled));
      }
      if raw_key == epoch_key {
        continue;
      }
      let lib_name = func_entry_name(tenant_id, &raw_key)?.to_vec();
      if !seen_lib.insert(lib_name.clone()) {
        return Err(Error::Protocol("duplicate lua library entry in KV"));
      }
      let loaded_name = vm
        .function_load_opt(&mut fresh, &code, false, abort)
        .await
        .map_err(|_| Error::Protocol("corrupt lua library entry in KV"))?;
      if loaded_name != lib_name {
        return Err(Error::Protocol("mismatched lua library name in KV"));
      }
    }
    let mut map = self.lua.borrow_mut();
    let state = map.entry(tenant_id).or_default();
    state.registry = Rc::new(fresh);
    state.func_epoch = remote_epoch;
    state.last_sync_ms = now;
    Ok(true)
  }

  /// Atomically validates, persists to KV under epoch CAS, and installs one Lua library.
  pub(crate) async fn apply_function_load(
    &self,
    tenant_id: TenantId,
    code: &[u8],
    replace: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<Vec<u8>, LuaError> {
    let backend = &self.backend;
    for attempt in 0..META_CAS_MAX_RETRY {
      if let Err(err) = self.sync_func_if_stale(tenant_id, abort, true).await {
        return Err(server_err_to_lua(err));
      }
      let local_epoch = self
        .lua
        .borrow()
        .get(&tenant_id)
        .map_or(0, |state| state.func_epoch);
      let mut candidate = (*self.registry_rc(tenant_id)).clone();
      let mut vm = LuaVm::with_shared_env(&self.lua_env, FunctionLoadHost);
      vm.set_timeout(budget);
      let lib_name = vm
        .function_load_opt(&mut candidate, code, replace, abort)
        .await?;
      let item_key = func_entry_key(tenant_id, &lib_name);
      let mutation_li = [MutationEntry::put(&item_key, code)];
      match backend
        .cas_mutate_epoch(&func_epoch_key(tenant_id), Some(local_epoch), &mutation_li)
        .await
      {
        Ok(CasOutcome::Committed { next_epoch, .. }) => {
          self
            .finish_func_cas(tenant_id, next_epoch, candidate)
            .await?;
          return Ok(lib_name);
        }
        Ok(CasOutcome::StaleEpoch) => {
          if let Err(err) = cas_backoff_wait(attempt, budget).await {
            return Err(server_err_to_lua(Error::Base(err)));
          }
        }
        Err(err) => return Err(server_err_to_lua(err)),
      }
    }
    Err(LuaError::Runtime("metadata CAS retry exhausted"))
  }

  /// Atomically deletes one Lua library in KV under epoch CAS before updating local state.
  pub(crate) async fn apply_function_delete(
    &self,
    tenant_id: TenantId,
    lib_name: &[u8],
    abort: &AbortToken,
  ) -> CoreResult<(), LuaError> {
    let backend = &self.backend;
    for attempt in 0..META_CAS_MAX_RETRY {
      if let Err(err) = self.sync_func_if_stale(tenant_id, abort, true).await {
        return Err(server_err_to_lua(err));
      }
      let local_epoch = self
        .lua
        .borrow()
        .get(&tenant_id)
        .map_or(0, |state| state.func_epoch);
      let mut candidate = (*self.registry_rc(tenant_id)).clone();
      candidate.delete(lib_name)?;
      let item_key = func_entry_key(tenant_id, lib_name);
      let mutation_li = [MutationEntry::delete(&item_key)];
      match backend
        .cas_mutate_epoch(&func_epoch_key(tenant_id), Some(local_epoch), &mutation_li)
        .await
      {
        Ok(CasOutcome::Committed { next_epoch, .. }) => {
          return self.finish_func_cas(tenant_id, next_epoch, candidate).await;
        }
        Ok(CasOutcome::StaleEpoch) => {
          if let Err(err) = cas_backoff_wait(attempt, TimeoutBudget::empty()).await {
            return Err(server_err_to_lua(Error::Base(err)));
          }
        }
        Err(err) => return Err(server_err_to_lua(err)),
      }
    }
    Err(LuaError::Runtime("metadata CAS retry exhausted"))
  }

  /// Installs the candidate registry of one committed function CAS.
  ///
  /// The CAS was issued with the exact local epoch it read, so a `Committed`
  /// outcome is always installable here and no reload branch is reachable.
  async fn finish_func_cas(
    &self,
    tenant_id: TenantId,
    next_epoch: u64,
    candidate: FunctionRegistry,
  ) -> CoreResult<(), LuaError> {
    let mut map = self.lua.borrow_mut();
    let state = map.entry(tenant_id).or_default();
    state.registry = Rc::new(candidate);
    state.func_epoch = next_epoch;
    state.last_sync_ms = now_ms();
    Ok(())
  }

  /// Atomically flushes all Lua libraries for `tenant_id` in KV before clearing memory.
  pub(crate) async fn apply_function_flush(&self, tenant_id: TenantId) -> Result<()> {
    let backend = &self.backend;
    let (begin, end) = func_range(tenant_id);
    let next_epoch = backend
      .cas_clear_entry_li(&func_epoch_key(tenant_id), &begin, &end)
      .await?;
    let now = now_ms();
    let mut map = self.lua.borrow_mut();
    let state = map.entry(tenant_id).or_default();
    state.registry = Rc::new(FunctionRegistry::new());
    state.func_epoch = next_epoch;
    state.last_sync_ms = now;
    Ok(())
  }

  /// Restores one serialized function snapshot under an epoch CAS.
  ///
  /// The serialized payload is a sequence of `(u32 big-endian length, source)`
  /// records, matching the library bodies persisted in `SYS_VALKEY_FUNC`.
  /// `FLUSH` replaces the whole registry, `REPLACE` overwrites matching
  /// libraries and `APPEND` requires every library to be new. All new rows and
  /// deletions commit in one CAS transaction, so a peer never observes a
  /// partially restored registry.
  ///
  /// # Errors
  ///
  /// Returns a malformed payload, Lua compilation failure or storage error
  /// without mutating the local registry.
  pub(crate) async fn apply_function_restore(
    &self,
    tenant_id: TenantId,
    serialized: &[u8],
    mode: FunctionRestoreMode,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<(), LuaError> {
    let src_li = decode_function_restore(serialized)?;
    let backend = &self.backend;
    for attempt in 0..META_CAS_MAX_RETRY {
      if let Err(err) = self.sync_func_if_stale(tenant_id, abort, true).await {
        return Err(server_err_to_lua(err));
      }
      let local_epoch = self
        .lua
        .borrow()
        .get(&tenant_id)
        .map_or(0, |state| state.func_epoch);
      let existing = self.registry_rc(tenant_id);
      let mut mutation_li = Vec::new();
      let (mut candidate, replace) = match mode {
        FunctionRestoreMode::Flush => {
          let mut seen = HashSet::with_capacity(existing.list().len());
          for info in existing.list() {
            if seen.insert(info.library.clone()) {
              mutation_li.push(MutationEntry::delete(&func_entry_key(
                tenant_id,
                &info.library,
              )));
            }
          }
          (FunctionRegistry::new(), false)
        }
        FunctionRestoreMode::Append => ((*existing).clone(), false),
        FunctionRestoreMode::Replace => ((*existing).clone(), true),
      };
      let mut vm = LuaVm::with_shared_env(&self.lua_env, FunctionLoadHost);
      vm.set_timeout(budget);
      for src in &src_li {
        let name = vm
          .function_load_opt(&mut candidate, src, replace, abort)
          .await?;
        mutation_li.push(MutationEntry::put(&func_entry_key(tenant_id, &name), src));
      }
      match backend
        .cas_mutate_epoch(&func_epoch_key(tenant_id), Some(local_epoch), &mutation_li)
        .await
      {
        Ok(CasOutcome::Committed { next_epoch, .. }) => {
          self
            .finish_func_cas(tenant_id, next_epoch, candidate)
            .await?;
          return Ok(());
        }
        Ok(CasOutcome::StaleEpoch) => {
          if let Err(err) = cas_backoff_wait(attempt, budget).await {
            return Err(server_err_to_lua(Error::Base(err)));
          }
        }
        Err(err) => return Err(server_err_to_lua(err)),
      }
    }
    Err(LuaError::Runtime("metadata CAS retry exhausted"))
  }

  /// Clears the local script cache when the peer flush epoch moved.
  ///
  /// A local `BoundedLru` hit is only trusted while the persisted epoch equals
  /// the one observed at cache population, so a `SCRIPT FLUSH` executed on any
  /// peer invalidates every other compute node even before its CDC event lands.
  ///
  /// # Errors
  ///
  /// Returns storage or decoding failures instead of trusting a stale epoch.
  pub(crate) async fn sync_script_epoch(&self, tenant_id: TenantId) -> Result<()> {
    let remote_epoch = self.script_epoch(tenant_id).await?;
    let local_epoch = self
      .script_epoch
      .borrow()
      .get(&tenant_id)
      .copied()
      .unwrap_or(0);
    if remote_epoch == local_epoch {
      return Ok(());
    }
    let mut map = self.lua.borrow_mut();
    let state = map.entry(tenant_id).or_default();
    state.script_store = Rc::new(ScriptStore::new());
    drop(map);
    self
      .script_epoch
      .borrow_mut()
      .insert(tenant_id, remote_epoch);
    Ok(())
  }

  /// Records the epoch returned by one successful local `SCRIPT FLUSH`.
  pub(crate) fn record_script_epoch(&self, tenant_id: TenantId, epoch: u64) {
    self.script_epoch.borrow_mut().insert(tenant_id, epoch);
  }

  /// Reads the persisted `SCRIPT FLUSH` epoch of one tenant.
  ///
  /// # Errors
  ///
  /// Returns storage or decoding failures instead of assuming a zero epoch.
  pub(crate) async fn script_epoch(&self, tenant_id: TenantId) -> Result<u64> {
    let client = self.backend.client();
    let ts = client
      .tso()
      .await
      .map_err(|err| kv_error("valkey script tso failed", err))?;
    self.script_epoch_at(tenant_id, ts).await
  }

  /// Reads the persisted epoch at one already observed snapshot.
  async fn script_epoch_at(&self, tenant_id: TenantId, ts: u64) -> Result<u64> {
    let key = script_epoch_key(tenant_id);
    let mut raw_li = self
      .backend
      .client()
      .get(GetReq {
        key_li: vec![key],
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .map_err(|err| kv_error("valkey script epoch read failed", err))?;
    decode_epoch(raw_li.pop().flatten().as_deref())
  }

  /// Loads one script body from `SYS_VALKEY_SCRIPT` under the live flush epoch.
  ///
  /// The epoch and the body are read at the same snapshot, so a concurrent
  /// flush can never pair a fresh epoch with a row it already removed.
  ///
  /// # Errors
  ///
  /// Returns storage or decoding failures instead of reporting `NOSCRIPT`.
  pub(crate) async fn load_script_source(
    &self,
    tenant_id: TenantId,
    sha1: &[u8; SHA1_LEN],
  ) -> Result<Option<Vec<u8>>> {
    let (_, mut source_li) = self.load_script_source_many(tenant_id, &[*sha1]).await?;
    Ok(source_li.pop().flatten())
  }

  /// Loads many script bodies under one snapshot and returns its flush epoch.
  ///
  /// All keys are read in a single `GetReq` after one epoch read at the same
  /// TSO, so `SCRIPT EXISTS` performs two round trips instead of one per digest
  /// and can validate local hits against the exact epoch it read.
  ///
  /// # Errors
  ///
  /// Returns storage or decoding failures instead of reporting `NOSCRIPT`.
  pub(crate) async fn load_script_source_many(
    &self,
    tenant_id: TenantId,
    sha_li: &[[u8; SHA1_LEN]],
  ) -> Result<(u64, Vec<Option<Vec<u8>>>)> {
    if sha_li.is_empty() {
      return Ok((0, Vec::new()));
    }
    let client = self.backend.client();
    let ts = client
      .tso()
      .await
      .map_err(|err| kv_error("valkey script tso failed", err))?;
    let epoch = self.script_epoch_at(tenant_id, ts).await?;
    let key_li = sha_li
      .iter()
      .map(|sha1| script_entry_key(tenant_id, sha1, epoch))
      .collect();
    let source_li = client
      .get(GetReq {
        key_li,
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .map_err(|err| kv_error("valkey script read failed", err))?;
    Ok((epoch, source_li))
  }

  /// Persists one script body under the live flush epoch and returns that epoch.
  ///
  /// The epoch read and the row write share one transaction, so a concurrent
  /// `SCRIPT FLUSH` either wins the read-set conflict or advances the epoch
  /// before the write; a row is never persisted under an obsolete epoch.
  ///
  /// # Errors
  ///
  /// Returns storage failures without touching the local cache.
  pub(crate) async fn persist_script_live(
    &self,
    tenant_id: TenantId,
    sha1: &[u8; SHA1_LEN],
    src: &[u8],
  ) -> Result<u64> {
    let epoch_key = script_epoch_key(tenant_id);
    let client = self.backend.client();
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey script txn begin failed", err))?;
      let cur_raw = txn
        .get(&epoch_key)
        .await
        .map_err(|err| kv_error("valkey script epoch read failed", err))?;
      let epoch = decode_epoch(cur_raw.as_deref())?;
      let key = script_entry_key(tenant_id, sha1, epoch);
      txn
        .record_mutation_li(vec![MutationEntry::put(&key, src)], &key)
        .map_err(|err| kv_error("valkey script record failed", err))?;
      match txn.commit().await {
        Ok(_) => return Ok(epoch),
        Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
        }
        Err(err) => return Err(kv_error("valkey script commit failed", err)),
      }
    }
    Err(Error::Protocol("valkey script commit retry exhausted"))
  }

  /// Advances the tenant script flush epoch and drops every cached row.
  ///
  /// # Errors
  ///
  /// Returns storage failures and leaves the local cache untouched on failure.
  pub(crate) async fn flush_script(&self, tenant_id: TenantId) -> Result<u64> {
    let (begin, end) = script_range(tenant_id);
    self
      .backend
      .cas_clear_entry_li(&script_epoch_key(tenant_id), &begin, &end)
      .await
  }

  /// Reloads `tenant_name`'s runtime ACL documents when CDC marked them dirty.
  ///
  /// The dirty flag is set by [`ValkeyCdcHandle`](crate::pubsub_hub::ValkeyCdcHandle)
  /// when a peer commits a `SYS_TENANT_ACL_DOC` row, so a steady-state command
  /// performs no metadata round trip. `force` bypasses the flag for a local
  /// write or a credential miss.
  ///
  /// # Errors
  ///
  /// Returns storage or wire decoding failures without replacing the in-memory table.
  pub(crate) async fn sync_acl_if_dirty(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    force: bool,
  ) -> Result<bool> {
    if !force && !self.acl_dirty.borrow().contains(&tenant_id) {
      return Ok(false);
    }
    let doc_li = self
      .auth()
      .plane()
      .store()
      .acl_doc_li(tenant_id, EngineKind::Valkey, TimeoutBudget::empty())
      .await
      .map_err(tenant_error)?;
    let mut record_li = Vec::with_capacity(doc_li.len());
    for doc in doc_li {
      if doc.kind != AclDocKind::User {
        continue;
      }
      record_li.push(decode_acl_user(
        tenant_id,
        tenant_name,
        doc.name.as_str(),
        &doc.rule_raw,
      )?);
    }
    self.auth().replace_tenant_user_li(tenant_name, record_li);
    self.acl_dirty.borrow_mut().remove(&tenant_id);
    Ok(true)
  }

  /// Persists one runtime ACL user into `<prefix>_sys` `SYS_TENANT_ACL_DOC`.
  ///
  /// The shared tenant store commits one optimistic transaction per attempt, so
  /// a concurrent ACL writer or a transient prewrite conflict retries under a
  /// fresh snapshot instead of surfacing a spurious failure.
  async fn persist_acl_doc(&self, tenant_id: TenantId, record: &AclUserRecord) -> Result<()> {
    let doc = AclDoc {
      tenant_id,
      engine: EngineKind::Valkey,
      kind: AclDocKind::User,
      name: record.name.clone(),
      verifier_li: record.credential.iter().cloned().collect(),
      selector_li: Vec::new(),
      rbac_role_li: Vec::new(),
      rule_raw: encode_acl_user(tenant_id, record)?,
      commit_ts: Tso::ZERO,
    };
    for attempt in 0..META_CAS_MAX_RETRY {
      match self
        .auth()
        .plane()
        .store()
        .upsert_acl_doc(&doc, TimeoutBudget::empty())
        .await
      {
        Ok(_) => return Ok(()),
        Err(_err) if attempt + 1 < META_CAS_MAX_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty())
            .await
            .map_err(Error::Base)?;
        }
        Err(err) => return Err(tenant_error(err)),
      }
    }
    Err(Error::Protocol(
      "valkey ACL document commit retry exhausted",
    ))
  }

  /// Applies `ACL SETUSER` by upserting the tenant ACL document.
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
  ) -> Result<()> {
    self.sync_acl_if_dirty(tenant_id, tenant_name, true).await?;
    let updated = self
      .auth()
      .preview_set_user(tenant_name, user_name, clause_li)?;
    self.persist_acl_doc(tenant_id, &updated).await?;
    self.auth().upsert_user(updated);
    Ok(())
  }

  /// Deletes a batch of runtime ACL users from `<prefix>_sys`.
  ///
  /// # Errors
  ///
  /// Returns storage errors without mutating in-memory users on a failed delete.
  pub(crate) async fn apply_acl_del_user_li(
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
    self.sync_acl_if_dirty(tenant_id, tenant_name, true).await?;
    let existing_li: Vec<&str> = name_li
      .iter()
      .copied()
      .filter(|name| self.auth().user(tenant_name, name).is_some())
      .collect();
    if existing_li.is_empty() {
      return Ok(0);
    }
    for name in &existing_li {
      let mut deleted = false;
      for attempt in 0..META_CAS_MAX_RETRY {
        match self
          .auth()
          .plane()
          .store()
          .delete_acl_doc(
            tenant_id,
            EngineKind::Valkey,
            AclDocKind::User,
            name,
            TimeoutBudget::empty(),
          )
          .await
        {
          Ok(_) => {
            deleted = true;
            break;
          }
          Err(_err) if attempt + 1 < META_CAS_MAX_RETRY => {
            cas_backoff_wait(attempt, TimeoutBudget::empty())
              .await
              .map_err(Error::Base)?;
          }
          Err(err) => return Err(tenant_error(err)),
        }
      }
      if !deleted {
        return Err(Error::Protocol("valkey ACL delete retry exhausted"));
      }
    }
    let removed = u64::try_from(existing_li.len())
      .map_err(|_| Error::Protocol("valkey ACL delete count overflow"))?;
    for name in existing_li {
      let _removed = self.auth().del_user(tenant_name, name);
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
    session_stamp: &mut Option<(TenantId, u64)>,
  ) -> CoreResult<ValkeyAclUser, Error> {
    let (tenant_id, tenant_name) = self.auth().resolve_tenant(req, timeout, abort).await?;
    let now = now_ms();
    let session_fresh = session_stamp.is_some_and(|(tid, at_ms)| {
      tid == tenant_id && now.saturating_sub(at_ms) < SESSION_ACL_COOLDOWN_MS
    });
    if !session_fresh {
      // A cold session reloads the tenant ACL documents once, so a login sees
      // every peer commit even before its CDC event reaches this core. A hot
      // session relies on the dirty flag instead of polling.
      self
        .sync_acl_if_dirty(tenant_id, tenant_name.as_str(), true)
        .await?;
      *session_stamp = Some((tenant_id, now));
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
    self
      .sync_acl_if_dirty(tenant_id, tenant_name.as_str(), true)
      .await?;
    *session_stamp = Some((tenant_id, now_ms()));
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
    session_stamp: &mut Option<(TenantId, u64)>,
  ) -> Result<Option<ValkeyAclUser>> {
    let AuthRefreshCtx {
      req,
      peer_host,
      budget,
      abort,
      tenant_id,
      tenant_name,
    } = ctx;
    self.sync_acl_if_dirty(tenant_id, tenant_name, true).await?;
    *session_stamp = Some((tenant_id, now_ms()));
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

/// Maps one tenant control-plane failure onto the server error.
fn tenant_error(err: anydb_tenant::Error) -> Error {
  match err {
    AnydbTenantError::Base(base) => Error::Base(base),
    _ => Error::Protocol("valkey ACL metadata operation failed"),
  }
}

fn kv_error(msg: &'static str, err: KvError) -> Error {
  match BaseError::from(err) {
    BaseError::Canceled => Error::Base(BaseError::Canceled),
    BaseError::Timeout(kind) => Error::Base(BaseError::Timeout(kind)),
    _ => Error::Protocol(msg),
  }
}

fn server_err_to_lua(err: Error) -> LuaError {
  match err {
    // Cancellation and statement timeout must stay typed so the caller can
    // distinguish them from an ordinary Lua runtime failure.
    Error::Base(base) => LuaError::Base(base),
    Error::Protocol(msg) => LuaError::Runtime(msg),
    _ => LuaError::Runtime("valkey metadata sync failed"),
  }
}
