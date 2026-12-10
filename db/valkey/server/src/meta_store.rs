//! Stateless KV-backed metadata synchronization and CAS write operations for [`ValkeyServer`].

use core::{result::Result as CoreResult, str::from_utf8};
use std::rc::Rc;

use anydb_base::{Error as BaseError, TenantId, TimeoutBudget, now_ms};
use anydb_engine_spi::EngineLoginReq;
use anydb_kv::{KvClient, MutationEntry};
use anydb_valkey_lua::{Error as LuaError, FunctionRegistry, LuaVm};
use anydb_valkey_proto::CmdArg;
use hio::sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use crate::{
  auth::ValkeyAclUser,
  error::{Error, Result},
  meta_codec::{
    ACE_PREFIX, ACU_PREFIX, FNE_PREFIX, FNL_PREFIX, decode_acl_user, encode_acl_user, entry_key,
  },
  meta_kv::{CasOutcome, META_CAS_MAX_RETRY, SESSION_ACL_COOLDOWN_MS, within_cooldown},
  server::ValkeyServer,
};

/// Lookup inputs for refreshing ACL state after a credential mismatch.
pub(crate) struct AuthRefreshCtx<'a> {
  pub(crate) req: &'a EngineLoginReq<'a>,
  pub(crate) peer_host: Option<&'a str>,
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: &'a AbortToken,
  pub(crate) tenant_id: TenantId,
  pub(crate) tenant_name: &'a str,
}

impl<B: KvClient> ValkeyServer<B> {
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
    let Some(backend) = &self.backend else {
      return Ok(false);
    };
    let now = now_ms();
    let (local_epoch, last_sync_ms) = self
      .lua
      .borrow()
      .get(&tenant_id)
      .map_or((0, 0), |state| (state.func_epoch, state.last_sync_ms));
    if !force && within_cooldown(last_sync_ms, self.acl_epoch.cooldown_ms(), now) {
      return Ok(false);
    }
    let Some((remote_epoch, entry_li)) = backend
      .sync_tenant_entry_li(FNE_PREFIX, FNL_PREFIX, tenant_id, local_epoch)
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
    let mut vm = LuaVm::new();
    let mut seen_lib = HashSet::with_capacity(entry_li.len());
    for (lib_name, code) in entry_li {
      if abort.is_aborted() {
        return Err(Error::Base(BaseError::Canceled));
      }
      if !seen_lib.insert(lib_name.clone()) {
        return Err(Error::Protocol("duplicate lua library entry in KV"));
      }
      let loaded_name = vm
        .function_load_opt(&mut fresh, &code, false, abort)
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
    if self.backend.is_none() {
      let mut vm = LuaVm::new();
      vm.set_timeout(budget);
      return self.with_tenant_lua_mut(tenant_id, |registry, _| {
        vm.function_load_opt(registry, code, replace, abort)
      });
    }
    let Some(backend) = &self.backend else {
      return Err(LuaError::Runtime("storage backend unavailable"));
    };
    for _ in 0..META_CAS_MAX_RETRY {
      if let Err(err) = self.sync_func_if_stale(tenant_id, abort, true).await {
        return Err(server_err_to_lua(err));
      }
      let local_epoch = self
        .lua
        .borrow()
        .get(&tenant_id)
        .map_or(0, |state| state.func_epoch);
      let mut candidate = (*self.registry_rc(tenant_id)).clone();
      let mut vm = LuaVm::new();
      vm.set_timeout(budget);
      let lib_name = vm.function_load_opt(&mut candidate, code, replace, abort)?;
      let item_key = entry_key(FNL_PREFIX, tenant_id, &lib_name);
      let mutation_li = [MutationEntry::put(&item_key, code)];
      match backend
        .cas_mutate_epoch(FNE_PREFIX, tenant_id, Some(local_epoch), &mutation_li)
        .await
      {
        Ok(outcome @ CasOutcome::Committed { .. }) => {
          self
            .finish_func_cas(tenant_id, local_epoch, outcome, candidate, abort)
            .await?;
          return Ok(lib_name);
        }
        Ok(CasOutcome::StaleEpoch) => continue,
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
    if self.backend.is_none() {
      return self.with_tenant_lua_mut(tenant_id, |registry, _| registry.delete(lib_name));
    }
    let Some(backend) = &self.backend else {
      return Err(LuaError::Runtime("storage backend unavailable"));
    };
    for _ in 0..META_CAS_MAX_RETRY {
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
      let item_key = entry_key(FNL_PREFIX, tenant_id, lib_name);
      let mutation_li = [MutationEntry::delete(&item_key)];
      match backend
        .cas_mutate_epoch(FNE_PREFIX, tenant_id, Some(local_epoch), &mutation_li)
        .await
      {
        Ok(outcome @ CasOutcome::Committed { .. }) => {
          return self
            .finish_func_cas(tenant_id, local_epoch, outcome, candidate, abort)
            .await;
        }
        Ok(CasOutcome::StaleEpoch) => continue,
        Err(err) => return Err(server_err_to_lua(err)),
      }
    }
    Err(LuaError::Runtime("metadata CAS retry exhausted"))
  }

  async fn finish_func_cas(
    &self,
    tenant_id: TenantId,
    local_epoch: u64,
    outcome: CasOutcome,
    candidate: FunctionRegistry,
    abort: &AbortToken,
  ) -> CoreResult<(), LuaError> {
    let CasOutcome::Committed {
      prev_epoch,
      next_epoch,
    } = outcome
    else {
      return Ok(());
    };
    if prev_epoch == local_epoch {
      let mut map = self.lua.borrow_mut();
      let state = map.entry(tenant_id).or_default();
      state.registry = Rc::new(candidate);
      state.func_epoch = next_epoch;
      state.last_sync_ms = now_ms();
    } else if let Err(err) = self.sync_func_if_stale(tenant_id, abort, true).await {
      return Err(server_err_to_lua(err));
    }
    Ok(())
  }

  /// Atomically flushes all Lua libraries for `tenant_id` in KV before clearing memory.
  pub(crate) async fn apply_function_flush(&self, tenant_id: TenantId) -> Result<()> {
    let Some(backend) = &self.backend else {
      self.with_tenant_lua_mut(tenant_id, |registry, _| registry.flush());
      return Ok(());
    };
    let next_epoch = backend
      .cas_clear_entry_li(FNE_PREFIX, FNL_PREFIX, tenant_id)
      .await?;
    let now = now_ms();
    let mut map = self.lua.borrow_mut();
    let state = map.entry(tenant_id).or_default();
    state.registry = Rc::new(FunctionRegistry::new());
    state.func_epoch = next_epoch;
    state.last_sync_ms = now;
    Ok(())
  }

  /// Synchronizes `tenant_name`'s runtime ACL overrides from KV if `SYS_VALKEY_ACE` changed.
  ///
  /// # Errors
  ///
  /// Returns storage or wire decoding failures without replacing the in-memory table.
  pub(crate) async fn sync_acl_if_stale(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    force: bool,
  ) -> Result<bool> {
    let Some(backend) = &self.backend else {
      return Ok(false);
    };
    let now = now_ms();
    let (local_epoch, last_sync_ms) = self.acl_epoch.epoch_and_last(tenant_id);
    if !force && within_cooldown(last_sync_ms, self.acl_epoch.cooldown_ms(), now) {
      return Ok(false);
    }
    let Some((remote_epoch, raw_li)) = backend
      .sync_tenant_entry_li(ACE_PREFIX, ACU_PREFIX, tenant_id, local_epoch)
      .await?
    else {
      self
        .acl_epoch
        .record_sync(tenant_id, local_epoch, now, false);
      return Ok(false);
    };
    let mut record_li = Vec::with_capacity(raw_li.len());
    for (suffix, payload) in raw_li {
      let name = from_utf8(&suffix).map_err(|_| Error::Protocol("invalid utf8 in ACL user key"))?;
      record_li.push(decode_acl_user(tenant_id, tenant_name, name, &payload)?);
    }
    self.auth().replace_tenant_user_li(tenant_name, record_li);
    self
      .acl_epoch
      .record_sync(tenant_id, remote_epoch, now, true);
    Ok(true)
  }

  /// Applies `ACL SETUSER` under KV epoch CAS so peer partial updates never clobber rules.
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
    if self.backend.is_none() {
      return self.auth().set_user(tenant_name, user_name, clause_li);
    }
    let Some(backend) = &self.backend else {
      return Err(Error::Protocol("storage backend unavailable"));
    };
    for _ in 0..META_CAS_MAX_RETRY {
      self.sync_acl_if_stale(tenant_id, tenant_name, true).await?;
      let (local_epoch, _) = self.acl_epoch.epoch_and_last(tenant_id);
      let updated = self
        .auth()
        .preview_set_user(tenant_name, user_name, clause_li)?;
      let payload = encode_acl_user(tenant_id, &updated)?;
      let item_key = entry_key(ACU_PREFIX, tenant_id, user_name.as_bytes());
      let mutation_li = [MutationEntry::put(&item_key, &payload)];
      match backend
        .cas_mutate_epoch(ACE_PREFIX, tenant_id, Some(local_epoch), &mutation_li)
        .await?
      {
        CasOutcome::Committed {
          prev_epoch,
          next_epoch,
        } => {
          if prev_epoch == local_epoch {
            self.auth().upsert_user(updated);
            self
              .acl_epoch
              .record_sync(tenant_id, next_epoch, now_ms(), true);
          } else {
            self.sync_acl_if_stale(tenant_id, tenant_name, true).await?;
          }
          return Ok(());
        }
        CasOutcome::StaleEpoch => continue,
      }
    }
    Err(Error::Protocol("valkey ACL metadata CAS retry exhausted"))
  }

  /// Deletes a batch of runtime ACL users in a single KV CAS transaction.
  ///
  /// # Errors
  ///
  /// Returns storage errors without mutating in-memory users.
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
    if self.backend.is_none() {
      let mut removed = 0_u64;
      for name in name_li {
        if self.auth().del_user(tenant_name, name) {
          removed = removed.saturating_add(1);
        }
      }
      return Ok(removed);
    }
    let Some(backend) = &self.backend else {
      return Err(Error::Protocol("storage backend unavailable"));
    };
    for _ in 0..META_CAS_MAX_RETRY {
      self.sync_acl_if_stale(tenant_id, tenant_name, true).await?;
      let (local_epoch, _) = self.acl_epoch.epoch_and_last(tenant_id);
      let existing_li: Vec<&str> = name_li
        .iter()
        .copied()
        .filter(|name| self.auth().user(tenant_name, name).is_some())
        .collect();
      if existing_li.is_empty() {
        return Ok(0);
      }
      let mutation_li: Vec<MutationEntry> = existing_li
        .iter()
        .map(|name| MutationEntry::delete(&entry_key(ACU_PREFIX, tenant_id, name.as_bytes())))
        .collect();
      match backend
        .cas_mutate_epoch(ACE_PREFIX, tenant_id, Some(local_epoch), &mutation_li)
        .await?
      {
        CasOutcome::Committed {
          prev_epoch,
          next_epoch,
        } => {
          let removed = u64::try_from(existing_li.len()).unwrap_or(u64::MAX);
          if prev_epoch == local_epoch {
            for name in existing_li {
              let _ = self.auth().del_user(tenant_name, name);
            }
            self
              .acl_epoch
              .record_sync(tenant_id, next_epoch, now_ms(), true);
          } else {
            self.sync_acl_if_stale(tenant_id, tenant_name, true).await?;
          }
          return Ok(removed);
        }
        CasOutcome::StaleEpoch => continue,
      }
    }
    Err(Error::Protocol("valkey ACL delete CAS retry exhausted"))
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
    if self.backend.is_none() {
      return self
        .auth()
        .resolve_with_host(req, peer_host, timeout, abort)
        .await;
    }
    let (tenant_id, tenant_name) = self.auth().resolve_tenant(req, timeout, abort).await?;
    let role_name = req.resolve().role_name;
    let now = now_ms();
    let session_fresh = session_stamp.is_some_and(|(tid, at_ms)| {
      tid == tenant_id && now.saturating_sub(at_ms) < SESSION_ACL_COOLDOWN_MS
    });
    if !session_fresh {
      let _ = self
        .sync_acl_if_stale(tenant_id, tenant_name.as_str(), false)
        .await;
      *session_stamp = Some((tenant_id, now_ms()));
    }
    let res = self
      .auth()
      .resolve_with_host(req, peer_host, timeout, abort)
      .await;
    if res.is_ok() {
      return res;
    }
    if session_fresh
      && !self.acl_epoch.is_neg_cached(tenant_id, role_name, now_ms())
      && self
        .sync_acl_if_stale(tenant_id, tenant_name.as_str(), true)
        .await
        .unwrap_or(false)
    {
      *session_stamp = Some((tenant_id, now_ms()));
      let retried = self
        .auth()
        .resolve_with_host(req, peer_host, timeout, abort)
        .await;
      if retried.is_ok() {
        return retried;
      }
    }
    self
      .acl_epoch
      .record_neg_user(tenant_id, role_name, now_ms());
    res
  }

  /// Refreshes ACL overrides once after a password verification miss and caches negative hits.
  pub(crate) async fn refresh_acl_after_auth_miss(
    &self,
    ctx: AuthRefreshCtx<'_>,
    session_stamp: &mut Option<(TenantId, u64)>,
  ) -> Option<ValkeyAclUser> {
    self.backend.as_ref()?;
    let AuthRefreshCtx {
      req,
      peer_host,
      budget,
      abort,
      tenant_id,
      tenant_name,
    } = ctx;
    let role_name = req.resolve().role_name;
    if self.acl_epoch.is_neg_cached(tenant_id, role_name, now_ms()) {
      return None;
    }
    let changed = self
      .sync_acl_if_stale(tenant_id, tenant_name, true)
      .await
      .unwrap_or(false);
    *session_stamp = Some((tenant_id, now_ms()));
    if !changed {
      self
        .acl_epoch
        .record_neg_user(tenant_id, role_name, now_ms());
      return None;
    }
    self
      .auth()
      .resolve_with_host(req, peer_host, budget, abort)
      .await
      .ok()
  }

  /// Caches an authentication credential mismatch for one user until cooldown/epoch change.
  pub(crate) fn record_auth_neg(&self, tenant_id: TenantId, role_name: &str) {
    self
      .acl_epoch
      .record_neg_user(tenant_id, role_name, now_ms());
  }
}

fn server_err_to_lua(err: Error) -> LuaError {
  match err {
    Error::Base(BaseError::Canceled) => LuaError::Base(BaseError::Canceled),
    Error::Protocol(msg) => LuaError::Runtime(msg),
    _ => LuaError::Runtime("valkey metadata sync failed"),
  }
}
