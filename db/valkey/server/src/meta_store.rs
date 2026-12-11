//! Stateless KV-backed metadata synchronization and CAS write operations for [`ValkeyServer`].

use core::{result::Result as CoreResult, str::from_utf8};
use std::{rc::Rc, time::Instant};

use anydb_base::{Error as BaseError, TenantId, TimeoutBudget, cas_backoff_wait, now_ms};
use anydb_engine_spi::EngineLoginReq;
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode, TiKvTxn, TxnCfg};
use anydb_valkey_lua::{Error as LuaError, FunctionRegistry, LuaVm, ScriptStore};
use anydb_valkey_proto::CmdArg;
use anydb_valkey_store::SHA1_LEN;
use hio::sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use crate::{
  auth::ValkeyAclUser,
  command_lua::FunctionLoadHost,
  error::{Error, Result},
  meta_codec::{
    ACE_PREFIX, ACU_PREFIX, decode_acl_user, decode_epoch, encode_acl_user, entry_key,
    func_entry_key, func_entry_name, func_epoch_key, func_range, script_entry_key,
    script_epoch_key, script_range, tenant_prefix_range,
  },
  meta_kv::{CasOutcome, EpochScan, META_CAS_MAX_RETRY, SESSION_ACL_COOLDOWN_MS, within_cooldown},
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
    if !force && within_cooldown(last_sync_ms, self.acl_epoch.cooldown_ms(), now) {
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
    let backend = &self.backend;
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
      let item_key = func_entry_key(tenant_id, lib_name);
      let mutation_li = [MutationEntry::delete(&item_key)];
      match backend
        .cas_mutate_epoch(&func_epoch_key(tenant_id), Some(local_epoch), &mutation_li)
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
    let key = script_epoch_key(tenant_id);
    let client = self.backend.client();
    let ts = client
      .tso()
      .await
      .map_err(|err| kv_error("valkey script tso failed", err))?;
    let mut raw_li = client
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
  /// # Errors
  ///
  /// Returns storage or decoding failures instead of reporting `NOSCRIPT`.
  pub(crate) async fn load_script_source(
    &self,
    tenant_id: TenantId,
    sha1: &[u8; SHA1_LEN],
  ) -> Result<Option<Vec<u8>>> {
    let epoch = self.script_epoch(tenant_id).await?;
    let key = script_entry_key(tenant_id, sha1, epoch);
    let client = self.backend.client();
    let ts = client
      .tso()
      .await
      .map_err(|err| kv_error("valkey script tso failed", err))?;
    let mut raw_li = client
      .get(GetReq {
        key_li: vec![key],
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .map_err(|err| kv_error("valkey script read failed", err))?;
    Ok(raw_li.pop().flatten())
  }

  /// Persists one script body under the live `SYS_VALKEY_SCRIPT` flush epoch.
  ///
  /// Concurrent loads write distinct `(sha1, epoch)` rows, so no epoch CAS is
  /// required; a racing flush only makes the freshly written row obsolete.
  ///
  /// # Errors
  ///
  /// Returns storage failures without leaving a half-installed local cache.
  pub(crate) async fn persist_script(
    &self,
    tenant_id: TenantId,
    sha1: &[u8; SHA1_LEN],
    src: &[u8],
  ) -> Result<()> {
    let epoch = self.script_epoch(tenant_id).await?;
    let key = script_entry_key(tenant_id, sha1, epoch);
    let client = self.backend.client();
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey script txn begin failed", err))?;
      txn
        .record_mutation_li(vec![MutationEntry::put(&key, src)], &key)
        .map_err(|err| kv_error("valkey script record failed", err))?;
      match txn.commit().await {
        Ok(_) => return Ok(()),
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
  pub(crate) async fn flush_scripts(&self, tenant_id: TenantId) -> Result<u64> {
    let (begin, end) = script_range(tenant_id);
    self
      .backend
      .cas_clear_entry_li(&script_epoch_key(tenant_id), &begin, &end)
      .await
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
    let backend = &self.backend;
    let now = now_ms();
    let (local_epoch, last_sync_ms) = self.acl_epoch.epoch_and_last(tenant_id);
    if !force && within_cooldown(last_sync_ms, self.acl_epoch.cooldown_ms(), now) {
      return Ok(false);
    }
    let (begin, end) = tenant_prefix_range(ACU_PREFIX, tenant_id);
    let Some((remote_epoch, raw_li)) = backend
      .sync_tenant_entry_li(
        EpochScan {
          epoch_key: entry_key(ACE_PREFIX, tenant_id, b""),
          begin,
          end,
        },
        ACU_PREFIX,
        tenant_id,
        local_epoch,
      )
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
    let backend = &self.backend;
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
        .cas_mutate_epoch(
          &entry_key(ACE_PREFIX, tenant_id, b""),
          Some(local_epoch),
          &mutation_li,
        )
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
    let backend = &self.backend;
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
        .cas_mutate_epoch(
          &entry_key(ACE_PREFIX, tenant_id, b""),
          Some(local_epoch),
          &mutation_li,
        )
        .await?
      {
        CasOutcome::Committed {
          prev_epoch,
          next_epoch,
        } => {
          let removed = u64::try_from(existing_li.len())
            .map_err(|_| Error::Protocol("valkey ACL delete count overflow"))?;
          if prev_epoch == local_epoch {
            for name in existing_li {
              let _removed = self.auth().del_user(tenant_name, name);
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
    let (tenant_id, tenant_name) = self.auth().resolve_tenant(req, timeout, abort).await?;
    let role_name = req.resolve().role_name;
    let now = now_ms();
    let session_fresh = session_stamp.is_some_and(|(tid, at_ms)| {
      tid == tenant_id && now.saturating_sub(at_ms) < SESSION_ACL_COOLDOWN_MS
    });
    if !session_fresh {
      self
        .sync_acl_if_stale(tenant_id, tenant_name.as_str(), false)
        .await?;
      *session_stamp = Some((tenant_id, now_ms()));
    }
    let res = self
      .auth()
      .resolve_with_host(req, peer_host, timeout, abort)
      .await;
    if res.is_ok() {
      return res;
    }
    let refreshed =
      if session_fresh && !self.acl_epoch.is_neg_cached(tenant_id, role_name, now_ms()) {
        self
          .sync_acl_if_stale(tenant_id, tenant_name.as_str(), true)
          .await?
      } else {
        false
      };
    if refreshed {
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
  ) -> Result<Option<ValkeyAclUser>> {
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
      return Ok(None);
    }
    let changed = self.sync_acl_if_stale(tenant_id, tenant_name, true).await?;
    *session_stamp = Some((tenant_id, now_ms()));
    if !changed {
      self
        .acl_epoch
        .record_neg_user(tenant_id, role_name, now_ms());
      return Ok(None);
    }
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

  /// Caches an authentication credential mismatch for one user until cooldown/epoch change.
  pub(crate) fn record_auth_neg(&self, tenant_id: TenantId, role_name: &str) {
    self
      .acl_epoch
      .record_neg_user(tenant_id, role_name, now_ms());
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
    Error::Base(BaseError::Canceled) => LuaError::Base(BaseError::Canceled),
    Error::Protocol(msg) => LuaError::Runtime(msg),
    _ => LuaError::Runtime("valkey metadata sync failed"),
  }
}
