//! Stateless KV-backed persistence for tenant Lua libraries and runtime ACL users.
//!
//! Each tenant maintains two monotonic metadata epochs in KV: `SYS_VALKEY_FNE`
//! for Lua function libraries (`SYS_VALKEY_FNL`) and `SYS_VALKEY_ACE` for
//! runtime ACL overrides (`SYS_VALKEY_ACU`). Worker cores keep an O(1)
//! in-memory cache keyed by epoch and refresh only on cache miss or epoch drift.

use core::{cell::RefCell, result::Result as CoreResult, str::from_utf8};
use std::{rc::Rc, time::Instant};

use anydb_base::{AuthCredential, EngineKind, RoleId, TenantId, TimeoutBudget};
use anydb_engine_spi::EngineLoginReq;
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq, TiKvTxn, TxnCfg};
use anydb_tenant::AclRecord;
use anydb_valkey_lua::{FunctionRegistry, LuaVm};
use hio::sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::{
  acl::AclPolicy,
  auth::{AclUserRecord, ValkeyAclUser},
  backend::{ValkeyBackend, ValkeyDataStore},
  error::{Error, Result},
  server::ValkeyServer,
};

const FNE_PREFIX: &[u8] = b"SYS_VALKEY_FNE";
const FNL_PREFIX: &[u8] = b"SYS_VALKEY_FNL";
const ACE_PREFIX: &[u8] = b"SYS_VALKEY_ACE";
const ACU_PREFIX: &[u8] = b"SYS_VALKEY_ACU";

const ACL_ENC_VERSION: u8 = 1;
const FLAG_ENABLED: u8 = 1 << 0;
const FLAG_PASS_RESET: u8 = 1 << 1;

const CRED_NONE: u8 = 0;
const CRED_AUTH_NONE: u8 = 1;
const CRED_SHA256: u8 = 2;

const MAX_META_SCAN: u32 = 4_096;

/// Builds a tenant-scoped epoch key under `prefix`.
fn epoch_key(prefix: &[u8], tenant_id: TenantId) -> Vec<u8> {
  let mut key = Vec::with_capacity(prefix.len() + 8);
  key.extend_from_slice(prefix);
  key.extend_from_slice(&tenant_id.get().to_be_bytes());
  key
}

/// Builds a tenant-scoped named entry key under `prefix`.
fn entry_key(prefix: &[u8], tenant_id: TenantId, name: &[u8]) -> Vec<u8> {
  let mut key = Vec::with_capacity(prefix.len() + 8 + name.len());
  key.extend_from_slice(prefix);
  key.extend_from_slice(&tenant_id.get().to_be_bytes());
  key.extend_from_slice(name);
  key
}

/// Builds the half-open `[start, end)` prefix scan bounds for a tenant table.
fn tenant_prefix_range(prefix: &[u8], tenant_id: TenantId) -> (Vec<u8>, Vec<u8>) {
  let start = epoch_key(prefix, tenant_id);
  let next_tid = tenant_id.get().saturating_add(1);
  let mut end = Vec::with_capacity(prefix.len() + 8);
  end.extend_from_slice(prefix);
  end.extend_from_slice(&next_tid.to_be_bytes());
  (start, end)
}

/// Decodes an 8-byte big-endian epoch counter (`0` when absent or malformed).
fn decode_epoch(raw: Option<&[u8]>) -> u64 {
  raw
    .and_then(|slice| slice.try_into().ok())
    .map_or(0, u64::from_be_bytes)
}

/// Encodes one [`AclUserRecord`] into a compact binary payload.
pub(crate) fn encode_acl_user(tenant_id: TenantId, record: &AclUserRecord) -> Vec<u8> {
  let rule_cred = record.credential.as_ref().unwrap_or(&AuthCredential::None);
  let rule_li = record
    .policy
    .record_li(tenant_id, RoleId::new(1), rule_cred);
  let mut out = Vec::with_capacity(64 + rule_li.len() * 16);
  out.push(ACL_ENC_VERSION);
  let mut flag_bits = 0_u8;
  if record.enabled {
    flag_bits |= FLAG_ENABLED;
  }
  if record.pass_reset {
    flag_bits |= FLAG_PASS_RESET;
  }
  out.push(flag_bits);
  match &record.credential {
    None => out.push(CRED_NONE),
    Some(AuthCredential::None) => out.push(CRED_AUTH_NONE),
    Some(AuthCredential::ValkeySha256(digest)) => {
      out.push(CRED_SHA256);
      out.extend_from_slice(digest);
    }
    Some(_) => out.push(CRED_NONE),
  }
  let cnt = u32::try_from(rule_li.len()).unwrap_or(u32::MAX);
  out.extend_from_slice(&cnt.to_be_bytes());
  for rule in rule_li {
    out.extend_from_slice(&rule.flag.to_be_bytes());
    let pat = rule.pattern.as_bytes();
    let pat_len = u32::try_from(pat.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&pat_len.to_be_bytes());
    out.extend_from_slice(&pat[..pat_len as usize]);
  }
  out
}

/// Decodes one [`AclUserRecord`] stored under `SYS_VALKEY_ACU`.
pub(crate) fn decode_acl_user(
  tenant_id: TenantId,
  tenant_name: &str,
  name: &str,
  raw: &[u8],
) -> Option<AclUserRecord> {
  let mut pos = 0_usize;
  let version = *raw.get(pos)?;
  pos += 1;
  if version != ACL_ENC_VERSION {
    return None;
  }
  let flag_bits = *raw.get(pos)?;
  pos += 1;
  let cred_tag = *raw.get(pos)?;
  pos += 1;
  let credential = match cred_tag {
    CRED_NONE => None,
    CRED_AUTH_NONE => Some(AuthCredential::None),
    CRED_SHA256 => {
      let slice = raw.get(pos..pos + 32)?;
      pos += 32;
      let mut digest = [0_u8; 32];
      digest.copy_from_slice(slice);
      Some(AuthCredential::ValkeySha256(digest))
    }
    _ => return None,
  };
  let cnt_bytes: [u8; 4] = raw.get(pos..pos + 4)?.try_into().ok()?;
  pos += 4;
  let cnt = usize::try_from(u32::from_be_bytes(cnt_bytes)).ok()?;
  let mut rule_li = Vec::with_capacity(cnt.min(256));
  let rule_cred = credential.as_ref().unwrap_or(&AuthCredential::None);
  for _ in 0..cnt {
    let flag_raw: [u8; 8] = raw.get(pos..pos + 8)?.try_into().ok()?;
    pos += 8;
    let len_raw: [u8; 4] = raw.get(pos..pos + 4)?.try_into().ok()?;
    pos += 4;
    let pat_len = usize::try_from(u32::from_be_bytes(len_raw)).ok()?;
    let pat_slice = raw.get(pos..pos + pat_len)?;
    pos += pat_len;
    let pattern = from_utf8(pat_slice).ok()?.to_owned();
    rule_li.push(AclRecord {
      tenant_id,
      engine: EngineKind::Valkey,
      role_id: RoleId::new(1),
      pattern: LocalHipStr::from(pattern),
      flag: u64::from_be_bytes(flag_raw),
      credential: rule_cred.clone(),
    });
  }
  Some(AclUserRecord {
    tenant_name: LocalHipStr::from(tenant_name.to_owned()),
    name: LocalHipStr::from(name.to_owned()),
    enabled: (flag_bits & FLAG_ENABLED) != 0,
    policy: AclPolicy::from_record_li(&rule_li),
    credential,
    pass_reset: (flag_bits & FLAG_PASS_RESET) != 0,
  })
}

macro_rules! with_kv_client {
  ($store:expr, $client:ident => $body:expr) => {
    match $store {
      ValkeyDataStore::TiKv($client) => $body,
      #[cfg(feature = "mock")]
      ValkeyDataStore::Mock($client) => $body,
    }
  };
}

async fn kv_get_one<B: KvClient + 'static>(client: &B, key: Vec<u8>) -> Result<Option<Vec<u8>>> {
  let ts = client
    .tso()
    .await
    .map_err(|_| Error::Protocol("valkey metadata tso failed"))?;
  let mut li = client
    .get(GetReq {
      key_li: vec![key],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await
    .map_err(|_| Error::Protocol("valkey metadata get failed"))?;
  Ok(li.pop().flatten())
}

async fn kv_scan_prefix<B: KvClient + 'static>(
  client: &B,
  begin: Vec<u8>,
  end: Vec<u8>,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
  let ts = client
    .tso()
    .await
    .map_err(|_| Error::Protocol("valkey metadata tso failed"))?;
  client
    .scan(ScanReq {
      begin,
      end,
      limit: MAX_META_SCAN,
      ts,
      mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: "internal_valkey_meta".into(),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    })
    .await
    .map_err(|_| Error::Protocol("valkey metadata scan failed"))
}

async fn kv_apply_and_bump_epoch<B: KvClient + 'static>(
  client: &B,
  epoch_k: Vec<u8>,
  mut mutation_li: Vec<MutationEntry>,
) -> Result<u64> {
  let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
    .await
    .map_err(|_| Error::Protocol("valkey metadata txn begin failed"))?;
  let cur_raw = txn
    .get(&epoch_k)
    .await
    .map_err(|_| Error::Protocol("valkey metadata epoch read failed"))?;
  let next_epoch = decode_epoch(cur_raw.as_deref()).saturating_add(1);
  mutation_li.push(MutationEntry::put(&epoch_k, &next_epoch.to_be_bytes()));
  let primary = epoch_k;
  txn
    .record_mutation_li(mutation_li, &primary)
    .map_err(|_| Error::Protocol("valkey metadata record failed"))?;
  txn
    .commit()
    .await
    .map_err(|_| Error::Protocol("valkey metadata commit failed"))?;
  Ok(next_epoch)
}

async fn kv_delete_prefix_and_bump_epoch<B: KvClient + 'static>(
  client: &B,
  epoch_k: Vec<u8>,
  begin: Vec<u8>,
  end: Vec<u8>,
) -> Result<u64> {
  let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
    .await
    .map_err(|_| Error::Protocol("valkey metadata txn begin failed"))?;
  let cur_raw = txn
    .get(&epoch_k)
    .await
    .map_err(|_| Error::Protocol("valkey metadata epoch read failed"))?;
  let next_epoch = decode_epoch(cur_raw.as_deref()).saturating_add(1);
  let pair_li = txn
    .scan(&begin, &end, MAX_META_SCAN)
    .await
    .map_err(|_| Error::Protocol("valkey metadata scan failed"))?;
  let mut mutation_li = Vec::with_capacity(pair_li.len() + 1);
  for (k, _) in pair_li {
    mutation_li.push(MutationEntry::delete(&k));
  }
  mutation_li.push(MutationEntry::put(&epoch_k, &next_epoch.to_be_bytes()));
  let primary = epoch_k;
  txn
    .record_mutation_li(mutation_li, &primary)
    .map_err(|_| Error::Protocol("valkey metadata record failed"))?;
  txn
    .commit()
    .await
    .map_err(|_| Error::Protocol("valkey metadata commit failed"))?;
  Ok(next_epoch)
}

impl ValkeyBackend {
  /// Reads the current metadata epoch stored under `prefix` for `tenant_id`.
  async fn read_epoch(&self, prefix: &[u8], tenant_id: TenantId) -> Result<u64> {
    let key = epoch_key(prefix, tenant_id);
    let raw = with_kv_client!(self.data_store(), client => kv_get_one(client, key).await)?;
    Ok(decode_epoch(raw.as_deref()))
  }

  /// Scans all `(name_suffix, value)` pairs under `prefix` for `tenant_id`.
  async fn scan_tenant_entries(
    &self,
    prefix: &[u8],
    tenant_id: TenantId,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let (begin, end) = tenant_prefix_range(prefix, tenant_id);
    let strip_len = prefix.len() + 8;
    let raw_li =
      with_kv_client!(self.data_store(), client => kv_scan_prefix(client, begin, end).await)?;
    Ok(
      raw_li
        .into_iter()
        .filter_map(|(k, v)| k.get(strip_len..).map(|suffix| (suffix.to_vec(), v)))
        .collect(),
    )
  }

  /// Writes one metadata entry and increments its tenant epoch atomically.
  async fn put_entry(
    &self,
    epoch_prefix: &[u8],
    entry_prefix: &[u8],
    tenant_id: TenantId,
    name: &[u8],
    val: &[u8],
  ) -> Result<u64> {
    let ep_key = epoch_key(epoch_prefix, tenant_id);
    let item_key = entry_key(entry_prefix, tenant_id, name);
    let mutation_li = vec![MutationEntry::put(&item_key, val)];
    with_kv_client!(
      self.data_store(),
      client => kv_apply_and_bump_epoch(client, ep_key, mutation_li).await
    )
  }

  /// Deletes one metadata entry and increments its tenant epoch atomically.
  async fn delete_entry(
    &self,
    epoch_prefix: &[u8],
    entry_prefix: &[u8],
    tenant_id: TenantId,
    name: &[u8],
  ) -> Result<u64> {
    let ep_key = epoch_key(epoch_prefix, tenant_id);
    let item_key = entry_key(entry_prefix, tenant_id, name);
    let mutation_li = vec![MutationEntry::delete(&item_key)];
    with_kv_client!(
      self.data_store(),
      client => kv_apply_and_bump_epoch(client, ep_key, mutation_li).await
    )
  }

  /// Clears all tenant metadata entries under `entry_prefix` and bumps epoch.
  async fn clear_entries(
    &self,
    epoch_prefix: &[u8],
    entry_prefix: &[u8],
    tenant_id: TenantId,
  ) -> Result<u64> {
    let ep_key = epoch_key(epoch_prefix, tenant_id);
    let (begin, end) = tenant_prefix_range(entry_prefix, tenant_id);
    with_kv_client!(
      self.data_store(),
      client => kv_delete_prefix_and_bump_epoch(client, ep_key, begin, end).await
    )
  }
}

/// Per-core cached ACL sync epoch table indexed by tenant id.
#[derive(Default)]
pub(crate) struct AclEpochMap(RefCell<HashMap<TenantId, u64>>);

impl ValkeyServer {
  /// Synchronizes `tenant_id`'s local [`FunctionRegistry`] from KV if its epoch changed.
  ///
  /// Returns `Ok(true)` when a reload actually occurred.
  pub(crate) async fn sync_functions_if_stale(
    &self,
    tenant_id: TenantId,
    abort: &AbortToken,
  ) -> bool {
    let Some(backend) = &self.backend else {
      return false;
    };
    let Ok(remote_epoch) = backend.read_epoch(FNE_PREFIX, tenant_id).await else {
      return false;
    };
    let local_epoch = self
      .lua
      .borrow()
      .get(&tenant_id)
      .map_or(0, |state| state.func_epoch);
    if remote_epoch == local_epoch {
      return false;
    }
    let Ok(entry_li) = backend.scan_tenant_entries(FNL_PREFIX, tenant_id).await else {
      return false;
    };
    let mut fresh = FunctionRegistry::new();
    let mut vm = LuaVm::new();
    for (_, code) in entry_li {
      let _ = vm.function_load_opt(&mut fresh, &code, true, abort);
    }
    let mut map = self.lua.borrow_mut();
    let state = map.entry(tenant_id).or_default();
    state.registry = Rc::new(fresh);
    state.func_epoch = remote_epoch;
    true
  }

  /// Persists one loaded Lua library into KV and updates the cached epoch.
  pub(crate) async fn persist_function_load(
    &self,
    tenant_id: TenantId,
    lib_name: &[u8],
    code: &[u8],
  ) {
    let Some(backend) = &self.backend else {
      return;
    };
    if let Ok(next_epoch) = backend
      .put_entry(FNE_PREFIX, FNL_PREFIX, tenant_id, lib_name, code)
      .await
    {
      let mut map = self.lua.borrow_mut();
      let state = map.entry(tenant_id).or_default();
      state.func_epoch = next_epoch;
    }
  }

  /// Deletes one Lua library from KV and updates the cached epoch.
  pub(crate) async fn persist_function_delete(&self, tenant_id: TenantId, lib_name: &[u8]) {
    let Some(backend) = &self.backend else {
      return;
    };
    if let Ok(next_epoch) = backend
      .delete_entry(FNE_PREFIX, FNL_PREFIX, tenant_id, lib_name)
      .await
    {
      let mut map = self.lua.borrow_mut();
      let state = map.entry(tenant_id).or_default();
      state.func_epoch = next_epoch;
    }
  }

  /// Clears all Lua libraries for `tenant_id` in KV and updates the cached epoch.
  pub(crate) async fn persist_function_flush(&self, tenant_id: TenantId) {
    let Some(backend) = &self.backend else {
      return;
    };
    if let Ok(next_epoch) = backend
      .clear_entries(FNE_PREFIX, FNL_PREFIX, tenant_id)
      .await
    {
      let mut map = self.lua.borrow_mut();
      let state = map.entry(tenant_id).or_default();
      state.func_epoch = next_epoch;
    }
  }

  /// Synchronizes `tenant_name`'s runtime ACL overrides from KV if `SYS_VALKEY_ACE` changed.
  pub(crate) async fn sync_acl_if_stale(&self, tenant_id: TenantId, tenant_name: &str) -> bool {
    let Some(backend) = &self.backend else {
      return false;
    };
    let Ok(remote_epoch) = backend.read_epoch(ACE_PREFIX, tenant_id).await else {
      return false;
    };
    let local_epoch = self
      .acl_epoch
      .0
      .borrow()
      .get(&tenant_id)
      .copied()
      .unwrap_or(0);
    if remote_epoch == local_epoch {
      return false;
    }
    let Ok(raw_li) = backend.scan_tenant_entries(ACU_PREFIX, tenant_id).await else {
      return false;
    };
    let mut record_li = Vec::with_capacity(raw_li.len());
    for (suffix, payload) in raw_li {
      if let Ok(name) = from_utf8(&suffix)
        && let Some(record) = decode_acl_user(tenant_id, tenant_name, name, &payload)
      {
        record_li.push(record);
      }
    }
    self.auth().replace_tenant_users(tenant_name, record_li);
    self
      .acl_epoch
      .0
      .borrow_mut()
      .insert(tenant_id, remote_epoch);
    true
  }

  /// Persists one updated ACL user record into KV and updates the cached epoch.
  pub(crate) async fn persist_acl_set_user(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    user_name: &str,
  ) {
    let Some(backend) = &self.backend else {
      return;
    };
    let Some(record) = self.auth().user(tenant_name, user_name) else {
      return;
    };
    let payload = encode_acl_user(tenant_id, &record);
    if let Ok(next_epoch) = backend
      .put_entry(
        ACE_PREFIX,
        ACU_PREFIX,
        tenant_id,
        user_name.as_bytes(),
        &payload,
      )
      .await
    {
      self.acl_epoch.0.borrow_mut().insert(tenant_id, next_epoch);
    }
  }

  /// Removes one ACL user record from KV and updates the cached epoch.
  pub(crate) async fn persist_acl_del_user(&self, tenant_id: TenantId, user_name: &str) {
    let Some(backend) = &self.backend else {
      return;
    };
    if let Ok(next_epoch) = backend
      .delete_entry(ACE_PREFIX, ACU_PREFIX, tenant_id, user_name.as_bytes())
      .await
    {
      self.acl_epoch.0.borrow_mut().insert(tenant_id, next_epoch);
    }
  }

  /// Resolves one login, synchronizing KV ACL metadata on epoch drift or miss.
  pub(crate) async fn resolve_login_synced(
    &self,
    req: &EngineLoginReq<'_>,
    peer_host: Option<&str>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<ValkeyAclUser, Error> {
    let first = self
      .auth()
      .resolve_with_host(req, peer_host, timeout, abort)
      .await;
    if self.backend.is_none() {
      return first;
    }
    let synced = match &first {
      Ok(lookup) => {
        self
          .sync_acl_if_stale(
            lookup.tenant_id(),
            lookup.auth.identity.tenant_name.as_str(),
          )
          .await
      }
      Err(_) => {
        let default_req = EngineLoginReq {
          role_name: "default",
          ..*req
        };
        if let Ok(base) = self
          .auth()
          .resolve_with_host(&default_req, None, timeout, abort)
          .await
        {
          self
            .sync_acl_if_stale(base.tenant_id(), base.auth.identity.tenant_name.as_str())
            .await
        } else {
          false
        }
      }
    };
    if !synced {
      return first;
    }
    self
      .auth()
      .resolve_with_host(req, peer_host, timeout, abort)
      .await
  }
}
