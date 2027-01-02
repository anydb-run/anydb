//! Envelope-encrypted tenant worker secret keyring, KV/CDC cache, and `env.<SECRET>` injection (`SO1_05`).

use core::{fmt, str};

use anydb_rel_sys::{WORKER_SECRET_SCHEMA, WorkerSecretRow, WorkerSecretRowKey};
use anydb_spi_kv::{CdcCursor, CdcOp, CdcSource, KeyRange, KvStore};
use anydb_spi_rel::{
  DecodedKey, RelKey, RelRow, RowKeyAad, SpiRowCodec, decode_kv_key, ordkey, prefix_upper, row_key,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{KeyspaceId, RowScratch, TableId, TenantId};
use anydb_spi_worker::{WorkerBundle, WorkerErr, WorkerResult};
use chunk_aead::{SecretHeader, SecretScope, Zeroizing, open_secret_with, seal_secret};
use ihash::{HashMap, HashMapExt};

const SECRET_SCAN_PAGE_LIMIT: usize = 256;
const SECRET_CDC_BATCH_LIMIT: usize = 256;
const SECRET_CDC_MAX_PAGES: usize = 64;

/// Identifies one worker whose encrypted secret snapshot may have changed.
type TenantSecretEntry = (TenantId, Box<str>);
/// Aggregates changed workers and whether more CDC pages remain.
type TenantSecretBatch = (Vec<TenantSecretEntry>, bool);

/// Authoritative table identifier protecting `worker_secret` AAD scopes.
pub const WORKER_SECRET_TABLE_ID: TableId = WorkerSecretRow::TABLE;

/// Returns the injective length-prefixed scope bytes `u32_le(worker_name.len()) || worker_name || u32_le(secret_key.len()) || secret_key` bound into AEAD AAD.
pub fn worker_secret_scope_key(worker_name: &str, secret_key: &str) -> WorkerResult<Vec<u8>> {
  let worker_len = u32::try_from(worker_name.len())
    .map_err(|_| WorkerErr::InvalidState(Box::from("worker_name exceeds u32 length")))?;
  let key_len = u32::try_from(secret_key.len())
    .map_err(|_| WorkerErr::InvalidState(Box::from("secret_key exceeds u32 length")))?;
  let total = 8_usize
    .saturating_add(worker_name.len())
    .saturating_add(secret_key.len());
  let mut out = Vec::with_capacity(total);
  out.extend_from_slice(&worker_len.to_le_bytes());
  out.extend_from_slice(worker_name.as_bytes());
  out.extend_from_slice(&key_len.to_le_bytes());
  out.extend_from_slice(secret_key.as_bytes());
  Ok(out)
}

/// Versioned platform master keyring for sealing and opening `worker_secret` ciphertexts.
///
/// Secret key bytes are wrapped in [`Zeroizing`] and never exposed through [`fmt::Debug`].
#[derive(Clone, Default)]
pub struct WorkerSecretKeyring {
  keys: HashMap<u32, Zeroizing<[u8; 32]>>,
  active_ver: Option<u32>,
}

impl WorkerSecretKeyring {
  /// Creates an empty keyring.
  #[must_use]
  pub fn new() -> Self {
    Self {
      keys: HashMap::new(),
      active_ver: None,
    }
  }

  /// Creates a keyring seeded with a single non-zero master key version.
  pub fn from_single(key_ver: u32, master_key: [u8; 32]) -> WorkerResult<Self> {
    let mut ring = Self::new();
    ring.insert(key_ver, master_key)?;
    Ok(ring)
  }

  /// Registers or updates `key_ver` (`> 0`) and advances the active version when higher.
  pub fn insert(&mut self, key_ver: u32, master_key: [u8; 32]) -> WorkerResult<()> {
    if key_ver == 0 {
      return Err(WorkerErr::InvalidState(Box::from(
        "zero worker secret key version",
      )));
    }
    self.keys.insert(key_ver, Zeroizing::new(master_key));
    self.active_ver = Some(self.active_ver.map_or(key_ver, |cur| cur.max(key_ver)));
    Ok(())
  }

  /// Returns `true` when no master keys are registered.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.keys.is_empty()
  }

  /// Returns the number of registered master key versions.
  #[must_use]
  pub fn len(&self) -> usize {
    self.keys.len()
  }

  /// Returns the active `(key_ver, master_key)` pair for sealing new secrets.
  #[must_use]
  pub fn active(&self) -> Option<(u32, &[u8; 32])> {
    let ver = self.active_ver?;
    self.keys.get(&ver).map(|key| (ver, &**key))
  }

  /// Looks up a master key by explicit version for decryption during key rotation.
  #[must_use]
  pub fn get(&self, key_ver: u32) -> Option<&[u8; 32]> {
    self.keys.get(&key_ver).map(|key| &**key)
  }
}

impl fmt::Debug for WorkerSecretKeyring {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("WorkerSecretKeyring")
      .field("active_ver", &self.active_ver)
      .field("key_cnt", &self.keys.len())
      .finish()
  }
}

/// Seals UTF-8 secret plaintext (without NUL bytes) using the active master key in `keyring`.
pub fn seal_worker_secret(
  keyring: &WorkerSecretKeyring,
  tenant_id: u64,
  worker_name: &str,
  secret_key: &str,
  plain: &[u8],
) -> WorkerResult<(u32, Vec<u8>)> {
  if tenant_id == 0 || worker_name.is_empty() || secret_key.is_empty() {
    return Err(WorkerErr::InvalidState(Box::from(
      "invalid worker secret scope",
    )));
  }
  if plain.contains(&0) || str::from_utf8(plain).is_err() {
    return Err(WorkerErr::InvalidState(Box::from(
      "worker secret payload must be valid utf-8 without nul bytes",
    )));
  }
  let (key_ver, master_key) = keyring.active().ok_or_else(|| {
    WorkerErr::InvalidState(Box::from("worker secret master keyring not configured"))
  })?;
  let scope_key = worker_secret_scope_key(worker_name, secret_key)?;
  let scope = SecretScope::new(tenant_id, WORKER_SECRET_TABLE_ID.get(), &scope_key);
  let ct = seal_secret(master_key, key_ver, scope, plain)
    .map_err(|_| WorkerErr::InvalidState(Box::from("worker secret seal failed")))?;
  Ok((key_ver, ct))
}

/// Decrypts and verifies one `worker_secret` row in memory using `SecretScope` AAD and `keyring`.
///
/// Never includes secret plaintext or ciphertext in returned error messages.
pub fn open_worker_secret(
  keyring: &WorkerSecretKeyring,
  row: &WorkerSecretRow,
) -> WorkerResult<Zeroizing<String>> {
  if row.tenant_id == 0
    || row.worker_name.is_empty()
    || row.secret_key.is_empty()
    || row.key_ver == 0
    || row.ciphertext.is_empty()
  {
    return Err(WorkerErr::InvalidState(Box::from(
      "invalid worker_secret row metadata",
    )));
  }
  let hdr = SecretHeader::decode(&row.ciphertext)
    .map_err(|_| WorkerErr::InvalidState(Box::from("invalid worker secret envelope")))?;
  if hdr.key_ver != row.key_ver {
    return Err(WorkerErr::InvalidState(Box::from(
      "worker secret key_ver mismatch",
    )));
  }
  let scope_key = worker_secret_scope_key(&row.worker_name, &row.secret_key)?;
  let scope = SecretScope::new(row.tenant_id, WORKER_SECRET_TABLE_ID.get(), &scope_key);
  let plain = open_secret_with(scope, &row.ciphertext, |ver| keyring.get(ver))
    .map_err(|_| WorkerErr::InvalidState(Box::from("worker secret decrypt failed")))?;
  if plain.contains(&0) {
    return Err(WorkerErr::InvalidState(Box::from(
      "worker secret payload must not contain nul bytes",
    )));
  }
  let text = str::from_utf8(&plain)
    .map_err(|_| WorkerErr::InvalidState(Box::from("worker secret payload must be utf-8")))?;
  Ok(Zeroizing::new(String::from(text)))
}

#[derive(Clone, PartialEq, Eq)]
struct CipherStamp {
  key_ver: u32,
  updated_ms: u64,
  ciphertext: Box<[u8]>,
}

impl CipherStamp {
  fn from_row(row: &WorkerSecretRow) -> Self {
    Self {
      key_ver: row.key_ver,
      updated_ms: row.updated_ms,
      ciphertext: row.ciphertext.as_slice().into(),
    }
  }
}

struct WorkerSecretMap {
  values: HashMap<Box<str>, Zeroizing<String>>,
  ciphers: HashMap<Box<str>, CipherStamp>,
  stale: bool,
}

impl WorkerSecretMap {
  fn new() -> Self {
    Self {
      values: HashMap::new(),
      ciphers: HashMap::new(),
      stale: false,
    }
  }
}

fn decode_worker_secret_row(kv_key: &[u8], raw: &[u8]) -> WorkerResult<WorkerSecretRow> {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(WORKER_SECRET_SCHEMA.col_li, raw, &[], &mut scratch, aad)
    .map_err(|_| WorkerErr::InvalidState(Box::from("corrupt worker_secret row")))?;
  WorkerSecretRow::decode(&decoded)
    .map_err(|_| WorkerErr::InvalidState(Box::from("corrupt worker_secret columns")))
}

fn is_worker_secret_table(table: TableId) -> bool {
  table == WORKER_SECRET_TABLE_ID || table == sys_table_id::WORKER_SECRET
}

/// Decrypted in-memory secret snapshot for a single `(tenant_id, worker_name)`.
pub struct WorkerSecretSnapshot(WorkerSecretMap);

/// Decoded `worker_secret` CDC delta batch ready to apply synchronously to [`WorkerSecretCache`].
pub struct WorkerSecretCdcBatch {
  deltas: Vec<CdcSecretDelta>,
  next_cursor: CdcCursor,
  has_more: bool,
}

enum CdcSecretDelta {
  Put {
    tenant_id: TenantId,
    worker_name: Box<str>,
    secret_key: Box<str>,
    cipher: CipherStamp,
    plain: Zeroizing<String>,
  },
  Delete {
    tenant_id: TenantId,
    worker_name: Box<str>,
    secret_key: Box<str>,
  },
  BadPut {
    tenant_id: u64,
    worker_name: Box<str>,
    err_msg: &'static str,
  },
  BadTenant {
    tenant_id: u64,
    err_msg: &'static str,
  },
}

fn decode_bad_secret_key(shard: &[u8], handle: &[u8]) -> Option<CdcSecretDelta> {
  let shard_tid = if let Ok(arr) = <[u8; 8]>::try_from(shard) {
    let tid = u64::from_be_bytes(arr);
    (tid != 0).then_some(tid)
  } else {
    None
  };
  let tenant_id = match shard_tid {
    Some(tid) => tid,
    None => {
      let Ok(head) = <[u8; 8]>::try_from(handle.get(..8)?) else {
        return None;
      };
      let tid = ordkey::decode_u64_arr(head);
      if tid == 0 {
        return None;
      }
      tid
    }
  };
  if let Some(after_tid) = handle.get(8..)
    && let Ok((worker_raw, _)) = ordkey::decode_bytes(after_tid)
    && let Ok(worker_name) = String::from_utf8(worker_raw)
    && !worker_name.is_empty()
  {
    return Some(CdcSecretDelta::BadPut {
      tenant_id,
      worker_name: worker_name.into_boxed_str(),
      err_msg: "corrupt worker_secret cdc key",
    });
  }
  Some(CdcSecretDelta::BadTenant {
    tenant_id,
    err_msg: "corrupt worker_secret cdc key",
  })
}

/// Scans and decrypts all `worker_secret` rows for `(tenant_id, worker_name)` without holding
/// any cache borrow across `.await`.
pub async fn fetch_worker_secrets<B: KvStore>(
  kv: &B,
  tenant_id: TenantId,
  worker_name: &str,
  keyring: &WorkerSecretKeyring,
) -> WorkerResult<WorkerSecretSnapshot> {
  let tid = tenant_id.get();
  let shard = tid.to_be_bytes();
  let handle_prefix = WorkerSecretRowKey::worker_prefix(tid, worker_name);
  let prefix = row_key(true, &shard, WORKER_SECRET_TABLE_ID, &handle_prefix)
    .map_err(|_| WorkerErr::InvalidState(Box::from("worker_secret key encoding failed")))?
    .into_vec();
  let end = prefix_upper(&prefix)
    .map_err(|_| WorkerErr::InvalidState(Box::from("worker_secret range overflow")))?;

  let mut rows = Vec::new();
  let mut cursor = prefix;
  while cursor.as_slice() < end.as_slice() {
    let pairs = kv
      .scan(
        &KeyRange::forward(cursor, end.clone(), SECRET_SCAN_PAGE_LIMIT),
        None,
        None,
      )
      .await
      .map_err(|e| WorkerErr::Db(e.to_string().into()))?;
    let Some(last) = pairs.last() else {
      break;
    };
    let next =
      (pairs.len() == SECRET_SCAN_PAGE_LIMIT).then(|| [last.key.as_slice(), &[0]].concat());
    for pair in pairs {
      if matches!(decode_kv_key(&pair.key), Ok(Some(DecodedKey::Row { table, .. })) if is_worker_secret_table(table))
      {
        let row = decode_worker_secret_row(&pair.key, &pair.val)?;
        if row.tenant_id == tid && row.worker_name == worker_name {
          rows.push(row);
        }
      }
    }
    let Some(next_key) = next else {
      break;
    };
    cursor = next_key;
  }

  let mut map = WorkerSecretMap::new();
  for row in &rows {
    let plain = open_worker_secret(keyring, row)?;
    let sk: Box<str> = Box::from(row.secret_key.as_str());
    map.ciphers.insert(sk.clone(), CipherStamp::from_row(row));
    map.values.insert(sk, plain);
  }
  Ok(WorkerSecretSnapshot(map))
}

/// Polls and decrypts one `worker_secret` CDC batch without holding any cache borrow across `.await`.
pub async fn fetch_secret_cdc_batch<C: CdcSource>(
  cdc: &C,
  after: CdcCursor,
  keyring: &WorkerSecretKeyring,
) -> WorkerResult<WorkerSecretCdcBatch> {
  let page = cdc
    .poll_cdc(after, SECRET_CDC_BATCH_LIMIT, None)
    .await
    .map_err(|e| WorkerErr::Db(e.to_string().into()))?;
  let mut deltas = Vec::new();
  for ev in &page.event_li {
    let Ok(Some(DecodedKey::Row {
      table,
      shard,
      handle,
    })) = decode_kv_key(&ev.key)
    else {
      continue;
    };
    if !is_worker_secret_table(table) {
      continue;
    }
    let Ok(key) = WorkerSecretRowKey::decode(handle) else {
      if let Some(delta) = decode_bad_secret_key(shard, handle) {
        deltas.push(delta);
      }
      continue;
    };
    let Some(tid) = TenantId::new(key.tenant_id) else {
      continue;
    };
    match ev.op {
      CdcOp::Put => {
        let Some(raw_val) = ev.val.as_deref() else {
          deltas.push(CdcSecretDelta::BadPut {
            tenant_id: key.tenant_id,
            worker_name: Box::from(key.worker_name.as_str()),
            err_msg: "missing worker_secret cdc value",
          });
          continue;
        };
        let Ok(row) = decode_worker_secret_row(&ev.key, raw_val) else {
          deltas.push(CdcSecretDelta::BadPut {
            tenant_id: key.tenant_id,
            worker_name: Box::from(key.worker_name.as_str()),
            err_msg: "corrupt worker_secret row",
          });
          continue;
        };
        if row.tenant_id != key.tenant_id
          || row.worker_name != key.worker_name
          || row.secret_key != key.secret_key
        {
          deltas.push(CdcSecretDelta::BadPut {
            tenant_id: key.tenant_id,
            worker_name: Box::from(key.worker_name.as_str()),
            err_msg: "worker_secret key metadata mismatch",
          });
          continue;
        }
        match open_worker_secret(keyring, &row) {
          Ok(plain) => deltas.push(CdcSecretDelta::Put {
            tenant_id: tid,
            worker_name: Box::from(key.worker_name.as_str()),
            secret_key: Box::from(key.secret_key.as_str()),
            cipher: CipherStamp::from_row(&row),
            plain,
          }),
          Err(_) => {
            deltas.push(CdcSecretDelta::BadPut {
              tenant_id: key.tenant_id,
              worker_name: Box::from(key.worker_name.as_str()),
              err_msg: "worker secret decrypt failed",
            });
            continue;
          }
        }
      }
      CdcOp::Delete => deltas.push(CdcSecretDelta::Delete {
        tenant_id: tid,
        worker_name: Box::from(key.worker_name.as_str()),
        secret_key: Box::from(key.secret_key.as_str()),
      }),
    }
  }
  Ok(WorkerSecretCdcBatch {
    deltas,
    next_cursor: page.next_cursor,
    has_more: page.has_more,
  })
}

/// Per-core in-memory cache holding decrypted `worker_secret` values with zeroize-on-drop.
#[derive(Default)]
pub struct WorkerSecretCache {
  entries: HashMap<(u64, Box<str>), WorkerSecretMap>,
  quarantined: HashMap<(u64, Box<str>), &'static str>,
  quarantined_tenants: HashMap<u64, &'static str>,
  cdc_cursor: CdcCursor,
}

impl fmt::Debug for WorkerSecretCache {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("WorkerSecretCache")
      .field("worker_cnt", &self.entries.len())
      .field("quarantined_cnt", &self.quarantined.len())
      .field("quarantined_tenant_cnt", &self.quarantined_tenants.len())
      .field("cdc_cursor", &self.cdc_cursor)
      .finish()
  }
}

impl WorkerSecretCache {
  /// Creates an empty secret cache starting at `CdcCursor::ZERO`.
  #[must_use]
  pub fn new() -> Self {
    Self {
      entries: HashMap::new(),
      quarantined: HashMap::new(),
      quarantined_tenants: HashMap::new(),
      cdc_cursor: CdcCursor::ZERO,
    }
  }

  /// Returns `true` when `(tenant_id, worker_name)` is freshly loaded and not marked stale or quarantined.
  #[must_use]
  pub fn is_loaded(&self, tenant_id: TenantId, worker_name: &str) -> bool {
    let key = (tenant_id.get(), Box::from(worker_name));
    !self.quarantined.contains_key(&key)
      && !self.quarantined_tenants.contains_key(&tenant_id.get())
      && self.entries.get(&key).is_some_and(|entry| !entry.stale)
  }

  /// Returns `true` when `(tenant_id, worker_name)` was quarantined by a corrupt or undecryptable CDC secret row.
  #[must_use]
  pub fn is_quarantined(&self, tenant_id: TenantId, worker_name: &str) -> bool {
    let key = (tenant_id.get(), Box::from(worker_name));
    self.quarantined.contains_key(&key)
      || (!self.entries.contains_key(&key)
        && self.quarantined_tenants.contains_key(&tenant_id.get()))
  }

  /// Marks all cached workers stale so the next invocation or refresh revalidates KV ciphertexts.
  pub fn mark_all_stale(&mut self) {
    for entry in self.entries.values_mut() {
      entry.stale = true;
    }
  }

  /// Clears and wipes every cached plaintext secret and quarantine record from memory.
  pub fn clear(&mut self) {
    self.entries.clear();
    self.quarantined.clear();
    self.quarantined_tenants.clear();
  }

  /// Returns the current CDC resume cursor.
  #[must_use]
  pub const fn cdc_cursor(&self) -> CdcCursor {
    self.cdc_cursor
  }

  /// Returns the list of currently cached `(tenant_id, worker_name)` keys.
  #[must_use]
  pub fn loaded_workers(&self) -> Vec<TenantSecretEntry> {
    self
      .entries
      .keys()
      .filter_map(|(tid, name)| TenantId::new(*tid).map(|t| (t, name.clone())))
      .collect()
  }

  /// Synchronously installs a freshly fetched [`WorkerSecretSnapshot`], wiping any replaced
  /// secrets and returning `true` when the encrypted state changed.
  pub fn apply_snapshot(
    &mut self,
    tenant_id: TenantId,
    worker_name: &str,
    snap: WorkerSecretSnapshot,
  ) -> bool {
    let cache_key = (tenant_id.get(), Box::from(worker_name));
    let was_quarantined = self.quarantined.remove(&cache_key).is_some();
    if let Some(prev) = self.entries.get_mut(&cache_key)
      && prev.ciphers == snap.0.ciphers
    {
      prev.stale = false;
      return was_quarantined;
    }
    let has_secrets = !snap.0.values.is_empty();
    let prev = self.entries.insert(cache_key, snap.0);
    match prev {
      Some(old) => was_quarantined || !old.values.is_empty() || has_secrets,
      None => was_quarantined || has_secrets,
    }
  }

  /// Loads or refreshes all secrets for `(tenant_id, worker_name)` from `worker_secret` in KV.
  ///
  /// Returns `true` when the worker's encrypted state changed relative to the previous snapshot
  /// (caller should evict cached isolates so rotated or deleted secrets take effect immediately).
  pub async fn refresh_worker_from_kv<B: KvStore>(
    &mut self,
    kv: &B,
    tenant_id: TenantId,
    worker_name: &str,
    keyring: &WorkerSecretKeyring,
  ) -> WorkerResult<bool> {
    let snap = fetch_worker_secrets(kv, tenant_id, worker_name, keyring).await?;
    Ok(self.apply_snapshot(tenant_id, worker_name, snap))
  }

  /// Applies one decoded [`WorkerSecretCdcBatch`] synchronously, advancing the CDC cursor and
  /// returning `(changed_workers, has_more)`.
  ///
  /// Single-row poison failures (`BadPut`) quarantine only the affected `(tenant_id, worker_name)`,
  /// wipe its cached plaintext, include it in `changed_workers` for isolate eviction, and advance
  /// the CDC cursor so other tenants are never head-of-line blocked.
  pub fn apply_cdc_batch(
    &mut self,
    batch: WorkerSecretCdcBatch,
  ) -> WorkerResult<TenantSecretBatch> {
    let mut changed = Vec::new();
    for delta in batch.deltas {
      match delta {
        CdcSecretDelta::BadPut {
          tenant_id,
          worker_name,
          err_msg,
        } => {
          let cache_key = (tenant_id, worker_name.clone());
          self.entries.remove(&cache_key);
          self.quarantined.insert(cache_key, err_msg);
          if let Some(tid) = TenantId::new(tenant_id) {
            push_unique_worker(&mut changed, tid, &worker_name);
          }
        }
        CdcSecretDelta::BadTenant { tenant_id, err_msg } => {
          self.quarantined_tenants.insert(tenant_id, err_msg);
          let affected: Vec<Box<str>> = self
            .entries
            .keys()
            .filter(|(tid, _)| *tid == tenant_id)
            .map(|(_, name)| name.clone())
            .collect();
          let tid_opt = TenantId::new(tenant_id);
          for name in affected {
            let cache_key = (tenant_id, name.clone());
            self.entries.remove(&cache_key);
            self.quarantined.insert(cache_key, err_msg);
            if let Some(tid) = tid_opt {
              push_unique_worker(&mut changed, tid, &name);
            }
          }
        }
        CdcSecretDelta::Put {
          tenant_id,
          worker_name,
          secret_key,
          cipher,
          plain,
        } => {
          let cache_key = (tenant_id.get(), worker_name.clone());
          if !self.quarantined.contains_key(&cache_key)
            && !self.quarantined_tenants.contains_key(&tenant_id.get())
            && let Some(entry) = self.entries.get_mut(&cache_key)
          {
            entry.values.insert(secret_key.clone(), plain);
            entry.ciphers.insert(secret_key, cipher);
            entry.stale = false;
          }
          push_unique_worker(&mut changed, tenant_id, &worker_name);
        }
        CdcSecretDelta::Delete {
          tenant_id,
          worker_name,
          secret_key,
        } => {
          let cache_key = (tenant_id.get(), worker_name.clone());
          if let Some(entry) = self.entries.get_mut(&cache_key) {
            entry.values.remove(secret_key.as_ref());
            entry.ciphers.remove(secret_key.as_ref());
            entry.stale = false;
          }
          push_unique_worker(&mut changed, tenant_id, &worker_name);
        }
      }
    }
    self.cdc_cursor = batch.next_cursor;
    Ok((changed, batch.has_more))
  }

  /// Consumes bounded `worker_secret` CDC batches, decrypting updates or wiping deletions in memory,
  /// and returns every affected `(tenant_id, worker_name)` so stale isolates can be evicted.
  pub async fn poll_cdc_once<C: CdcSource>(
    &mut self,
    cdc: &C,
    keyring: &WorkerSecretKeyring,
  ) -> WorkerResult<Vec<TenantSecretEntry>> {
    let mut changed = Vec::new();
    for _ in 0..SECRET_CDC_MAX_PAGES {
      let batch = fetch_secret_cdc_batch(cdc, self.cdc_cursor, keyring).await?;
      let (page_changed, has_more) = self.apply_cdc_batch(batch)?;
      for (tid, name) in page_changed {
        push_unique_worker(&mut changed, tid, &name);
      }
      if !has_more {
        break;
      }
    }
    Ok(changed)
  }

  /// Injects decrypted secrets for `bundle.path` into `bundle.env_var_li` (`env.<SECRET>`).
  ///
  /// Fails closed if any plaintext key in `bundle.env_var_li` collides with a stored secret.
  pub fn inject_into_bundle(&self, bundle: &mut WorkerBundle) -> WorkerResult<()> {
    let key = (
      bundle.path.tenant_id.get(),
      Box::from(bundle.path.module.as_ref()),
    );
    if let Some(&err_msg) = self.quarantined.get(&key) {
      return Err(WorkerErr::InvalidState(Box::from(err_msg)));
    }
    let Some(entry) = self.entries.get(&key) else {
      if let Some(&err_msg) = self.quarantined_tenants.get(&bundle.path.tenant_id.get()) {
        return Err(WorkerErr::InvalidState(Box::from(err_msg)));
      }
      return Ok(());
    };
    if entry.values.is_empty() {
      return Ok(());
    }
    for (env_key, _) in &bundle.env_var_li {
      if entry.values.contains_key(env_key.as_ref()) {
        return Err(WorkerErr::Bundle(
          format!("env_var_li collides with worker secret `{env_key}`").into(),
        ));
      }
    }
    let mut sorted: Vec<(&str, &str)> = entry
      .values
      .iter()
      .map(|(k, v)| (k.as_ref(), v.as_str()))
      .collect();
    sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));
    bundle.env_var_li.reserve(sorted.len());
    for (k, v) in sorted {
      bundle.env_var_li.push((Box::from(k), Box::from(v)));
    }
    Ok(())
  }
}

fn push_unique_worker(out: &mut Vec<TenantSecretEntry>, tid: TenantId, worker_name: &str) {
  if !out.iter().any(|(existing_tid, existing_name)| {
    *existing_tid == tid && existing_name.as_ref() == worker_name
  }) {
    out.push((tid, Box::from(worker_name)));
  }
}
