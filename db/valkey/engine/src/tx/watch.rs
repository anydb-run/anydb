//! Per-session optimistic `WATCH` tracking over MVCC key versions and TTL expiry.

use core::mem::{self, size_of};

use anydb_ddl::ValkeyDbHead;
use anydb_spi_kv::{KeyVersion, KvStore, KvTxn, VersionedVal};
use anydb_spi_type::HlcTs;
use anydb_valkey_proto::CmdArg;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  Access, Failure, Result,
  storage::{key, split},
};

/// Default cap on distinct watched keys per session.
pub const DEFAULT_MAX_WATCH_KEYS: usize = 4096;
/// Default cap on total watched-key memory per session (4 MiB).
pub const DEFAULT_MAX_WATCH_BYTES: usize = 4 * 1024 * 1024;

/// Error returned when a session exceeds its watched key count limit.
pub const WATCH_KEY_LIMIT_ERR: Failure = Failure::Command("ERR watch key limit exceeded");
/// Error returned when a session exceeds its watched key memory budget.
pub const WATCH_BYTES_LIMIT_ERR: Failure = Failure::Command("ERR watch memory limit exceeded");

/// Fixed per-entry accounting overhead for hash entry storage.
const ENTRY_OVERHEAD: usize = size_of::<WatchEntry>() + size_of::<Vec<u8>>() + 32;

/// Logical database scope isolating watched keys across tenants and DB slots.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxScope {
  pub org_id: u64,
  pub org_gen: u64,
  pub space: u8,
  pub db_id: u64,
}

impl TxScope {
  /// Extracts the isolation scope from a `ValkeyDbHead`.
  #[inline]
  #[must_use]
  pub const fn from_head(head: ValkeyDbHead) -> Self {
    Self {
      org_id: head.org_id.get(),
      org_gen: head.org_gen,
      space: head.space,
      db_id: head.db_id,
    }
  }
}

/// Parameter bundle keeping `watch_with_params` within the 6-argument ceiling.
pub struct WatchParams<'a, 'b> {
  pub access: &'a Access,
  pub head: ValkeyDbHead,
  pub args: &'a [CmdArg<'b>],
  pub now: u64,
  pub max_keys: usize,
  pub max_bytes: usize,
}

/// Snapshot observed for one key when `WATCH` ran.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WatchSnapshot {
  /// Key had no live value at `WATCH` time (absent or already expired).
  ///
  /// Retains the physical `KeyVersion` if an expired record existed so a later
  /// write (even one that also expires before `EXEC`) is still detected while
  /// GC sweeping the untouched expired row does not cause a false conflict.
  AbsentOrExpired { phys_version: Option<KeyVersion> },
  /// Key existed and was live at `WATCH` time with exact commit version and expiry.
  Live { version: KeyVersion, expiry: u64 },
}

#[derive(Clone, Debug)]
struct WatchEntry {
  phys_key: Vec<u8>,
  snapshot: WatchSnapshot,
}

/// Bounded set of keys watched by one client session.
#[derive(Clone, Debug, Default)]
pub struct WatchSet {
  scope: Option<TxScope>,
  entries: HashMap<Vec<u8>, WatchEntry>,
  bytes: usize,
}

impl WatchSet {
  /// Creates an empty watch set.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      scope: None,
      entries: HashMap::new(),
      bytes: 0,
    }
  }

  /// Number of distinct keys currently watched.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.entries.len()
  }

  /// Whether zero keys are watched.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.entries.is_empty()
  }

  /// Accounted memory bytes currently used by watched keys.
  #[inline]
  #[must_use]
  pub const fn bytes(&self) -> usize {
    self.bytes
  }

  /// Clears all watched keys, releases heap capacity, and resets the bound scope.
  #[inline]
  pub fn clear(&mut self) {
    let _ = mem::take(self);
  }

  /// Appends all watched physical keys into `out`.
  pub fn collect_phys_keys(&self, out: &mut Vec<Vec<u8>>) {
    out.extend(self.entries.values().map(|e| e.phys_key.clone()));
  }

  /// Checks whether every watched key is unchanged at `exec_ts` and `now`.
  ///
  /// Returns `Ok(true)` when all watched keys remain valid, `Ok(false)` on any
  /// concurrent modification, creation, delete+recreate, expiry, or scope change,
  /// and `Err(Failure::Storage)` on KV read/decode failures.
  pub async fn verify_unchanged<K: KvStore>(
    &self,
    store: &K,
    head: ValkeyDbHead,
    exec_ts: HlcTs,
    now: u64,
  ) -> Result<bool> {
    self
      .verify_unchanged_at(store, head, Some(exec_ts), now)
      .await
  }

  /// Checks whether every watched key is unchanged at `read_ts` (`None` = latest) and `now`.
  pub(super) async fn verify_unchanged_at<K: KvStore>(
    &self,
    store: &K,
    head: ValkeyDbHead,
    read_ts: Option<HlcTs>,
    now: u64,
  ) -> Result<bool> {
    if self.entries.is_empty() {
      return Ok(true);
    }
    let scope = TxScope::from_head(head);
    if self.scope != Some(scope) {
      return Ok(false);
    }
    for entry in self.entries.values() {
      let current = store.get_versioned(&entry.phys_key, read_ts, None).await?;
      if !snapshot_matches(entry.snapshot, current.as_ref(), now)? {
        return Ok(false);
      }
    }
    Ok(true)
  }

  /// Records new watched keys from a single consistent MVCC snapshot.
  ///
  /// Pre-validates read permissions and capacity limits across all keys before
  /// mutating the set so errors leave existing watches intact. Keys already
  /// present keep their original baseline snapshot.
  pub async fn watch_with_params<K: KvStore>(
    &mut self,
    store: &K,
    params: &WatchParams<'_, '_>,
  ) -> Result<()> {
    let scope = TxScope::from_head(params.head);
    if !self.entries.is_empty() && self.scope != Some(scope) {
      return Err(Failure::Command("ERR cannot watch keys across databases"));
    }
    // Validate permissions for every requested key before opening a snapshot.
    for arg in params.args {
      params.access.check(arg.as_bytes(), false)?;
    }
    type PendingWatch = (Vec<u8>, Vec<u8>, usize);
    let mut pending: Vec<PendingWatch> = Vec::new();
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(params.args.len());
    let mut next_bytes = self.bytes;
    for arg in params.args {
      let raw = arg.as_bytes();
      if self.entries.contains_key(raw) || !seen.insert(raw) {
        continue;
      }
      if self
        .entries
        .len()
        .checked_add(pending.len())
        .is_none_or(|n| n >= params.max_keys)
      {
        return Err(WATCH_KEY_LIMIT_ERR);
      }
      let phys_key = key(params.head, raw);
      let entry_bytes = ENTRY_OVERHEAD
        .checked_add(raw.len())
        .and_then(|n| n.checked_add(phys_key.len()))
        .ok_or(WATCH_BYTES_LIMIT_ERR)?;
      next_bytes = next_bytes
        .checked_add(entry_bytes)
        .ok_or(WATCH_BYTES_LIMIT_ERR)?;
      if next_bytes > params.max_bytes {
        return Err(WATCH_BYTES_LIMIT_ERR);
      }
      pending.push((raw.to_vec(), phys_key, entry_bytes));
    }
    if pending.is_empty() {
      if self.scope.is_none() {
        self.scope = Some(scope);
      }
      return Ok(());
    }
    let snap = store.begin(None).await?;
    let snap_ts = snap.start_ts();
    let mut loaded = Vec::with_capacity(pending.len());
    let read_res: Result<()> = async {
      for (raw, phys_key, entry_bytes) in pending {
        let current = store.get_versioned(&phys_key, Some(snap_ts), None).await?;
        let snapshot = capture_snapshot(current.as_ref(), params.now)?;
        loaded.push((raw, phys_key, snapshot, entry_bytes));
      }
      Ok(())
    }
    .await;
    let rollback_res = snap.rollback().await;
    read_res?;
    rollback_res?;
    self.scope = Some(scope);
    for (raw, phys_key, snapshot, entry_bytes) in loaded {
      self.entries.insert(raw, WatchEntry { phys_key, snapshot });
      self.bytes = self.bytes.saturating_add(entry_bytes);
    }
    Ok(())
  }
}

fn capture_snapshot(current: Option<&VersionedVal>, now: u64) -> Result<WatchSnapshot> {
  let Some(ver_val) = current else {
    return Ok(WatchSnapshot::AbsentOrExpired { phys_version: None });
  };
  let (expiry, ..) = split(&ver_val.val)?;
  if expiry != 0 && expiry <= now {
    Ok(WatchSnapshot::AbsentOrExpired {
      phys_version: Some(ver_val.version),
    })
  } else {
    Ok(WatchSnapshot::Live {
      version: ver_val.version,
      expiry,
    })
  }
}

fn snapshot_matches(
  baseline: WatchSnapshot,
  current: Option<&VersionedVal>,
  now: u64,
) -> Result<bool> {
  match (baseline, current) {
    (WatchSnapshot::AbsentOrExpired { .. }, None) => Ok(true),
    (WatchSnapshot::AbsentOrExpired { phys_version }, Some(ver_val)) => {
      let (expiry, ..) = split(&ver_val.val)?;
      if expiry != 0 && expiry <= now {
        // Untouched expired row matches; a newer write that also expired conflicts.
        Ok(phys_version == Some(ver_val.version))
      } else {
        Ok(false)
      }
    }
    (WatchSnapshot::Live { .. }, None) => Ok(false),
    (
      WatchSnapshot::Live {
        version: old_ver,
        expiry: old_exp,
      },
      Some(ver_val),
    ) => {
      if ver_val.version != old_ver {
        return Ok(false);
      }
      let (expiry, ..) = split(&ver_val.val)?;
      if expiry != old_exp {
        return Ok(false);
      }
      Ok(expiry == 0 || expiry > now)
    }
  }
}
