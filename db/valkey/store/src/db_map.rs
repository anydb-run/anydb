//! Per-core cache of the sparse logical-to-physical database map.
//!
//! A missing `SYS_VALKEY_DB_MAP` row means the tenant never rotated the logical
//! database, so the identity mapping with epoch zero applies. A row that does
//! not decode as the fixed `(phys_db_id, db_epoch)` record is corrupt and fails
//! instead of silently reverting to identity. A write command on a non-zero
//! logical database records the identity row once, so `FLUSHALL` can discover
//! every database that ever received data without scanning the user keyspace.
//! Every map write is published through CDC, and each peer drops the cached
//! entry and the engines bound to it on the matching change.

use core::{cell::Cell, slice};
use std::time::Instant;

use anydb_base::{BoundedLru, Error as BaseError, TenantId, TimeoutBudget, cas_backoff_wait};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, TiKvTxn, TxnCfg};

use crate::{
  DbMapEntry, Error, Result, ValkeyKeyspace,
  system_key::{db_dir_decode, db_dir_encode, db_dir_key, db_map_encode, db_map_key},
};

/// Attempts of one identity map row write before reporting a conflict.
const DB_MAP_RECORD_RETRY: u32 = 8;
/// Entries one core keeps of each database-map cache.
///
/// A tenant with millions of logical databases must not grow one core's cache
/// without bound, so the cache evicts the least recently used binding. An
/// evicted binding is re-read from `SYS_VALKEY_DB_MAP` on demand, so eviction
/// never changes a resolved mapping.
const DB_MAP_CACHE_CAP: usize = 4_096;

/// Expected persistent map binding of one write transaction.
///
/// A user write stages a shared lock on the named `SYS_VALKEY_DB_MAP` row, so a
/// concurrent rotation conflicts at prewrite instead of committing into a
/// physical range that is already unreachable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbFence {
  /// Logical database the row belongs to.
  pub logical_db_id: u64,
  /// Binding this engine expects the row to carry.
  pub entry: DbMapEntry,
}

/// Tenant plus logical database identifier of one cached map entry.
type DbMapId = (TenantId, u64);

/// Per-core cache of resolved database map entries.
pub struct DbMapCache {
  entry: BoundedLru<DbMapId, DbMapEntry>,
  recorded: BoundedLru<DbMapId, ()>,
  /// Monotonic invalidation generation of this core.
  ///
  /// A resolution captures this value before its first await and only writes
  /// its result back when the generation is unchanged, so a CDC-driven
  /// invalidation that raced an in-flight lookup can never be overwritten by
  /// the stale snapshot that lookup read.
  invalidation_gen: Cell<u64>,
}

impl Default for DbMapCache {
  fn default() -> Self {
    Self::new()
  }
}

impl DbMapCache {
  /// Builds an empty cache.
  #[must_use]
  pub fn new() -> Self {
    Self {
      entry: BoundedLru::with_const_cap::<DB_MAP_CACHE_CAP>(),
      recorded: BoundedLru::with_const_cap::<DB_MAP_CACHE_CAP>(),
      invalidation_gen: Cell::new(0),
    }
  }

  /// Cached entry of one logical database.
  #[inline]
  #[must_use]
  pub fn get(&self, tenant_id: TenantId, logical_db_id: u64) -> Option<DbMapEntry> {
    self.entry.get(&(tenant_id, logical_db_id))
  }

  /// Drops one cached entry after a peer or local rotation.
  pub fn remove(&self, tenant_id: TenantId, logical_db_id: u64) {
    self
      .invalidation_gen
      .set(self.invalidation_gen.get().wrapping_add(1));
    let key = (tenant_id, logical_db_id);
    let _ = self.entry.remove(&key);
    let _ = self.recorded.remove(&key);
  }

  /// Drops every cached entry and recorded marker in place.
  ///
  /// A CDC reconnect may have skipped rotation rows, so the whole per-core
  /// cache is discarded. Clearing through `&self` keeps the cache object in
  /// place across an await, so a concurrent resolution can never write a stale
  /// snapshot back over a newer invalidation.
  pub fn clear(&self) {
    self
      .invalidation_gen
      .set(self.invalidation_gen.get().wrapping_add(1));
    self.entry.clear();
    self.recorded.clear();
  }

  /// Drops every cached entry of one tenant after `FLUSHALL`.
  pub fn remove_tenant(&self, tenant_id: TenantId) {
    self
      .invalidation_gen
      .set(self.invalidation_gen.get().wrapping_add(1));
    let _ = self
      .entry
      .remove_where(|(tenant, _), _| *tenant == tenant_id);
    let _ = self
      .recorded
      .remove_where(|(tenant, _), _| *tenant == tenant_id);
  }

  /// Resolves one logical database, optionally recording the identity row.
  ///
  /// `record` is set by a write command of a non-zero database. The identity
  /// row makes the database discoverable by `FLUSHALL`; read-only access keeps
  /// an empty database at zero cost.
  pub async fn resolve<B: KvClient + 'static>(
    &self,
    client: &B,
    keyspace: &ValkeyKeyspace,
    tenant_id: TenantId,
    logical_db_id: u64,
    record: bool,
  ) -> Result<DbMapEntry> {
    let cache_key = (tenant_id, logical_db_id);
    let generation = self.invalidation_gen.get();
    if let Some(cached) = self.get(tenant_id, logical_db_id) {
      // A read may have primed the cache before the first write; the identity
      // row still has to be durable for `FLUSHALL` discovery. Re-reading under
      // the write transaction observes a rotation another node committed while
      // this cache was stale, so the identity row never resurrects old data.
      if !record || logical_db_id == 0 || self.recorded.contains(&cache_key) {
        return Ok(cached);
      }
      let key = db_map_key(tenant_id, logical_db_id);
      let fresh = self
        .record_identity(client, tenant_id, logical_db_id, &key)
        .await?;
      self.publish(cache_key, fresh, generation, true);
      return Ok(fresh);
    }
    keyspace.validate_tenant(tenant_id)?;
    let key = db_map_key(tenant_id, logical_db_id);
    keyspace.guard_db_map_key(tenant_id, &key)?;
    let ts = client.tso().await?;
    let raw = client
      .get(GetReq {
        key_li: vec![key.clone()],
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?
      .pop()
      .flatten();
    let mut entry = crate::db_map_decode(logical_db_id, raw.as_deref())?;
    if raw.is_none() && record && logical_db_id != 0 {
      entry = self
        .record_identity(client, tenant_id, logical_db_id, &key)
        .await?;
      self.publish(cache_key, entry, generation, true);
    } else {
      self.publish(cache_key, entry, generation, false);
    }
    Ok(entry)
  }

  /// Publishes one resolved entry unless an invalidation raced the lookup.
  ///
  /// The generation check keeps a lookup that started before a rotation from
  /// resurrecting the retired binding. An existing entry with a newer epoch
  /// also wins, so a slower lookup never moves a cache backwards.
  fn publish(&self, cache_key: DbMapId, entry: DbMapEntry, generation: u64, recorded: bool) {
    if self.invalidation_gen.get() != generation {
      return;
    }
    let stale = self
      .entry
      .get(&cache_key)
      .is_some_and(|current| current.db_epoch > entry.db_epoch);
    if stale {
      return;
    }
    let _ = self.entry.insert(cache_key, entry);
    if recorded || entry.db_epoch != 0 {
      let _ = self.recorded.insert(cache_key, ());
    }
  }

  /// Records the identity row of one logical database, or returns the row a
  /// concurrent rotation already installed.
  async fn record_identity<B: KvClient + 'static>(
    &self,
    client: &B,
    tenant_id: TenantId,
    logical_db_id: u64,
    key: &[u8],
  ) -> Result<DbMapEntry> {
    let identity = DbMapEntry::identity(logical_db_id);
    let value = db_map_encode(identity);
    let dir_key = db_dir_key(tenant_id);
    let key_li = [key.to_vec()];
    for attempt in 0..DB_MAP_RECORD_RETRY {
      let mut txn =
        TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty()).await?;
      let raw = txn.batch_get(&key_li).await?.pop().flatten();
      if let Some(raw) = raw {
        // A peer rotated the database between the cache miss and this write;
        // its row wins and must never be replaced by an identity mapping.
        return crate::db_map_decode(logical_db_id, Some(&raw));
      }
      // The directory epoch is read and incremented in the same transaction as
      // the first identity row, so a concurrent `FLUSHALL` conflicts with the
      // registration instead of missing the new database.
      let dir_raw = txn
        .batch_get(slice::from_ref(&dir_key))
        .await?
        .pop()
        .flatten();
      let next_epoch = db_dir_decode(dir_raw.as_deref())?.saturating_add(1);
      txn
        .record_mutation_li(
          vec![
            MutationEntry::put(key, &value),
            MutationEntry::put(&dir_key, &db_dir_encode(next_epoch)),
          ],
          key,
        )
        .map_err(Error::from)?;
      match txn.commit().await {
        Ok(_) => return Ok(identity),
        Err(err) if err.is_retryable() && attempt + 1 < DB_MAP_RECORD_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
        }
        Err(err) => return Err(Error::from(err)),
      }
    }
    Err(Error::Base(BaseError::Conflict))
  }
}
