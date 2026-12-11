//! Database rotation, tenant-wide flush and keyspace statistics.

use anydb_base::{TimeoutBudget, cas_backoff_wait};
use anydb_kv::{KvClient, KvError, MutationEntry, TiKvTxn};

use crate::{
  DbMapEntry, Error, Result, ValkeyStore, db_map_decode, db_map_encode, db_map_key,
  db_map_tenant_range, decode_meta,
  hash_meta::hash_all_expired,
  key::{SYS_VALKEY_DB_MAP, meta_db_end, meta_db_prefix},
  phys_db::PhysDb,
  store::{View, is_expired},
  system_key::{DB_MAP_VALUE_LEN, parse_db_map_key},
};

/// Rows read per page while computing the keyspace statistics.
const KEY_STAT_PAGE: u32 = 4_096;

/// Old and new physical database of one completed rotation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbRotation {
  /// Physical database that was replaced.
  pub old: PhysDb,
  /// Physical database now backing the logical one.
  pub new: PhysDb,
}

/// Live key, TTL key and average TTL counters of one physical database.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DbKeyStat {
  /// Number of live containers.
  pub key_cnt: u64,
  /// Number of live containers carrying a TTL.
  pub expire_cnt: u64,
  /// Average remaining TTL of the keys carrying one, in milliseconds.
  pub avg_ttl_ms: u64,
}

/// Maximum map rows read by one page while collecting a tenant rotation.
const DB_MAP_SCAN_PAGE: u32 = 256;

/// Outcome of one map rotation commit, keeping conflicts retryable.
pub(crate) enum RotationCommit {
  /// The transaction committed.
  Done,
  /// A concurrent writer won; the whole rotation may be retried.
  Retry,
  /// The transaction failed and must be reported.
  Fatal(Error),
}

impl From<Error> for RotationCommit {
  fn from(err: Error) -> Self {
    Self::Fatal(err)
  }
}

/// Classifies one transaction failure as retryable or fatal.
fn rotation_kv_commit(err: KvError) -> RotationCommit {
  if err.is_retryable() {
    RotationCommit::Retry
  } else {
    RotationCommit::Fatal(Error::from(err))
  }
}

/// Attempts of one database-map CAS rotation before reporting a conflict.
const DB_MAP_CAS_RETRY: u32 = 8;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `FLUSHDB`: rotates the database onto a fresh physical identifier.
  ///
  /// One `SYS_VALKEY_DB_MAP` write plus one whole-database GC task replace the
  /// former page-by-page scan, so a database with billions of keys flushes in
  /// constant time. The old `[v{tid}{space}{old_phys}, ...)` interval is
  /// reclaimed by the background `UnsafeDestroyRange` pass. The engine keeps
  /// reading and writing the new physical database immediately, while every
  /// other core and node observes the new map row through CDC.
  pub async fn flush_db(&self) -> Result<()> {
    self.rotate_db().await.map(|_| ())
  }

  /// `FLUSHDB SYNC`: rotates and waits for the old range to be destroyed.
  pub async fn flush_db_sync(&self) -> Result<()> {
    let rotation = self.rotate_db().await?;
    self.destroy_phys_now(rotation.old).await
  }

  /// `FLUSHALL`: rotates every registered database in one transaction.
  ///
  /// The tenant directory is read inside the rotation transaction, so a new
  /// database registered concurrently forces a CAS retry instead of being
  /// skipped. Every old physical range is queued for one whole-database GC.
  pub async fn flush_all_db(&self) -> Result<Vec<DbRotation>> {
    let mut rotation_li = Vec::new();
    let begin = db_map_tenant_range(self.tenant_id).0;
    for attempt in 0..DB_MAP_CAS_RETRY {
      rotation_li.clear();
      let txn = self.begin_txn().await?;
      let mut row_li = self.scan_db_map(&txn, &begin).await?;
      // The bound database may never have recorded an identity row (database
      // zero never does), but `FLUSHALL` still has to rotate it.
      if !row_li
        .iter()
        .any(|(logical, _)| *logical == self.db_id.get())
      {
        row_li.push((self.db_id.get(), DbMapEntry::identity(self.db_id.get())));
      }
      let mut mutation_li = Vec::with_capacity(row_li.len().saturating_mul(2));
      for (logical_db_id, entry) in &row_li {
        let new_phys = self.fresh_rotation_phys(entry.phys).await?;
        let next = DbMapEntry {
          phys: new_phys,
          db_epoch: entry.db_epoch.saturating_add(1),
        };
        let map_key = db_map_key(self.tenant_id, *logical_db_id);
        mutation_li.push(MutationEntry::put(&map_key, &db_map_encode(next)));
        self.push_gc_task_db(entry.phys, 0, self.gc_enqueued_ms(), &mut mutation_li)?;
        rotation_li.push(DbRotation {
          old: entry.phys,
          new: new_phys,
        });
      }
      if mutation_li.is_empty() {
        return Ok(rotation_li);
      }
      match self.commit_rotation(txn, mutation_li).await {
        RotationCommit::Done => {
          self.apply_rotation(&row_li, &rotation_li);
          return Ok(rotation_li);
        }
        RotationCommit::Retry if attempt + 1 < DB_MAP_CAS_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
        }
        RotationCommit::Retry => return Err(Error::DbEpochMismatch),
        RotationCommit::Fatal(err) => return Err(err),
      }
    }
    Err(Error::DbEpochMismatch)
  }

  /// `FLUSHALL SYNC`: rotates every registered database and destroys the old
  /// ranges before returning.
  pub async fn flush_all_db_sync(&self) -> Result<Vec<DbRotation>> {
    let rotation_li = self.flush_all_db().await?;
    for rotation in &rotation_li {
      self.destroy_phys_now(rotation.old).await?;
    }
    Ok(rotation_li)
  }

  /// Live key, TTL key and average TTL counters of the bound physical database.
  ///
  /// `INFO keyspace` reports real counters, so an empty or freshly rotated
  /// database answers zero instead of a stale tracked value. Expired rows are
  /// skipped exactly like `DBSIZE`.
  pub async fn db_key_stat(&self) -> Result<DbKeyStat> {
    let view = self.snapshot_view().await?;
    let now = self.now_ms(&view);
    let end = meta_db_end(self.tenant_id, self.phys_db.get());
    let mut begin = meta_db_prefix(self.tenant_id, self.phys_db.get());
    let mut stat = DbKeyStat::default();
    let mut ttl_sum = 0_u128;
    loop {
      let pair_li = self.view_scan(&view, &begin, &end, KEY_STAT_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (meta_key, raw) in pair_li {
        begin = meta_key;
        begin.push(0);
        let meta = decode_meta(&raw)?;
        if is_expired(&meta, now) || hash_all_expired(&meta, now)? {
          continue;
        }
        stat.key_cnt = stat.key_cnt.saturating_add(1);
        if meta.expire_at_ms != 0 {
          stat.expire_cnt = stat.expire_cnt.saturating_add(1);
          ttl_sum = ttl_sum.saturating_add(u128::from(meta.expire_at_ms.saturating_sub(now)));
        }
      }
      if page_len < KEY_STAT_PAGE as usize {
        break;
      }
    }
    if stat.expire_cnt != 0 {
      stat.avg_ttl_ms = u64::try_from(ttl_sum / u128::from(stat.expire_cnt)).unwrap_or(u64::MAX);
    }
    Ok(stat)
  }

  /// Rotates one logical database with a bounded CAS retry loop.
  async fn rotate_db(&self) -> Result<DbRotation> {
    let logical_db_id = self.db_id.get();
    let map_key = db_map_key(self.tenant_id, logical_db_id);
    self.keyspace.guard_db_map_key(self.tenant_id, &map_key)?;
    for attempt in 0..DB_MAP_CAS_RETRY {
      let txn = self.begin_txn().await?;
      let view = View::Txn(&txn);
      let raw = self
        .view_get_raw(&view, vec![map_key.clone()])
        .await?
        .pop()
        .flatten();
      let entry = db_map_decode(logical_db_id, raw.as_deref())?;
      let new_phys = self.fresh_rotation_phys(entry.phys).await?;
      let next = DbMapEntry {
        phys: new_phys,
        db_epoch: entry.db_epoch.saturating_add(1),
      };
      let mut mutation_li = Vec::with_capacity(2);
      mutation_li.push(MutationEntry::put(&map_key, &db_map_encode(next)));
      self.push_gc_task_db(entry.phys, 0, self.gc_enqueued_ms(), &mut mutation_li)?;
      match self.commit_rotation(txn, mutation_li).await {
        RotationCommit::Done => {
          self.phys_db.set(new_phys);
          self.db_epoch.set(next.db_epoch);
          return Ok(DbRotation {
            old: entry.phys,
            new: new_phys,
          });
        }
        RotationCommit::Retry if attempt + 1 < DB_MAP_CAS_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
        }
        RotationCommit::Retry => return Err(Error::DbEpochMismatch),
        RotationCommit::Fatal(err) => return Err(err),
      }
    }
    Err(Error::DbEpochMismatch)
  }

  /// Allocates one rotation identifier that differs from `old`.
  async fn fresh_rotation_phys(&self, old: PhysDb) -> Result<PhysDb> {
    let mut new_phys = PhysDb::rotation(self.backend.tso().await?);
    if new_phys == old {
      new_phys = PhysDb::rotation(self.backend.tso().await?);
    }
    Ok(new_phys)
  }

  /// Scans every registered map row of one tenant through an open transaction.
  async fn scan_db_map(&self, txn: &TiKvTxn<B>, begin: &[u8]) -> Result<Vec<(u64, DbMapEntry)>> {
    let end = db_map_tenant_range(self.tenant_id).1;
    self
      .keyspace
      .guard_system_range(self.tenant_id, SYS_VALKEY_DB_MAP, begin, &end)?;
    let mut cursor = begin.to_vec();
    let mut out = Vec::new();
    loop {
      let pair_li = txn.scan(&cursor, &end, DB_MAP_SCAN_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (key, raw) in pair_li {
        let (tenant_id, logical_db_id) = parse_db_map_key(&key).ok_or(Error::CorruptMeta)?;
        if tenant_id != self.tenant_id || raw.len() != DB_MAP_VALUE_LEN {
          return Err(Error::CorruptMeta);
        }
        out.push((logical_db_id, db_map_decode(logical_db_id, Some(&raw))?));
        cursor = key;
        cursor.push(0);
      }
      if page_len < DB_MAP_SCAN_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Commits one map rotation, keeping retryable conflicts distinguishable.
  pub(crate) async fn commit_rotation(
    &self,
    mut txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
  ) -> RotationCommit {
    if let Err(err) = self.validate_mutation_li(&mutation_li) {
      return RotationCommit::Fatal(err);
    }
    let Some(primary) = mutation_li.first().map(|entry| entry.key.clone()) else {
      return RotationCommit::Fatal(Error::CorruptMeta);
    };
    if let Err(err) = txn.record_mutation_li(mutation_li, &primary) {
      return rotation_kv_commit(err);
    }
    match txn.commit().await {
      Ok(_) => RotationCommit::Done,
      Err(err) => rotation_kv_commit(err),
    }
  }

  /// Refreshes the bound engine after a successful `FLUSHALL`.
  fn apply_rotation(&self, row_li: &[(u64, DbMapEntry)], rotation_li: &[DbRotation]) {
    for ((logical_db_id, entry), rotation) in row_li.iter().zip(rotation_li) {
      if *logical_db_id == self.db_id.get() {
        self.phys_db.set(rotation.new);
        self.db_epoch.set(entry.db_epoch.saturating_add(1));
      }
    }
  }
}
