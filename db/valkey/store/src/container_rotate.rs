//! Database rotation, org-wide flush and keyspace statistics.

use core::slice;

use anydb_base::{DatabaseId, TimeoutBudget, cas_backoff_wait, cpu};
use anydb_kv::{GcPd, KvClient, KvError, MutationEntry, TiKvTxn};

use crate::{
  DbMapEntry, Error, Result, ValkeyStore, db_dir_decode, db_dir_encode, db_dir_key, db_map_decode,
  db_map_encode, db_map_key, db_map_org_range, decode_meta,
  gc_permit::{GcPermit, GcPermitCtx, UnattachedGcPd},
  gc_stamp::ensure_sync_stamp_finalised,
  hash_meta::hash_all_expired,
  key::{SYS_VALKEY_DB_MAP, meta_db_end, meta_db_prefix},
  phys_db::PhysDb,
  store::{View, is_expired},
  system_key::{DB_MAP_VALUE_LEN, parse_db_map_key},
  write_commit::record_write_commit,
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
  /// Complete TSO the whole-database GC task of `old` was enqueued with.
  ///
  /// The stamp is captured once per rotation attempt and names both the
  /// queued task and its lease window, so a `SYNC` flush that destroys the
  /// range early deletes exactly the task the rotation recorded.
  pub enqueued_ts: u64,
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
  /// Encoded bytes of the live metadata rows, including their physical keys.
  pub used_memory: u64,
}

/// Maximum map rows read by one page while collecting an org rotation.
const DB_MAP_SCAN_PAGE: u32 = 256;

/// Outcome of one map rotation commit, keeping conflicts retryable.
pub(crate) enum RotationCommit {
  /// The transaction committed, carrying the durable GC stamp TSO when finalised.
  Done(Option<u64>),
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

  /// `FLUSHDB SYNC`: rotates and destroys the old range when permitted by the
  /// standalone unattached permission check.
  pub async fn flush_db_sync(&self) -> Result<()> {
    self
      .flush_db_sync_with_pd(&GcPermitCtx::<UnattachedGcPd>::unattached())
      .await
  }

  /// `FLUSHDB SYNC` gated by the unified synchronous/asynchronous permission check.
  pub async fn flush_db_sync_with_pd<P: GcPd>(&self, ctx: &GcPermitCtx<'_, P>) -> Result<()> {
    let rotation = self.rotate_db().await?;
    let enqueued_ts = rotation.enqueued_ts;
    if self
      .destroy_rotated_with_permit(rotation.old, enqueued_ts, ctx)
      .await?
    {
      self
        .delete_rotation_task_li(&[(rotation.old, enqueued_ts)])
        .await?;
    }
    Ok(())
  }

  /// `FLUSHALL`: rotates every registered database in one transaction.
  ///
  /// The org directory is read inside the rotation transaction, so a new
  /// database registered concurrently forces a CAS retry instead of being
  /// skipped. Both logical database zero and the bound database are always
  /// rotated, because database zero never records an identity row. Every old
  /// physical range is queued for one whole-database GC.
  pub async fn flush_all_db(&self) -> Result<Vec<DbRotation>> {
    let mut rotation_li = Vec::new();
    let begin = db_map_org_range(self.org_id).0;
    for attempt in 0..DB_MAP_CAS_RETRY {
      rotation_li.clear();
      let txn = self.begin_txn().await?;
      let mut row_li = self.scan_db_map(&txn, &begin).await?;
      // Database zero never records an identity row, and the bound database
      // may still be empty, but `FLUSHALL` has to rotate both.
      for logical_db_id in [0, self.db_id.get()] {
        if !row_li.iter().any(|(logical, _)| *logical == logical_db_id) {
          row_li.push((logical_db_id, DbMapEntry::identity(logical_db_id)));
        }
      }
      let mut mutation_li = Vec::with_capacity(row_li.len().saturating_mul(2).saturating_add(1));
      // One stamp for every task of this attempt: the engine observed the
      // transaction start right before staging, so each whole-database task
      // shares one lease window and `SYNC` callers can delete them by name.
      let enqueued_ts = self.gc_enqueue_ts();
      let org_gen = self.phys_db.get().org_gen();
      for (logical_db_id, entry) in &row_li {
        let old_phys = entry.phys.with_gen(org_gen);
        let new_phys = self.fresh_rotation_phys(old_phys).await?.with_gen(org_gen);
        let next = DbMapEntry {
          phys: new_phys,
          db_epoch: entry.db_epoch.saturating_add(1),
        };
        let map_key = db_map_key(self.org_id, *logical_db_id);
        mutation_li.push(MutationEntry::put(&map_key, &db_map_encode(next)));
        self.push_gc_task_db(old_phys, 0, enqueued_ts, &mut mutation_li)?;
        rotation_li.push(DbRotation {
          old: old_phys,
          new: new_phys,
          enqueued_ts,
        });
      }
      // Reading and incrementing the org directory epoch makes a concurrent
      // first registration of a non-zero database conflict with this rotation.
      let dir_key = db_dir_key(self.org_id);
      self.keyspace.guard_system_key(self.org_id, &dir_key)?;
      let dir_raw = txn
        .batch_get(slice::from_ref(&dir_key))
        .await?
        .pop()
        .flatten();
      let dir_epoch = db_dir_decode(dir_raw.as_deref())?.saturating_add(1);
      mutation_li.push(MutationEntry::put(&dir_key, &db_dir_encode(dir_epoch)));
      let rotated_db_li: Vec<DatabaseId> = row_li
        .iter()
        .map(|(logical_db_id, _)| DatabaseId::new(*logical_db_id))
        .collect();
      match self.commit_rotation(txn, mutation_li, &rotated_db_li).await {
        RotationCommit::Done(final_ts) => {
          if let Some(commit_ts) = final_ts {
            for rotation in &mut rotation_li {
              rotation.enqueued_ts = commit_ts;
            }
          }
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

  /// `FLUSHALL SYNC`: rotates every registered database and destroys every old
  /// range that passes the standalone unattached permission check.
  pub async fn flush_all_db_sync(&self) -> Result<Vec<DbRotation>> {
    self
      .flush_all_db_sync_with_pd(&GcPermitCtx::<UnattachedGcPd>::unattached())
      .await
  }

  /// `FLUSHALL SYNC` gated by the unified synchronous/asynchronous permission check.
  pub async fn flush_all_db_sync_with_pd<P: GcPd>(
    &self,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<Vec<DbRotation>> {
    let rotation_li = self.flush_all_db().await?;
    let mut retired_li = Vec::with_capacity(rotation_li.len());
    for rotation in &rotation_li {
      if self
        .destroy_rotated_with_permit(rotation.old, rotation.enqueued_ts, ctx)
        .await?
      {
        retired_li.push((rotation.old, rotation.enqueued_ts));
      }
    }
    self.delete_rotation_task_li(&retired_li).await?;
    Ok(rotation_li)
  }

  /// Destroys one retired range when its commit bound is persisted and the
  /// unified permission check allows it; otherwise keeps the task queued.
  async fn destroy_rotated_with_permit<P: GcPd>(
    &self,
    old: PhysDb,
    enqueued_ts: u64,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<bool> {
    let Some(drop_ts) = ensure_sync_stamp_finalised(self, old, enqueued_ts).await? else {
      return Ok(false);
    };
    if !self.gc_ready(drop_ts) {
      return Ok(false);
    }
    match self.destroy_phys_now_with_permit(old, drop_ts, ctx).await {
      Ok(GcPermit::Allow) => Ok(true),
      Ok(GcPermit::Deny(_)) | Err(Error::GcSafePoint) => Ok(false),
      Err(err) => Err(err),
    }
  }

  /// Live key, TTL key and average TTL counters of the bound physical database.
  ///
  /// `INFO keyspace` reports real counters, so an empty or freshly rotated
  /// database answers zero instead of a stale tracked value. Expired rows are
  /// skipped exactly like `DBSIZE`.
  pub async fn db_key_stat(&self) -> Result<DbKeyStat> {
    let view = self.snapshot_view().await?;
    let now = self.now_ms(&view);
    let end = meta_db_end(self.org_id, self.phys_db.get());
    let mut begin = meta_db_prefix(self.org_id, self.phys_db.get());
    let mut stat = DbKeyStat::default();
    let mut ttl_sum = 0_u128;
    loop {
      let pair_li = self.view_scan(&view, &begin, &end, KEY_STAT_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (meta_key, raw) in pair_li {
        let row_byte = meta_key.len().saturating_add(raw.len());
        begin = meta_key;
        begin.push(0);
        let meta = decode_meta(&raw)?;
        if is_expired(&meta, now) || hash_all_expired(&meta, now)? {
          continue;
        }
        stat.key_cnt = stat.key_cnt.saturating_add(1);
        stat.used_memory = stat
          .used_memory
          .saturating_add(u64::try_from(row_byte).unwrap_or(u64::MAX));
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
    let map_key = db_map_key(self.org_id, logical_db_id);
    self.keyspace.guard_db_map_key(self.org_id, &map_key)?;
    for attempt in 0..DB_MAP_CAS_RETRY {
      let txn = self.begin_txn().await?;
      let view = View::Txn(&txn);
      let raw = self
        .view_get_raw(&view, vec![map_key.clone()])
        .await?
        .pop()
        .flatten();
      let org_gen = self.phys_db.get().org_gen();
      let entry = db_map_decode(logical_db_id, raw.as_deref())?;
      let old_phys = entry.phys.with_gen(org_gen);
      let new_phys = self.fresh_rotation_phys(old_phys).await?.with_gen(org_gen);
      let next = DbMapEntry {
        phys: new_phys,
        db_epoch: entry.db_epoch.saturating_add(1),
      };
      let mut mutation_li = Vec::with_capacity(2);
      mutation_li.push(MutationEntry::put(&map_key, &db_map_encode(next)));
      let enqueued_ts = self.gc_enqueue_ts();
      self.push_gc_task_db(old_phys, 0, enqueued_ts, &mut mutation_li)?;
      match self.commit_rotation(txn, mutation_li, &[self.db_id]).await {
        RotationCommit::Done(final_ts) => {
          self.phys_db.set(new_phys);
          self.db_epoch.set(next.db_epoch);
          return Ok(DbRotation {
            old: old_phys,
            new: new_phys,
            enqueued_ts: final_ts.unwrap_or(enqueued_ts),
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

  /// Scans every registered map row of one org through an open transaction.
  async fn scan_db_map(&self, txn: &TiKvTxn<B>, begin: &[u8]) -> Result<Vec<(u64, DbMapEntry)>> {
    let end = db_map_org_range(self.org_id).1;
    self
      .keyspace
      .guard_system_range(self.org_id, SYS_VALKEY_DB_MAP, begin, &end)?;
    let mut cursor = begin.to_vec();
    let mut out = Vec::new();
    loop {
      cpu::checkpoint()?;
      let pair_li = txn.scan(&cursor, &end, DB_MAP_SCAN_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (key, raw) in pair_li {
        let (org_id, logical_db_id) = parse_db_map_key(&key).ok_or(Error::CorruptMeta)?;
        if org_id != self.org_id || raw.len() != DB_MAP_VALUE_LEN {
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
    mut mutation_li: Vec<MutationEntry>,
    write_db_li: &[DatabaseId],
  ) -> RotationCommit {
    if let Err(err) = self.validate_mutation_li(&mutation_li) {
      return RotationCommit::Fatal(err);
    }
    let staged_li = match self.prepare_gc_stamps(txn.start_ts(), &mut mutation_li) {
      Ok(staged_li) => staged_li,
      Err(err) => return RotationCommit::Fatal(err),
    };
    let Some(primary) = mutation_li.first().map(|entry| entry.key.clone()) else {
      return RotationCommit::Fatal(Error::CorruptMeta);
    };
    if let Err(err) = txn.record_mutation_li(mutation_li, &primary) {
      return rotation_kv_commit(err);
    }
    if let Err(err) = cpu::checkpoint() {
      return RotationCommit::Fatal(Error::from(err));
    }
    match txn.commit().await {
      Ok(outcome) => {
        // The lease window of every writer this rotation retires is measured
        // from the moment the map row committed, so the engine must observe
        // the commit timestamp before stamping anything behind it.
        self.observe_commit_ts(outcome.commit_ts);
        for &db_id in write_db_li {
          record_write_commit(self.org_id, db_id, outcome.commit_ts);
        }
        let finalised = self
          .finalise_gc_commit_li(&staged_li, outcome.commit_ts)
          .await;
        RotationCommit::Done(finalised.then_some(outcome.commit_ts))
      }
      Err(err) => rotation_kv_commit(err),
    }
  }

  /// Refreshes the bound engine after a successful `FLUSHALL`.
  fn apply_rotation(&self, row_li: &[(u64, DbMapEntry)], rotation_li: &[DbRotation]) {
    let org_gen = self.phys_db.get().org_gen();
    for ((logical_db_id, entry), rotation) in row_li.iter().zip(rotation_li) {
      if *logical_db_id == self.db_id.get() {
        self.phys_db.set(rotation.new.with_gen(org_gen));
        self.db_epoch.set(entry.db_epoch.saturating_add(1));
      }
    }
  }
}
