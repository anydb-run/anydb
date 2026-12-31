//! Replication backend over the embedded catalog, static KV backend, and CDC stream.
//!
//! Leases and slot watermarks live in `SYS_REPL_*` rows and are persisted with
//! optimistic Percolator transactions, while snapshot reads resolve at the
//! explicit MVCC timestamp `ts` and change polling reuses one persistent
//! `engine/cdc` pipeline across calls.

use core::{
  cell::{Cell, RefCell},
  fmt::Display,
  hash::Hash,
  pin::pin,
  time::Duration,
};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, SchemaId, TimeoutBudget, Tso, hlc_to_tso_u64};
use anydb_catalog::{
  Catalog, SYS_SCHEMA_DIFF, SchemaDiff, TableMeta, is_cas_conflict, table_id_of,
};
use anydb_cdc::{CdcChangeBatch, OwnedMutation, PipelineCfg};
use anydb_ddl::SafePointSet;
use anydb_pg_repl::{ChangeBatch, Error, MetaEvent, ReplBackend, ReplWrite, Result, SlotState};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::{EngineId, KeyspaceCodec};
use anydb_store::{Error as AnydbStoreError, SqlTxn, SqlTxnCfg};
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, select, sleep};
use wsieve::WSieve;

use crate::{
  cdc_feed::{BackgroundCdcFeed, CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
  engine::{DEFAULT_SCHEMA_ID, OrgCatalog},
};

mod pub_state;
mod pub_sync;
mod slot_view;

use self::pub_state::{FeedGuard, PublicationState};
pub use self::slot_view::EmbedReplSlotView;
pub(crate) use self::slot_view::scan_repl_slot_li;

/// Capacity of bounded physical-to-table and schema-name caches on one stream.
const REPL_META_CACHE_CAP: usize = 4096;

/// First retry delay after an empty CDC poll inside one idle window.
const IDLE_RETRY_MIN: Duration = Duration::from_millis(10);

/// Upper bound of the exponential retry delay between empty CDC polls.
const IDLE_RETRY_MAX: Duration = Duration::from_millis(250);

/// Interior-mutable bounded SIEVE cache shared by replication metadata lookups.
struct ReplMetaCache<K, V>(RefCell<Option<WSieve<K, V>>>);

impl<K: Hash + Eq, V> ReplMetaCache<K, V> {
  fn with_cap(cap: usize) -> Self {
    let max_entry = cap.clamp(1, u32::MAX as usize);
    Self(RefCell::new(WSieve::try_new(max_entry, max_entry).ok()))
  }

  fn get(&self, key: &K) -> Option<V>
  where
    V: Clone,
  {
    self.0.borrow_mut().as_mut()?.get(key).cloned()
  }

  fn insert(&self, key: K, val: V) {
    if let Some(cache) = self.0.borrow_mut().as_mut() {
      let _ = cache.insert(key, val, 1);
    }
  }

  fn clear(&self) {
    if let Some(cache) = self.0.borrow_mut().as_mut() {
      cache.clear();
    }
  }
}

/// Builds the ordered `engine/cdc` pipeline configuration of one publisher.
///
/// A tablesync worker may lag behind the publisher while it performs the
/// initial `COPY`; keep a wider ordered buffer than the CDC default.
fn repl_pipeline_cfg(start_ts: u64) -> PipelineCfg {
  PipelineCfg::new(EngineId::PG, Tso::new(start_ts))
}

/// Allocates one cluster timestamp from `backend` without holding an open write set.
async fn backend_tso<B: KvStore + Clone + 'static>(backend: &B) -> Result<u64> {
  let txn = backend.begin(None).await.map_err(backend_err)?;
  let ts = txn.start_ts();
  let _ = txn.rollback().await;
  hlc_to_tso_u64(ts).map_err(backend_err)
}

/// Replication backend bound to one org and database.
///
/// Safe-point barriers live in the shared runtime `SafePointSet` so every
/// replication slot pins its watermark without a remote coordinator sidecar.
pub struct EmbedReplBackend<B: KvStore, S: CdcFeedSpi = BackgroundCdcFeed> {
  backend: B,
  keyspace: KeyspaceCodec,
  catalog: Rc<Catalog<B>>,
  org_id: u64,
  db_id: u64,
  cluster_id: u64,
  dir: Option<Rc<RefCell<OrgCatalog>>>,
  safe_point: Rc<SafePointSet>,
  cdc: Rc<RefCell<Option<RuntimeCdcFeed<S>>>>,
  cdc_checkpoint: Rc<Cell<u64>>,
  last_tso: Rc<Cell<u64>>,
  idle_poll: Option<Duration>,
  /// Publication names bound by the active `START_REPLICATION`.
  pub_name_li: Rc<RefCell<Vec<String>>>,
  /// Event-ordered publication definitions and physical table identities.
  pub_state: Rc<RefCell<PublicationState>>,
  /// Bounded historical physical-table descriptor cache populated at stream
  /// start and maintained in CDC event order.
  phys_meta_cache: Rc<ReplMetaCache<i64, TableMeta>>,
  /// Bounded schema-id-to-name cache populated at stream start and on schema CDC.
  schema_name_cache: Rc<ReplMetaCache<u64, String>>,
}

/// Empty change batch that keeps an idle live stream's keepalive and lease.
fn idle_batch(resolved_ts: u64) -> ChangeBatch {
  ChangeBatch {
    event_li: Vec::new(),
    meta_li: Vec::new(),
    resolved_ts,
  }
}

/// A replication backend clones the per-core handles without duplicating the
/// feed or its checkpoint, so two stream handles observe one pipeline.
impl<B: KvStore + Clone + 'static, S: CdcFeedSpi> Clone for EmbedReplBackend<B, S> {
  fn clone(&self) -> Self {
    Self {
      backend: self.backend.clone(),
      keyspace: self.keyspace.clone(),
      catalog: Rc::clone(&self.catalog),
      org_id: self.org_id,
      db_id: self.db_id,
      cluster_id: self.cluster_id,
      dir: self.dir.clone(),
      safe_point: Rc::clone(&self.safe_point),
      cdc: Rc::clone(&self.cdc),
      cdc_checkpoint: Rc::clone(&self.cdc_checkpoint),
      last_tso: Rc::clone(&self.last_tso),
      idle_poll: self.idle_poll,
      pub_name_li: Rc::clone(&self.pub_name_li),
      pub_state: Rc::clone(&self.pub_state),
      phys_meta_cache: Rc::clone(&self.phys_meta_cache),
      schema_name_cache: Rc::clone(&self.schema_name_cache),
    }
  }
}

impl<B: KvStore + Clone + 'static, S: CdcFeedSpi> EmbedReplBackend<B, S> {
  /// Builds one backend for an org and database over `backend`.
  #[must_use]
  pub fn new(
    backend: B,
    keyspace: KeyspaceCodec,
    catalog: Rc<Catalog<B>>,
    org_id: u64,
    db_id: u64,
    safe_point: Rc<SafePointSet>,
  ) -> Self {
    Self {
      backend,
      keyspace,
      catalog,
      org_id,
      db_id,
      cluster_id: 1,
      dir: None,
      safe_point,
      cdc: Rc::new(RefCell::new(None)),
      cdc_checkpoint: Rc::new(Cell::new(0)),
      last_tso: Rc::new(Cell::new(0)),
      idle_poll: None,
      pub_name_li: Rc::new(RefCell::new(Vec::new())),
      pub_state: Rc::new(RefCell::new(PublicationState::default())),
      phys_meta_cache: Rc::new(ReplMetaCache::with_cap(REPL_META_CACHE_CAP)),
      schema_name_cache: Rc::new(ReplMetaCache::with_cap(REPL_META_CACHE_CAP)),
    }
  }

  /// Lists every durable logical replication slot of this org and database.
  ///
  /// # Errors
  ///
  /// Returns the timestamp, scan or slot decode failure.
  pub async fn list_repl_slot_li(&self) -> Result<Vec<SlotState>> {
    scan_repl_slot_li(&self.backend, self.org_id, self.db_id).await
  }

  /// Keeps idle live replication streams alive by sleeping between empty CDC polls.
  #[must_use]
  pub const fn with_idle_poll(mut self, delay: Duration) -> Self {
    self.idle_poll = Some(delay);
    self
  }

  /// Attaches the name directory used to resolve physical table templates and publications.
  #[must_use]
  pub fn with_dir(mut self, dir: Rc<RefCell<OrgCatalog>>) -> Self {
    self.dir = Some(dir);
    self
  }

  /// Org scope of the backend.
  #[inline]
  pub const fn org_id(&self) -> u64 {
    self.org_id
  }

  /// Database scope of the backend.
  #[inline]
  pub const fn db_id(&self) -> u64 {
    self.db_id
  }

  fn org(&self) -> OrgId {
    OrgId::new(self.org_id)
  }

  fn database(&self) -> DatabaseId {
    DatabaseId::new(self.db_id)
  }
}

enum PollOutcome {
  Batch(CdcChangeBatch),
  Idle(u64),
  None,
}

impl<B: KvStore + Clone + 'static, S: CdcFeedSpi> EmbedReplBackend<B, S> {
  /// Polls the feed until one batch is ready or the idle window expires.
  ///
  /// The whole call shares one idle deadline. Empty batches buffered by the
  /// ordered pipeline are drained at once and then retried with bounded
  /// exponential backoff, so real data is never blocked behind a full idle
  /// window while a quiet stream still yields keepalives on schedule.
  async fn next_poll_batch(
    &self,
    feed: &mut FeedGuard<'_, S>,
    checkpoint_ts: u64,
  ) -> Result<PollOutcome> {
    let Some(delay) = self.idle_poll else {
      let Some(batch) = feed.next().await.map_err(backend_err)? else {
        return Ok(PollOutcome::None);
      };
      let resolved_ts = batch.resolved_ts.get();
      self.advance_last_tso(resolved_ts);
      if batch.change_li.is_empty() && resolved_ts <= checkpoint_ts {
        return Ok(PollOutcome::None);
      }
      return Ok(PollOutcome::Batch(batch));
    };
    let mut idle_timer = pin!(sleep(delay));
    let mut latest_ts = checkpoint_ts;
    let mut backoff = ExpBackoff::from_duration(IDLE_RETRY_MIN, IDLE_RETRY_MAX).state();
    let mut immediate = true;
    loop {
      let ready = match select(idle_timer.as_mut(), feed.next()).await {
        Either::Left(()) => return Ok(PollOutcome::Idle(latest_ts)),
        Either::Right(result) => result.map_err(backend_err)?,
      };
      if let Some(batch) = ready {
        let resolved_ts = batch.resolved_ts.get();
        self.advance_last_tso(resolved_ts);
        if !batch.change_li.is_empty() {
          return Ok(PollOutcome::Batch(batch));
        }
        latest_ts = latest_ts.max(resolved_ts);
        // Retry once at once so a stale empty batch queued in the pipeline
        // ring never delays a real batch by a retry window.
        if immediate {
          immediate = false;
          continue;
        }
      }
      let wait_dur = backoff.next_equal_jitter();
      if let Either::Left(()) = select(idle_timer.as_mut(), sleep(wait_dur)).await {
        return Ok(PollOutcome::Idle(latest_ts));
      }
    }
  }

  /// Advances the last observed cluster timestamp without ever moving back.
  fn advance_last_tso(&self, resolved_ts: u64) {
    if resolved_ts > self.last_tso.get() {
      self.last_tso.set(resolved_ts);
    }
  }

  /// Current cluster timestamp of this backend.
  ///
  /// # Errors
  ///
  /// Forwards the timestamp allocation failure.
  pub async fn current_tso(&self) -> Result<u64> {
    let tso = backend_tso(&self.backend).await?;
    self.last_tso.set(tso);
    Ok(tso)
  }

  /// Opens one ordered feed at `start_ts` through the feed body's constructor.
  fn open_cdc(&self, start_ts: u64) -> Result<RuntimeCdcFeed<S>>
  where
    S: CdcOpen<B>,
  {
    S::open(&self.backend, &self.keyspace, repl_pipeline_cfg(start_ts))
      .map_err(|err| Error::Backend(err.to_string()))
  }
}

impl<B: KvStore + Clone + 'static, S: CdcFeedSpi + CdcOpen<B>> ReplBackend
  for EmbedReplBackend<B, S>
{
  fn keyspace_id(&self) -> u32 {
    self.keyspace.id().get()
  }

  fn cluster_id(&self) -> u64 {
    self.cluster_id
  }

  async fn current_tso(&self) -> Result<u64> {
    self.current_tso().await
  }

  async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    // Read at the latest state so a lease check never allocates a fresh
    // timestamp and never advances any external watermark.
    self.backend.get(key, None, None).await.map_err(backend_err)
  }

  async fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
    self
      .catalog
      .put_raw(key, value, TimeoutBudget::empty())
      .await
      .map_err(backend_err)
  }

  async fn compare_and_put(&self, key: &[u8], expected: Option<&[u8]>, new: &[u8]) -> Result<bool> {
    // Replication coordination work is retried by the publisher worker, which
    // owns liveness and cancellation; the storage transaction must not be
    // silently capped by a statement-scale default deadline.
    let mut txn = SqlTxn::begin(
      self.backend.clone(),
      SqlTxnCfg::new()
        .with_keyspace_id(self.keyspace.id())
        .optimistic()
        .with_budget(TimeoutBudget::empty()),
    )
    .await
    .map_err(backend_err)?;
    let current = txn.get(key).await.map_err(backend_err)?;
    if current.as_deref() != expected {
      txn.rollback().await.map_err(backend_err)?;
      return Ok(false);
    }
    txn.put(key, new).map_err(backend_err)?;
    match txn.commit().await {
      Ok(_) => Ok(true),
      // A concurrent writer won the CAS: report the lost race instead of a
      // backend error so the slot lease can be retried elsewhere.
      Err(AnydbStoreError::Kv(err)) if is_cas_conflict(&err) => Ok(false),
      Err(AnydbStoreError::Serialization(_)) => Ok(false),
      Err(err) => Err(backend_err(err)),
    }
  }

  async fn delete(&self, key: &[u8]) -> Result<()> {
    self
      .catalog
      .delete_raw_li(&[key.to_vec()], TimeoutBudget::empty())
      .await
      .map_err(backend_err)
  }

  async fn poll(&mut self, checkpoint_ts: u64) -> Result<Option<ChangeBatch>> {
    if self.cdc.borrow().is_none() || checkpoint_ts < self.cdc_checkpoint.get() {
      self.seed_pub_state_at(checkpoint_ts).await?;
      *self.cdc.borrow_mut() = Some(self.open_cdc(checkpoint_ts)?);
    }
    self.cdc_checkpoint.set(checkpoint_ts);
    let Some(mut feed) = FeedGuard::take(&self.cdc) else {
      return Ok(None);
    };
    // A real cluster feed parks until a change arrives. Racing each attempt
    // with the configured idle window still yields an empty batch, so the
    // walsender keeps sending keepalives and renewing its slot lease on a
    // quiet stream while real data is delivered without waiting out the window.
    let ready = self.next_poll_batch(&mut feed, checkpoint_ts).await?;
    drop(feed);
    let change_batch = match ready {
      PollOutcome::Batch(batch) => batch,
      PollOutcome::Idle(ts) => return Ok(Some(idle_batch(ts))),
      PollOutcome::None => return Ok(None),
    };
    let resolved_ts = change_batch.resolved_ts.get();
    self.ensure_pub_state();
    {
      let name_li = self.pub_name_li.borrow();
      self.pub_state.borrow_mut().refresh_oid_cache(&name_li);
    }
    let mut event_li = Vec::with_capacity(change_batch.change_li.len());
    let mut meta_li = Vec::new();
    for event in change_batch.change_li {
      self.observe_catalog_event(&event);
      let commit_ts = event.commit_ts.get();
      let is_schema_diff = table_id_of(&event.key) == Some(SYS_SCHEMA_DIFF);
      let truncate_opt = if is_schema_diff {
        match &event.change {
          OwnedMutation::Put(raw) => {
            let diff = SchemaDiff::decode(raw).map_err(backend_err)?;
            if diff.org_id.get() == self.org_id && diff.db_id.get() == self.db_id {
              Catalog::<B>::decode_truncate_diff(&diff).map_err(backend_err)?
            } else {
              None
            }
          }
          OwnedMutation::Delete => None,
        }
      } else {
        None
      };
      let is_schema_diff_delete = is_schema_diff && matches!(event.change, OwnedMutation::Delete);
      let published_event = self.event_is_published(&event);
      let meta_event_opt = if truncate_opt.is_some() || is_schema_diff_delete {
        None
      } else {
        self.meta_table_event(&event)
      };
      if published_event {
        event_li.push(event);
      }
      if let Some((_, _, new_phys, pg_oid, cascade, restart_identity)) = truncate_opt {
        if self.pg_oid_is_published(pg_oid) {
          meta_li.push(MetaEvent::Truncate {
            commit_ts,
            phys_table_id: new_phys,
            pg_oid,
            cascade,
            restart_identity,
          });
        }
        continue;
      }
      let Some((_, meta)) = meta_event_opt else {
        continue;
      };
      if self.pg_oid_is_published(meta.pg_oid) {
        meta_li.push(MetaEvent::Relation {
          commit_ts,
          phys_table_id: meta.phys_table_id,
        });
      }
    }
    Ok(Some(ChangeBatch {
      event_li,
      meta_li,
      resolved_ts,
    }))
  }

  async fn write_atomic(
    &self,
    guard_li: &[(Vec<u8>, Option<Vec<u8>>)],
    write_li: &[ReplWrite],
  ) -> Result<bool> {
    // Same as `compare_and_put`: the worker bounds the retry, so the atomic
    // apply must not inherit the default transaction deadline.
    let mut txn = SqlTxn::begin(
      self.backend.clone(),
      SqlTxnCfg::new()
        .with_keyspace_id(self.keyspace.id())
        .optimistic()
        .with_budget(TimeoutBudget::empty()),
    )
    .await
    .map_err(backend_err)?;
    for (key, expected) in guard_li {
      let current = txn.get(key).await.map_err(backend_err)?;
      if current.as_ref() != expected.as_ref() {
        txn.rollback().await.map_err(backend_err)?;
        return Ok(false);
      }
    }
    for write in write_li {
      match write {
        ReplWrite::Put { key, value } => txn.put(key, value).map_err(backend_err)?,
        ReplWrite::Delete { key } => txn.delete(key).map_err(backend_err)?,
      }
    }
    match txn.commit().await {
      Ok(_) => Ok(true),
      // A concurrent writer won the optimistic check: report the lost race as
      // `false` so the caller retries instead of surfacing a backend error.
      Err(AnydbStoreError::Kv(err)) if is_cas_conflict(&err) => Ok(false),
      Err(AnydbStoreError::Serialization(_)) => Ok(false),
      Err(err) => Err(backend_err(err)),
    }
  }

  async fn table(&self, phys_table_id: i64) -> Result<Option<TableMeta>> {
    if let Some(meta) = self.phys_meta_cache.get(&phys_table_id) {
      return Ok(Some(meta));
    }
    let Some(dir) = &self.dir else {
      return Ok(None);
    };
    Ok(
      dir
        .borrow()
        .table_by_phys_id(self.org(), self.database(), phys_table_id)
        .map(|table| table.meta.clone()),
    )
  }

  async fn schema_name(&self, schema_id: u64) -> Result<String> {
    if schema_id == DEFAULT_SCHEMA_ID.get() {
      return Ok(String::from("public"));
    }
    if let Some(name) = self.schema_name_cache.get(&schema_id) {
      return Ok(name);
    }
    let Some(dir) = &self.dir else {
      return Ok(String::from("public"));
    };
    let dir = dir.borrow();
    Ok(
      dir
        .schema_by_id(self.org(), self.database(), SchemaId::new(schema_id))
        .map_or_else(String::new, |schema| schema.name.as_str().to_owned()),
    )
  }

  async fn update_service_safe_point(
    &self,
    service_id: &str,
    safe_point: u64,
    ttl: i64,
  ) -> Result<()> {
    let keyspace_id = self.keyspace.id().get();
    self
      .safe_point
      .set_kv_barrier(
        self.catalog.backend(),
        (keyspace_id, service_id),
        safe_point,
        ttl,
        TimeoutBudget::empty(),
      )
      .await
      .map(|_| ())
      .map_err(|err| Error::Backend(err.to_string()))
  }

  async fn delete_service_safe_point(&self, service_id: &str) -> Result<()> {
    let keyspace_id = self.keyspace.id().get();
    self
      .safe_point
      .delete_kv_barrier(
        self.catalog.backend(),
        keyspace_id,
        service_id,
        TimeoutBudget::empty(),
      )
      .await
      .map(|_| ())
      .map_err(|err| Error::Backend(err.to_string()))
  }

  async fn publication_oid_li(&self, _name_li: &[String]) -> Result<Option<Vec<u32>>> {
    // The live publication set is applied to every polled batch, so the sink
    // must not freeze a static OID list at stream start.
    Ok(None)
  }

  async fn set_publication_name_li(&mut self, name_li: &[String]) -> Result<()> {
    *self.pub_name_li.borrow_mut() = name_li.to_vec();
    self.ensure_pub_state();
    let mut state = self.pub_state.borrow_mut();
    state.invalidate_oid_cache();
    state.refresh_oid_cache(name_li);
    Ok(())
  }
}

fn backend_err(err: impl Display) -> Error {
  Error::Backend(err.to_string())
}
