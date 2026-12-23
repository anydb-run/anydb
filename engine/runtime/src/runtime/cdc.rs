//! Ordered catalog CDC feeds and their projection onto worker invalidations.
//!
//! One feed observes exactly one API v2 keyspace. A background poller drives any
//! [`CdcSource`] and hands ready batches through a bounded ring to the Infra
//! loop, while an injected test feed may poll synchronously. Both variants
//! expose [`RuntimeCdcFeed::next`], so callers never branch on the source.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, Tso};
use anydb_catalog::{
  CatalogInvalidation, META_STREAM_END, MetaStream, SYS_ADVISORY_LOCK, SYS_AUTOID,
  SYS_CANCEL_SIGNAL, SYS_META_DB, SYS_NODE_LEASE, is_advisory_key, is_system_key, parse_autoid_key,
  table_boundary, table_id_of,
};
use anydb_cdc::{
  CdcChange, CdcChangeBatch, CdcPipeline, Error as AnydbCdcError, InvalidationKey, PipelineCfg,
};
use anydb_rel_sys::TenantRow;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_rel::{RelRow, SpiRowCodec};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{EngineId, KeyspaceCodec, KeyspaceSlot, RowCodec, RowRef, RowScratch};
use hio::{Either, JoinHandle, select, spawn_local};
use hio_chan::{MAsyncRx, mpmc};
use hio_sync::{AbortSource, Notify};
use ihash::HashMap;

use super::cluster::CoreClusterRuntime;
use crate::error::{Error, Result};

/// Depth of the poller-to-Infra ring.
const CDC_READY_CAP: usize = 4;

/// One result produced by the background poller.
type CdcReady = anydb_cdc::Result<CdcChangeBatch>;

/// Static contract of one ordered CDC feed.
///
/// The trait returns a concrete future instead of a boxed one, so a feed body
/// stays monomorphised and the Infra loop never sees a `dyn` dispatch.
pub trait CdcFeedSpi {
  /// Waits for the next ordered batch, or yields `None` when a feed body has
  /// no pending batch. A background feed parks until a change arrives or the
  /// feed aborts, so an idle core never spins on an empty ready ring.
  fn next(&mut self) -> impl Future<Output = anydb_cdc::Result<Option<CdcChangeBatch>>>;

  /// Cancels the feed and releases its background resources.
  fn abort(&mut self);
}

/// Static constructor of one CDC feed body over a concrete storage backend.
///
/// The feed type owns its own construction instead of a runtime function
/// pointer, so a deployment selects the feed once in its static generics.
pub trait CdcOpen<B: KvStore>: CdcFeedSpi + Sized {
  /// Opens the feed over one resolved keyspace view.
  ///
  /// # Errors
  ///
  /// Returns a runtime error when the feed cannot be constructed.
  fn open(store: &B, keyspace: &KeyspaceCodec, cfg: PipelineCfg) -> Result<RuntimeCdcFeed<Self>>;

  /// Opens the feed with a caller-owned readiness notification.
  ///
  /// Background feeds notify `wake` whenever a batch or terminal result
  /// reaches the ready ring. Injected feeds that do not implement this path
  /// keep the default construction and rely on their caller's schedule.
  ///
  /// # Errors
  ///
  /// Returns a runtime error when the feed cannot be constructed.
  fn open_with_wake(
    store: &B,
    keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
    wake: Rc<Notify>,
  ) -> Result<RuntimeCdcFeed<Self>> {
    let _ = wake;
    Self::open(store, keyspace, cfg)
  }
}

/// Reopens one terminal ordered feed from its last consumed checkpoint.
///
/// This is the single rebuild entry shared by the cluster listeners. It mirrors
/// the catalog `recover_cdc` semantics: the failed feed is dropped and the
/// pipeline is reopened exactly at `cfg.start_ts`, the last successfully
/// consumed timestamp, so no committed change is skipped.
///
/// # Errors
///
/// Returns the feed construction failure of the selected static body.
pub fn reopen_feed<B: KvStore, S: CdcOpen<B>>(
  label: &str,
  store: &B,
  keyspace: &KeyspaceCodec,
  cfg: PipelineCfg,
) -> Result<RuntimeCdcFeed<S>> {
  log::warn!(
    "anydb: {label} CDC feed rebuilding from checkpoint {}",
    cfg.start_ts.get()
  );
  S::open(store, keyspace, cfg)
}

/// Persistent ordered CDC feed consumed by one engine front end.
pub struct RuntimeCdcFeed<S: CdcFeedSpi = BackgroundCdcFeed> {
  inner: S,
}

impl<S: CdcFeedSpi> RuntimeCdcFeed<S> {
  /// Wraps one already built feed body.
  #[must_use]
  pub const fn new(inner: S) -> Self {
    Self { inner }
  }

  /// Waits for the next ordered batch.
  ///
  /// A background feed parks until a change arrives; only an injected feed
  /// body may report `None` when it has nothing ready.
  ///
  /// # Errors
  ///
  /// Forwards the pipeline abort, ordering or spill-buffer failure.
  pub async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    self.inner.next().await
  }

  /// Cancels the feed and stops its background poller.
  pub fn abort(&mut self) {
    self.inner.abort();
  }
}

/// Background CDC poller and its ready-result ring over any [`CdcSource`].
pub struct BackgroundCdcFeed {
  /// Cancellation source raced by the background poll loop.
  abort: Rc<AbortSource>,
  /// Ready batches and terminal failures produced by the poller.
  rx: MAsyncRx<mpmc::Ring<CdcReady>>,
  /// One-shot readiness signal fired after every ready-ring send.
  wake: Rc<Notify>,
  /// Local task owning the pipeline, aborted on shutdown and drop.
  task: Option<JoinHandle<()>>,
}

impl<B: KvStore + CdcSource + Clone + 'static> CdcOpen<B> for BackgroundCdcFeed {
  fn open(store: &B, keyspace: &KeyspaceCodec, cfg: PipelineCfg) -> Result<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self::from_source(
      store.clone(),
      keyspace.clone(),
      cfg,
    )))
  }

  fn open_with_wake(
    store: &B,
    keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
    wake: Rc<Notify>,
  ) -> Result<RuntimeCdcFeed<Self>> {
    let pipeline = CdcPipeline::new(store.clone(), keyspace.clone(), cfg);
    Ok(RuntimeCdcFeed::new(Self::from_pipeline_ready_only(
      pipeline, wake,
    )))
  }
}

impl BackgroundCdcFeed {
  /// Spawns a background poller from one [`CdcSource`] and keyspace codec.
  #[must_use]
  pub fn from_source<S: CdcSource + 'static>(
    source: S,
    keyspace: KeyspaceCodec,
    cfg: PipelineCfg,
  ) -> Self {
    Self::from_pipeline(CdcPipeline::new(source, keyspace, cfg))
  }

  /// Wraps one already built pipeline behind the background poller.
  #[must_use]
  pub fn from_pipeline<S: CdcSource + 'static>(pipeline: CdcPipeline<S>) -> Self {
    spawn_feed(pipeline, Rc::new(Notify::new()), false)
  }

  /// Wraps one pipeline that only wakes its caller for row-bearing batches.
  #[must_use]
  pub fn from_pipeline_ready_only<S: CdcSource + 'static>(
    pipeline: CdcPipeline<S>,
    wake: Rc<Notify>,
  ) -> Self {
    spawn_feed(pipeline, wake, true)
  }

  /// The readiness signal fired after every ready-ring send.
  #[must_use]
  pub fn ready_wake(&self) -> Rc<Notify> {
    Rc::clone(&self.wake)
  }
}

impl Drop for BackgroundCdcFeed {
  fn drop(&mut self) {
    self.abort.abort();
    if let Some(task) = self.task.take() {
      task.abort();
    }
  }
}

impl CdcFeedSpi for BackgroundCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    // An aborted feed must report the abort even while its ready ring is still
    // draining, so every feed body keeps the same cancellation contract.
    if self.abort.is_aborted() {
      return Err(AnydbCdcError::Aborted);
    }
    // Park on the ready ring instead of polling it: a quiet node must yield the
    // worker core, and the abort source races the wait so cancellation still
    // wakes the caller immediately.
    match select(self.rx.recv(), self.abort.aborted()).await {
      Either::Left(Ok(Ok(batch))) => Ok(Some(batch)),
      Either::Left(Ok(Err(err))) => Err(err),
      Either::Left(Err(_)) | Either::Right(()) => Err(AnydbCdcError::Aborted),
    }
  }

  fn abort(&mut self) {
    self.abort.abort();
    if let Some(task) = self.task.take() {
      task.abort();
    }
  }
}

/// Spawns the persistent poller of one ordered CDC feed.
///
/// Only the poller awaits the source; the Infra loop drains its ready ring. A
/// full ring parks the poller in `send`, which is raced against the abort token
/// so cancellation is observed even under backpressure.
fn spawn_feed<S: CdcSource + 'static>(
  pipeline: CdcPipeline<S>,
  wake: Rc<Notify>,
  ready_only: bool,
) -> BackgroundCdcFeed {
  let abort = Rc::new(AbortSource::new());
  let token = abort.token();
  let (tx, rx) = mpmc::bounded_async(CDC_READY_CAP);
  let task_wake = Rc::clone(&wake);
  let task = spawn_local(async move {
    let mut pipeline = pipeline;
    loop {
      let result = match select(pipeline.poll(), token.aborted()).await {
        Either::Left(result) => result,
        Either::Right(()) => {
          pipeline.abort();
          break;
        }
      };
      // A catalog consumer only needs row-bearing batches. Queueing an idle
      // resolved-watermark poll would fill the ready ring with empty frames
      // and hide later committed rows behind them.
      if ready_only && matches!(&result, Ok(batch) if batch.is_empty()) {
        continue;
      }
      let terminal = result.is_err();
      match select(tx.send(result), token.aborted()).await {
        Either::Left(Ok(())) => task_wake.notify_one(),
        // The receiver is gone or the feed was cancelled while the ring was
        // full, so the pipeline is explicitly released instead of leaking its
        // background source.
        Either::Left(Err(_)) | Either::Right(()) => {
          pipeline.abort();
          break;
        }
      }
      if terminal {
        // The terminal failure is already in the ready ring. Latching abort
        // here would make the consumer observe `Aborted` before the real error
        // and discard every valid batch still queued ahead of it.
        pipeline.abort();
        break;
      }
    }
  });
  BackgroundCdcFeed {
    abort,
    rx,
    wake,
    task: Some(task),
  }
}

/// Decoded physical `anydb_rel_sys` key components `(tenant_id_opt, table_id, record_tag)`.
type DecodedTenantKey = (Option<u64>, u64, u8);

/// Parses a physical `anydb_rel_sys` row key into `(tenant_id_opt, table_id, record_tag)`.
fn rel_table_id_from_key(key: &[u8]) -> Option<DecodedTenantKey> {
  match key.first().copied() {
    Some(b's') => {
      let shard_len = usize::from(*key.get(1)?);
      let table_start = 2usize.checked_add(shard_len)?;
      let shard = key.get(2..table_start)?;
      let tid = if shard.len() == 8 {
        let arr: [u8; 8] = shard.try_into().ok()?;
        Some(u64::from_be_bytes(arr))
      } else {
        None
      };
      let table_end = table_start.checked_add(8)?;
      let table_bytes: [u8; 8] = key.get(table_start..table_end)?.try_into().ok()?;
      let tag = *key.get(table_end).unwrap_or(&0);
      Some((tid, u64::from_be_bytes(table_bytes), tag))
    }
    Some(b't') => {
      let table_bytes: [u8; 8] = key.get(1..9)?.try_into().ok()?;
      let tag = *key.get(9).unwrap_or(&0);
      Some((None, u64::from_be_bytes(table_bytes), tag))
    }
    _ => None,
  }
}

/// Decodes a `TenantRow` from an encoded `SROW` value.
fn decode_tenant_row(raw: &[u8]) -> Option<TenantRow> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec.decode_row(&[], raw, &[], &mut scratch).ok()?;
  let mut col_id_li = Vec::with_capacity(decoded.len());
  let mut datum_li = Vec::with_capacity(decoded.len());
  for (col_id, datum) in decoded.iter() {
    col_id_li.push(col_id);
    datum_li.push(datum);
  }
  let row_ref = RowRef::new(&col_id_li, &datum_li);
  TenantRow::decode(&row_ref).ok()
}

/// Projects one committed change onto every cache family it invalidates.
///
/// Control-plane tenant rows and `SYS_AUTOID` watermarks stay out of the
/// catalog stream, so each change is routed to exactly one family. Object
/// descriptors carry their catalog epoch and reach the table, auto-increment
/// and partition handlers through a single [`InvalidationKey::Table`] message.
pub(crate) fn push_change_invalidation_li(change: &CdcChange, out_li: &mut Vec<InvalidationKey>) {
  let key = change.key.as_slice();
  if let Some((tenant_opt, rel_table_id, tag)) = rel_table_id_from_key(key) {
    let tid = sys_table_id::TENANT.get();
    if rel_table_id == tid
      || rel_table_id == sys_table_id::PRINCIPAL.get()
      || rel_table_id == sys_table_id::CREDENTIAL.get()
      || rel_table_id == sys_table_id::RESOURCE.get()
      || rel_table_id == sys_table_id::GRANT.get()
      || rel_table_id == sys_table_id::PRINCIPAL_PG.get()
      || rel_table_id == sys_table_id::PRINCIPAL_MEMBER.get()
      || rel_table_id == sys_table_id::DATABASE_EXT.get()
    {
      if let Some(raw_tid) = tenant_opt {
        let org_id = OrgId::new(raw_tid);
        if rel_table_id == tid && tag == b'r' {
          match change.value.as_deref() {
            None => {
              for engine in EngineId::CORE {
                out_li.push(InvalidationKey::OrgRevoked { org_id, engine });
              }
            }
            Some(raw) => {
              let mut revoked = false;
              if let Some(row) = decode_tenant_row(raw) {
                for engine in EngineId::CORE {
                  let bit = 1_u64.checked_shl(u32::from(engine.get())).unwrap_or(0);
                  if row.suspended || (row.engine_mask & bit) == 0 {
                    out_li.push(InvalidationKey::OrgRevoked { org_id, engine });
                    revoked = true;
                  }
                }
              }
              if !revoked {
                out_li.push(InvalidationKey::Org { org_id });
              }
            }
          }
        } else {
          out_li.push(InvalidationKey::Org { org_id });
        }
      } else {
        out_li.push(InvalidationKey::All);
      }
      return;
    }
  }
  // User rows never invalidate a catalog or org cache. Rejecting them by
  // their reserved-table id keeps the three metadata decoders off the data
  // path, so a high-throughput row write cannot reach `reload_catalog`.
  if !is_system_key(key) {
    return;
  }
  // The advisory-lock table sits outside the metadata window on purpose: its
  // lease churn must wake blocking waiters on peers without clearing any cached
  // descriptor. A release deletes the durable row, so only that delete can
  // unblock a peer.
  if is_advisory_key(key) {
    if change.value.is_none() {
      out_li.push(InvalidationKey::Advisory);
    }
    return;
  }
  if let Some(parsed) = parse_autoid_key(key) {
    let watermark = change
      .value
      .as_deref()
      .and_then(|raw| <[u8; 8]>::try_from(raw).ok())
      .map(i64::from_be_bytes);
    out_li.push(InvalidationKey::AutoId {
      org_id: OrgId::new(parsed.org_id),
      db_id: DatabaseId::new(parsed.db_id),
      kind: parsed.kind,
      object_id: parsed.object_id,
      sub_id: parsed.sub_id,
      watermark,
    });
    return;
  }
  let value = change.value.as_deref().unwrap_or(&[]);
  if let Some(msg) = MetaStream::invalidation_of(key, value) {
    let invalidation = if change.value.is_none()
      && table_id_of(key) == Some(SYS_META_DB)
      && let CatalogInvalidation::Database { org_id, db_id } = msg
    {
      InvalidationKey::DatabaseDropped {
        org_id: OrgId::new(org_id),
        db_id: DatabaseId::new(db_id),
      }
    } else {
      catalog_key(msg)
    };
    out_li.push(invalidation);
  }
}

/// Deduplication identity for collapsing raw CDC metadata bursts within one batch.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum CoalesceSlot {
  Exact(InvalidationKey),
  Table(OrgId, DatabaseId, SchemaId, TableId),
}

/// Coalesces one CDC batch into unique invalidations while preserving emit order.
///
/// A bulk DDL transaction (such as `CREATE DATABASE ... TEMPLATE ...`) emits
/// hundreds of rows targeting the same database, schema, or table. Collapsing
/// duplicates per batch keeps the worker invalidation mesh rings well below
/// capacity so unrelated databases never suffer an overflow `All` wipe.
pub fn coalesce_batch_invalidation_li(
  change_li: &[CdcChange],
  out_li: &mut Vec<(InvalidationKey, Tso)>,
) {
  out_li.clear();
  if change_li.is_empty() {
    return;
  }
  let mut slot_map: HashMap<CoalesceSlot, usize> = HashMap::default();
  let mut scratch: Vec<InvalidationKey> = Vec::new();
  // Walk backwards so each coalesced invalidation stays at its last commit
  // timestamp, keeping `out_li` monotonically ordered by `commit_ts`.
  for change in change_li.iter().rev() {
    scratch.clear();
    push_change_invalidation_li(change, &mut scratch);
    for &key in scratch.iter().rev() {
      match key {
        InvalidationKey::Table {
          org_id,
          db_id,
          schema_id,
          table_id,
          new_epoch,
        } => {
          let slot = CoalesceSlot::Table(org_id, db_id, schema_id, table_id);
          if let Some(&idx) = slot_map.get(&slot) {
            if let InvalidationKey::Table {
              new_epoch: prev_epoch,
              ..
            } = &mut out_li[idx].0
            {
              *prev_epoch = (*prev_epoch).max(new_epoch);
            }
          } else {
            let idx = out_li.len();
            out_li.push((key, change.commit_ts));
            slot_map.insert(slot, idx);
          }
        }
        _ => {
          let slot = CoalesceSlot::Exact(key);
          slot_map.entry(slot).or_insert_with(|| {
            let idx = out_li.len();
            out_li.push((key, change.commit_ts));
            idx
          });
        }
      }
    }
  }
  out_li.reverse();
}

/// Maps one catalog invalidation onto its compact wire form.
fn catalog_key(msg: CatalogInvalidation) -> InvalidationKey {
  match msg {
    CatalogInvalidation::All { .. } => InvalidationKey::All,
    CatalogInvalidation::Table {
      org_id,
      db_id,
      schema_id,
      table_id,
      new_epoch,
    } => InvalidationKey::Table {
      org_id: OrgId::new(org_id),
      db_id: DatabaseId::new(db_id),
      schema_id: SchemaId::new(schema_id),
      table_id: TableId::new(table_id),
      new_epoch,
    },
    CatalogInvalidation::Schema {
      org_id,
      db_id,
      schema_id,
    } => InvalidationKey::Schema {
      org_id: OrgId::new(org_id),
      db_id: DatabaseId::new(db_id),
      schema_id: SchemaId::new(schema_id),
    },
    CatalogInvalidation::Database { org_id, db_id } => InvalidationKey::Database {
      org_id: OrgId::new(org_id),
      db_id: DatabaseId::new(db_id),
    },
    CatalogInvalidation::Org { org_id } => InvalidationKey::Org {
      org_id: OrgId::new(org_id),
    },
  }
}

/// Half-open logical key range of one control-plane subscription.
type KeyRange = (Vec<u8>, Vec<u8>);

/// Logical key ranges scanned by the control-plane feed.
///
/// The source subscribes to the outer span, so the pipeline filters these
/// disjoint ranges itself. Only the catalog metadata prefix and the four
/// control-plane tables that carry cross-node wakeups are observed; the
/// high-frequency lease, job, statistics and replication tables that share the
/// outer span never reach invalidation or the spill buffer.
pub(crate) fn sys_meta_range() -> [KeyRange; 5] {
  [
    (table_boundary(SYS_META_DB), table_boundary(META_STREAM_END)),
    (
      table_boundary(SYS_NODE_LEASE),
      table_boundary(SYS_NODE_LEASE.saturating_add(1)),
    ),
    (
      table_boundary(SYS_ADVISORY_LOCK),
      table_boundary(SYS_ADVISORY_LOCK.saturating_add(1)),
    ),
    (
      table_boundary(SYS_CANCEL_SIGNAL),
      table_boundary(SYS_CANCEL_SIGNAL.saturating_add(1)),
    ),
    (
      table_boundary(SYS_AUTOID),
      table_boundary(SYS_AUTOID.saturating_add(1)),
    ),
  ]
}

/// Builds the control-plane subscription configuration.
#[must_use]
pub fn sys_meta_cfg(start_ts: Tso) -> PipelineCfg {
  let mut cfg = PipelineCfg::for_slot(KeyspaceSlot::Sys, start_ts);
  cfg.old_value = false;
  cfg.filter_loop = false;
  for (start, end) in sys_meta_range() {
    cfg = cfg.with_key_range(start, end);
  }
  cfg
}

impl<B: KvStore, S: CdcFeedSpi> CoreClusterRuntime<B, S> {
  /// Projects one committed catalog batch onto deduplicated invalidations.
  ///
  /// Bulk DDL bursts collapse per table, so the worker mesh rings stay well
  /// below capacity and unrelated databases never see an overflow wipe.
  #[must_use]
  pub fn project_invalidation_li(change_li: &[CdcChange]) -> Vec<(InvalidationKey, Tso)> {
    let mut out = Vec::new();
    coalesce_batch_invalidation_li(change_li, &mut out);
    out
  }
}

impl<B: KvStore, S: CdcOpen<B>> CoreClusterRuntime<B, S> {
  /// Opens one CDC feed over `slot` on the active storage.
  ///
  /// The feed body is built by its static constructor, so a generic backend
  /// needs no storage-enum match here.
  pub(crate) fn open_cdc(&self, slot: KeyspaceSlot, cfg: PipelineCfg) -> Result<RuntimeCdcFeed<S>> {
    let backend = match slot {
      KeyspaceSlot::Sys => self.keyspace.sys(),
      KeyspaceSlot::Engine(engine) => self
        .keyspace
        .engine(engine)
        .ok_or_else(|| Error::config("CDC keyspace slot is not resolved"))?,
    };
    let keyspace = self
      .keyspace
      .codec(slot)
      .ok_or_else(|| Error::config("CDC keyspace slot is not resolved"))?;
    S::open(backend, keyspace, cfg)
  }
}
