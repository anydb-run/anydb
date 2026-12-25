//! Ordered catalog CDC feeds and their projection onto worker invalidations.
//!
//! One feed observes exactly one API v2 keyspace. A background poller drives any
//! [`CdcSource`] and hands ready batches through a bounded ring to the Infra
//! loop, while an injected test feed may poll synchronously. Both variants
//! expose [`RuntimeCdcFeed::next`], so callers never branch on the source.

use std::{rc::Rc, result::Result as StdResult};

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
use anydb_spi_type::{
  EngineId, KeyspaceCodec, KeyspaceSlot, RowCodec, RowScratch, TableId as SpiTableId,
};
use anydb_store::{decode_kv_key, rel_colocated_domain_range, rel_table_range};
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

/// Decodes a `TenantRow` from an encoded `SROW` value using the caller's scratch arena.
fn decode_tenant_row(raw: &[u8], scratch: &mut RowScratch) -> StdResult<TenantRow, String> {
  let decoded = SpiRowCodec
    .decode_row(&[], raw, &[], scratch)
    .map_err(|err| err.to_string())?;
  TenantRow::decode(&decoded).map_err(|err| err.to_string())
}

/// Projects one committed change onto every cache family it invalidates.
///
/// Control-plane tenant rows and `SYS_AUTOID` watermarks stay out of the
/// catalog stream, so each change is routed to exactly one family. Object
/// descriptors carry their catalog epoch and reach the table, auto-increment
/// and partition handlers through a single [`InvalidationKey::Table`] message.
pub(crate) fn push_change_invalidation_li(
  change: &CdcChange,
  row_scratch: &mut RowScratch,
  out_li: &mut Vec<InvalidationKey>,
) {
  let key = change.key.as_slice();
  match decode_kv_key(key) {
    Ok(Some(decoded)) => {
      let rel_table = decoded.table();
      let tid = sys_table_id::TENANT;
      if rel_table == tid
        || rel_table == sys_table_id::PRINCIPAL
        || rel_table == sys_table_id::CREDENTIAL
        || rel_table == sys_table_id::RESOURCE
        || rel_table == sys_table_id::GRANT
        || rel_table == sys_table_id::PRINCIPAL_PG
        || rel_table == sys_table_id::PRINCIPAL_MEMBER
        || rel_table == sys_table_id::DATABASE_EXT
      {
        let tenant_opt = <[u8; 8]>::try_from(decoded.shard())
          .ok()
          .map(u64::from_be_bytes);
        if let Some(raw_tid) = tenant_opt {
          let org_id = OrgId::new(raw_tid);
          if rel_table == tid && decoded.is_row() {
            match change.value.as_deref() {
              None => {
                for engine in EngineId::CORE {
                  out_li.push(InvalidationKey::OrgRevoked { org_id, engine });
                }
              }
              Some(raw) => match decode_tenant_row(raw, row_scratch) {
                Ok(row) => {
                  let mut revoked = false;
                  for engine in EngineId::CORE {
                    let bit = 1_u64.checked_shl(u32::from(engine.get())).unwrap_or(0);
                    if row.suspended || (row.engine_mask & bit) == 0 {
                      out_li.push(InvalidationKey::OrgRevoked { org_id, engine });
                      revoked = true;
                    }
                  }
                  if !revoked {
                    out_li.push(InvalidationKey::Org { org_id });
                  }
                }
                Err(err) => {
                  log::warn!(
                    "corrupt TENANT SROW payload in CDC for org {}; revoking all engines fail-closed: {err}",
                    org_id.get()
                  );
                  for engine in EngineId::CORE {
                    out_li.push(InvalidationKey::OrgRevoked { org_id, engine });
                  }
                }
              },
            }
          } else {
            out_li.push(InvalidationKey::Org { org_id });
          }
        } else {
          out_li.push(InvalidationKey::All);
        }
      }
      return;
    }
    Err(err) => {
      log::warn!(
        "corrupt R03 control-plane CDC key (len={}); invalidating all caches fail-closed: {err}",
        key.len()
      );
      out_li.push(InvalidationKey::All);
      return;
    }
    Ok(None) => {}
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
  let mut row_scratch = RowScratch::new();
  // Walk backwards so each coalesced invalidation stays at its last commit
  // timestamp, keeping `out_li` monotonically ordered by `commit_ts`.
  for change in change_li.iter().rev() {
    scratch.clear();
    push_change_invalidation_li(change, &mut row_scratch, &mut scratch);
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

/// Control-plane `anydb_rel_sys` tables projected onto tenant invalidations.
const REL_SYS_CONTROL_TABLES: [SpiTableId; 8] = [
  sys_table_id::TENANT,
  sys_table_id::PRINCIPAL,
  sys_table_id::CREDENTIAL,
  sys_table_id::RESOURCE,
  sys_table_id::GRANT,
  sys_table_id::PRINCIPAL_PG,
  sys_table_id::PRINCIPAL_MEMBER,
  sys_table_id::DATABASE_EXT,
];

/// Logical key ranges scanned by the control-plane feed.
///
/// The ranges are sorted and disjoint:
/// - R03 colocated tenant domain `[b"s", b"t")` carrying sharded `anydb_rel_sys`
///   tenant, principal, credential, resource, grant and extension tables
/// - R03 non-colocated control-plane tables (`b't' || u64_be(table_id)`)
/// - legacy catalog metadata prefix and the four coordination tables that carry
///   cross-node wakeups (`SYS_NODE_LEASE`, `SYS_ADVISORY_LOCK`, `SYS_CANCEL_SIGNAL`,
///   `SYS_AUTOID`) while skipping high-frequency lease, job and stats tables.
pub(crate) fn sys_meta_range() -> Vec<KeyRange> {
  let mut range_li = Vec::with_capacity(1 + REL_SYS_CONTROL_TABLES.len() + 5);
  range_li.push(rel_colocated_domain_range());
  for table in REL_SYS_CONTROL_TABLES {
    if let Ok(range) = rel_table_range(false, &[], table) {
      range_li.push(range);
    }
  }
  range_li.extend([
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
  ]);
  range_li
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
