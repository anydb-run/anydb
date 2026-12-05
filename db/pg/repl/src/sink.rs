//! Outbound `pgoutput` sink driven by the shared `engine/cdc` change stream.
//!
//! [`PgReplSink`] is the concrete [`ReplSinkSpi`] client of `anydb_cdc`: it
//! consumes an already ordered, old-value-complete `LogicalBatch` and encodes
//! `pgoutput` v1-v4 frames. Ordering, the `OldValueCache` fallback and the
//! anti-loop `txn_source` filter stay in `engine/cdc`; this module only keeps
//! the PostgreSQL wire rules, the slot lease and its GC barrier
//! watermark.

use std::{collections::VecDeque, io::Error as IoError, rc::Rc};

use anydb_base::{ColId, EngineKind, Error as BaseError, Result as BaseResult, Tso};
use anydb_catalog::{ReplicaIdentity, TableMeta};
use anydb_cdc::{origin_of, service_id_wide};
use anydb_engine_spi::{CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, ReplSinkSpi};
use anydb_kv::{CdcEvent, CdcOp};
use anydb_pg_proto::{OldTuple, PgOutputMsg, PgOutputVersion, ReplMsg};
use anydb_store::decode_row;
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  backend::{ChangeBatch, MetaEvent, ReplBackend, ReplConfig, in_scope, parse_event_key},
  command::Origin,
  error::{Error, Result},
  lsn::{LsnTsoCodec, now_stamp},
  pgoutput::{self, TypeAnnouncer},
  slot::{SlotState, safe_point, slot_key},
};

/// Zero scope key used when a Mode B table has no `_scope_id`.
const NO_SCOPE: u64 = 0;

/// PostgreSQL row operation carried by one logical mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowOp {
  /// A new row.
  Insert,
  /// A row replacing an existing one.
  Update,
  /// A removed row.
  Delete,
}

/// One row-level change borrowed from a CDC mutation or event.
#[derive(Debug, Clone, Copy)]
pub struct RowChange<'a> {
  /// Insert, update or delete.
  pub op: RowOp,
  /// Logical row key.
  pub key: &'a [u8],
  /// After-image for an insert or update.
  pub value: Option<&'a [u8]>,
  /// Before-image when the CDC pipeline supplied one.
  pub old_value: Option<&'a [u8]>,
  /// Anti-loop origin tag.
  pub origin: CdcOrigin,
}

impl<'a> RowChange<'a> {
  /// Projects one owned CDC event.
  #[must_use]
  pub fn from_event(event: &'a CdcEvent) -> Self {
    let op = match event.op {
      CdcOp::Insert => RowOp::Insert,
      CdcOp::Update => RowOp::Update,
      CdcOp::Delete => RowOp::Delete,
    };
    Self {
      op,
      key: &event.key,
      value: (op != RowOp::Delete).then_some(event.value.as_slice()),
      old_value: event.old_value.as_deref(),
      origin: origin_of(event.txn_source),
    }
  }

  /// Projects one shared `engine/cdc` mutation.
  #[must_use]
  pub fn from_mutation(mutation: &'a LogicalMutation<'a>) -> Self {
    let op = match (mutation.op, mutation.old_value) {
      (ChangeOp::Delete, _) => RowOp::Delete,
      (ChangeOp::Put, Some(_)) => RowOp::Update,
      (ChangeOp::Put, None) => RowOp::Insert,
    };
    Self {
      op,
      key: mutation.key,
      value: mutation.value,
      old_value: mutation.old_value,
      origin: mutation.origin,
    }
  }
}

/// One cached relation descriptor with its schema and projections.
#[derive(Debug)]
struct CachedRelation {
  meta: TableMeta,
  schema: String,
  projection_li: Vec<ColId>,
  key_index_li: Vec<usize>,
}

/// A Mode A scope retired by truncate.
#[derive(Debug, Clone, Copy)]
struct RetiredScope {
  phys_table_id: i64,
  scope_id: u64,
  truncate_ts: u64,
}

/// Outbound PostgreSQL replication sink bound to one slot and session.
pub struct PgReplSink<B: ReplBackend> {
  backend: B,
  cfg: ReplConfig,
  slot_key: Vec<u8>,
  slot: SlotState,
  service_id: String,
  version: PgOutputVersion,
  origin: Origin,
  publication_oid_li: Option<Vec<u32>>,
  relation_map: HashMap<(i64, u64), Rc<CachedRelation>>,
  relation_sent: HashSet<(i64, u64)>,
  schema_map: HashMap<u64, String>,
  type_cache: TypeAnnouncer,
  retired_scope_li: Vec<RetiredScope>,
  queued: VecDeque<Vec<u8>>,
  pending_byte_cnt: usize,
  last_commit_ts: u64,
  last_keepalive_lsn: u64,
  min_unflushed: Option<u64>,
  binary: bool,
  streaming: bool,
  two_phase: bool,
  logical_message: bool,
}

impl<B: ReplBackend> PgReplSink<B> {
  /// Creates a sink continuing `slot` with the negotiated stream options.
  #[must_use]
  pub fn new(backend: B, cfg: ReplConfig, slot: SlotState, setup: crate::StreamSetup) -> Self {
    let slot_key = slot_key(cfg.tenant_id.get(), cfg.db_id.get(), &slot.name);
    let service_id = service_id_wide(backend.keyspace_id(), EngineKind::Pg, slot.slot_id);
    let last_commit_ts = slot.confirmed_commit_ts;
    Self {
      backend,
      cfg,
      slot_key,
      slot,
      service_id,
      version: setup.version,
      origin: setup.origin,
      publication_oid_li: setup.publication_oid_li,
      relation_map: HashMap::new(),
      relation_sent: HashSet::new(),
      schema_map: HashMap::new(),
      type_cache: TypeAnnouncer::new(),
      retired_scope_li: Vec::new(),
      queued: VecDeque::new(),
      pending_byte_cnt: 0,
      last_commit_ts,
      last_keepalive_lsn: LsnTsoCodec::commit_lsn(last_commit_ts),
      min_unflushed: None,
      binary: setup.binary,
      streaming: setup.streaming,
      two_phase: setup.two_phase,
      logical_message: setup.logical_message,
    }
  }

  /// Confirmed position of the slot.
  #[inline]
  pub const fn slot(&self) -> &SlotState {
    &self.slot
  }

  /// Whether streaming transactions were negotiated.
  #[inline]
  pub const fn streaming(&self) -> bool {
    self.streaming
  }

  /// Whether two-phase messages were negotiated.
  #[inline]
  pub const fn two_phase(&self) -> bool {
    self.two_phase
  }

  /// Whether logical decoding messages were requested.
  #[inline]
  pub const fn logical_message(&self) -> bool {
    self.logical_message
  }

  /// Number of encoded frames waiting to reach the socket.
  #[inline]
  pub fn queued_cnt(&self) -> usize {
    self.queued.len()
  }

  /// Pops one encoded `CopyData` body and releases its buffer budget.
  pub fn pop_queued(&mut self) -> Option<Vec<u8>> {
    let body = self.queued.pop_front()?;
    self.pending_byte_cnt = self.pending_byte_cnt.saturating_sub(body.len());
    Some(body)
  }

  /// Polls the backend for the next ordered change batch.
  pub async fn poll_batch(&mut self, checkpoint_ts: u64) -> Result<Option<ChangeBatch>> {
    self.backend.poll(checkpoint_ts).await
  }

  /// Starts the `Begin` message of one transaction.
  pub fn begin_txn(&mut self, commit_ts: u64, start_ts: u64) -> Result<()> {
    LsnTsoCodec::assert_commit_ts(commit_ts)?;
    self.min_unflushed = Some(commit_ts);
    self.queue_msg(
      commit_ts,
      &PgOutputMsg::Begin {
        final_lsn: LsnTsoCodec::begin_final_lsn(commit_ts),
        commit_time: LsnTsoCodec::commit_time_micro(commit_ts),
        xid: transaction_id(start_ts, commit_ts),
      },
    )
  }

  /// Closes the transaction with its `Commit` message.
  pub fn commit_txn(&mut self, commit_ts: u64) -> Result<()> {
    self.queue_msg(
      commit_ts,
      &PgOutputMsg::Commit {
        flag: 0,
        commit_lsn: LsnTsoCodec::commit_lsn(commit_ts),
        end_lsn: LsnTsoCodec::end_lsn(commit_ts),
        commit_time: LsnTsoCodec::commit_time_micro(commit_ts),
      },
    )?;
    self.min_unflushed = None;
    self.last_commit_ts = self.last_commit_ts.max(commit_ts);
    Ok(())
  }

  /// Applies one metadata change.
  pub async fn apply_meta(&mut self, commit_ts: u64, meta: &MetaEvent) -> Result<()> {
    match meta {
      MetaEvent::Relation {
        phys_table_id,
        scope_id,
        ..
      } => {
        let key = (*phys_table_id, scope_id.unwrap_or(NO_SCOPE));
        self.relation_map.remove(&key);
        self.relation_sent.remove(&key);
      }
      MetaEvent::Truncate {
        phys_table_id,
        old_scope_id,
        new_scope_id,
        cascade,
        restart_identity,
        ..
      } => {
        if let Some(scope_id) = old_scope_id {
          self.retire_scope(*phys_table_id, *scope_id, commit_ts);
          let key = (*phys_table_id, *scope_id);
          self.relation_map.remove(&key);
          self.relation_sent.remove(&key);
        }
        // Resolve the surviving descriptor so a truncate of a foreign tenant
        // never reaches the wire and the subscriber always has the matching
        // `Relation` and `Type` messages before the `Truncate`.
        let target_scope = new_scope_id.or(*old_scope_id);
        let Some(relation) = self.relation(*phys_table_id, target_scope).await? else {
          return Ok(());
        };
        if !in_scope(&relation.meta, self.cfg.tenant_id, self.cfg.db_id)
          || !self.is_published(relation.meta.pg_oid)
        {
          return Ok(());
        }
        let scope = target_scope.unwrap_or(NO_SCOPE);
        self.ensure_relation(commit_ts, *phys_table_id, scope, &relation)?;
        self.queue_msg(
          commit_ts,
          &pgoutput::truncate(&[relation.meta.pg_oid], *cascade, *restart_identity),
        )?;
      }
    }
    Ok(())
  }

  /// Applies one row-level change.
  pub async fn apply_row(&mut self, commit_ts: u64, change: &RowChange<'_>) -> Result<()> {
    if self.origin == Origin::None && change.origin.is_replica() {
      return Ok(());
    }
    let event_key = parse_event_key(change.key)?;
    let scope = event_key.scope_id.unwrap_or(NO_SCOPE);
    if self.is_retired(event_key.phys_table_id, scope, commit_ts) {
      return Ok(());
    }
    let Some(relation) = self
      .relation(event_key.phys_table_id, event_key.scope_id)
      .await?
    else {
      return Ok(());
    };
    let meta = &relation.meta;
    if !in_scope(meta, self.cfg.tenant_id, self.cfg.db_id) || !self.is_published(meta.pg_oid) {
      return Ok(());
    }
    if meta.scope_id.map(|scope| scope.get()) != event_key.scope_id {
      // A Mode A table belongs to exactly one scope; events from another tenant
      // share the physical template but never its publication.
      return Ok(());
    }
    if change.op == RowOp::Delete && meta.replica_identity == ReplicaIdentity::Nothing {
      return Err(Error::Protocol(
        "cannot replicate DELETE from a table with REPLICA IDENTITY NOTHING".into(),
      ));
    }
    self.ensure_relation(commit_ts, event_key.phys_table_id, scope, &relation)?;
    let projection = &relation.projection_li;
    let new_payload = if change.op == RowOp::Delete {
      None
    } else {
      let raw = change
        .value
        .ok_or_else(|| Error::Protocol("insert or update carries no after-image".into()))?;
      let value_li =
        decode_row(raw, projection, meta).map_err(|err| Error::Backend(err.to_string()))?;
      Some(pgoutput::encode_row_cell_li(meta, &value_li, self.binary)?)
    };
    let old_payload = match change.op {
      RowOp::Insert => None,
      RowOp::Update | RowOp::Delete if meta.replica_identity == ReplicaIdentity::Nothing => None,
      RowOp::Update | RowOp::Delete => {
        // `engine/cdc` already resolved the before-image through its
        // `OldValueCache` and point-lookup fallback, so the batch is complete.
        let raw = change
          .old_value
          .ok_or_else(|| Error::Protocol("update is missing its previous row".into()))?;
        let value_li =
          decode_row(raw, projection, meta).map_err(|err| Error::Backend(err.to_string()))?;
        Some(pgoutput::encode_row_cell_li(meta, &value_li, self.binary)?)
      }
    };
    // Payloads outlive the match so the wire message can borrow them until the
    // frame is encoded and queued.
    let old_present = old_payload.is_some() && meta.replica_identity != ReplicaIdentity::Nothing;
    let old_payload = old_payload.unwrap_or_default();
    let new_payload = new_payload.unwrap_or_default();
    let old_key_payload = key_payload(&relation.key_index_li, &old_payload);
    let message = match change.op {
      RowOp::Insert => PgOutputMsg::Insert {
        stream_xid: None,
        rel_id: meta.pg_oid,
        tuple: pgoutput::tuple_data_mixed(&new_payload),
      },
      RowOp::Update => {
        let old = old_present.then(|| {
          if meta.replica_identity == ReplicaIdentity::Full {
            OldTuple::Full(pgoutput::tuple_data_mixed(&old_payload))
          } else {
            OldTuple::Key(pgoutput::tuple_data_mixed(&old_key_payload))
          }
        });
        PgOutputMsg::Update {
          stream_xid: None,
          rel_id: meta.pg_oid,
          old,
          tuple: pgoutput::tuple_data_mixed(&new_payload),
        }
      }
      RowOp::Delete => {
        let old = if meta.replica_identity == ReplicaIdentity::Full {
          OldTuple::Full(pgoutput::tuple_data_mixed(&old_payload))
        } else {
          OldTuple::Key(pgoutput::tuple_data_mixed(&old_key_payload))
        };
        PgOutputMsg::Delete {
          stream_xid: None,
          rel_id: meta.pg_oid,
          old,
        }
      }
    };
    self.queue_msg(commit_ts, &message)
  }

  /// Loads a relation descriptor, caching it per `(table, scope)`.
  async fn relation(
    &mut self,
    phys_table_id: i64,
    scope_id: Option<u64>,
  ) -> Result<Option<Rc<CachedRelation>>> {
    let key = (phys_table_id, scope_id.unwrap_or(NO_SCOPE));
    if let Some(relation) = self.relation_map.get(&key) {
      return Ok(Some(Rc::clone(relation)));
    }
    let Some(meta) = self.backend.table(phys_table_id, scope_id).await? else {
      return Ok(None);
    };
    let schema_id = meta.schema_id.get();
    let schema = match self.schema_map.get(&schema_id) {
      Some(schema) => schema.clone(),
      None => {
        let schema = self.backend.schema_name(schema_id).await?;
        self.schema_map.insert(schema_id, schema.clone());
        schema
      }
    };
    let projection_li: Vec<ColId> = meta
      .column_li
      .iter()
      .filter(|column| !column.dropped)
      .map(|column| column.col_id)
      .collect();
    let key_li = pgoutput::key_col_li(&meta);
    let key_index_li = projection_li
      .iter()
      .enumerate()
      .filter(|(_, column)| key_li.contains(column))
      .map(|(index, _)| index)
      .collect();
    let relation = Rc::new(CachedRelation {
      meta,
      schema,
      projection_li,
      key_index_li,
    });
    self.relation_map.insert(key, Rc::clone(&relation));
    Ok(Some(relation))
  }

  /// Emits `Type` announcements and the `Relation` message once per session.
  fn ensure_relation(
    &mut self,
    commit_ts: u64,
    phys_table_id: i64,
    scope: u64,
    relation: &CachedRelation,
  ) -> Result<()> {
    let key = (phys_table_id, scope);
    if !self.relation_sent.insert(key) {
      return Ok(());
    }
    let announce_li = self.type_cache.announce_table(&relation.meta);
    for message in announce_li {
      self.queue_msg(commit_ts, &message)?;
    }
    let message = pgoutput::relation(&relation.meta, &relation.schema);
    self.queue_msg(commit_ts, &message)
  }

  /// Whether `pg_oid` belongs to the publication set.
  fn is_published(&self, pg_oid: u32) -> bool {
    self
      .publication_oid_li
      .as_ref()
      .is_none_or(|oid_li| oid_li.contains(&pg_oid))
  }

  /// Records a retired Mode A scope.
  fn retire_scope(&mut self, phys_table_id: i64, scope_id: u64, truncate_ts: u64) {
    self
      .retired_scope_li
      .retain(|entry| !(entry.phys_table_id == phys_table_id && entry.scope_id == scope_id));
    self.retired_scope_li.push(RetiredScope {
      phys_table_id,
      scope_id,
      truncate_ts,
    });
  }

  /// Whether an event targets a scope already retired by truncate.
  fn is_retired(&self, phys_table_id: i64, scope_id: u64, commit_ts: u64) -> bool {
    self.retired_scope_li.iter().any(|entry| {
      entry.phys_table_id == phys_table_id
        && entry.scope_id == scope_id
        && commit_ts >= entry.truncate_ts
    })
  }

  /// Queues one `pgoutput` message as an `XLogData` frame.
  fn queue_msg(&mut self, commit_ts: u64, message: &PgOutputMsg<'_>) -> Result<()> {
    let mut data = Vec::new();
    message
      .encode(self.version, &mut data)
      .map_err(|err| Error::Protocol(err.to_string()))?;
    self.queue_xlog(commit_ts, data)
  }

  /// Queues one `XLogData` payload under the stream buffer bound.
  fn queue_xlog(&mut self, commit_ts: u64, data: Vec<u8>) -> Result<()> {
    let frame = ReplMsg::XLogData {
      wal_start: LsnTsoCodec::commit_lsn(commit_ts),
      wal_end: LsnTsoCodec::end_lsn(commit_ts),
      send_time: LsnTsoCodec::now_micro(),
      data: &data,
    };
    let mut body = Vec::with_capacity(34 + data.len());
    frame
      .encode(&mut body)
      .map_err(|err| Error::Protocol(err.to_string()))?;
    self.push_body(body)
  }

  /// Appends one encoded payload while enforcing the 64 MiB bound.
  fn push_body(&mut self, body: Vec<u8>) -> Result<()> {
    let next = self.pending_byte_cnt.saturating_add(body.len());
    if next > self.cfg.max_buffer_len {
      return Err(Error::BufferOverflow(self.cfg.max_buffer_len));
    }
    self.pending_byte_cnt = next;
    self.queued.push_back(body);
    Ok(())
  }

  /// Queues a safe keepalive when one can be formed.
  pub fn queue_keepalive(&mut self) -> Result<bool> {
    let safe_ts = match self.min_unflushed {
      Some(unflushed) => LsnTsoCodec::lsn_to_commit_ts(LsnTsoCodec::keepalive_wal_end(unflushed)?)?,
      None => self.last_commit_ts,
    };
    let wal_end = LsnTsoCodec::commit_lsn(safe_ts);
    if wal_end <= self.last_keepalive_lsn {
      return Ok(false);
    }
    let frame = ReplMsg::PrimaryKeepalive {
      wal_end,
      send_time: LsnTsoCodec::now_micro(),
      reply_requested: false,
    };
    let mut body = Vec::with_capacity(18);
    frame
      .encode(&mut body)
      .map_err(|err| Error::Protocol(err.to_string()))?;
    self.last_keepalive_lsn = wal_end;
    self.push_body(body)?;
    Ok(true)
  }

  /// Fails when another worker replaced this stream's lease.
  pub async fn ensure_lease(&self) -> Result<()> {
    let Some(raw) = self.backend.get(&self.slot_key).await? else {
      return Err(Error::SlotMissing(self.slot.name.clone()));
    };
    let persisted = SlotState::decode(&raw)?;
    if persisted.lease_epoch != self.slot.lease_epoch
      || persisted.lease_owner != self.slot.lease_owner
    {
      return Err(Error::LeaseFenced(
        self.slot.name.clone(),
        self.slot.lease_epoch,
        persisted.lease_epoch,
      ));
    }
    Ok(())
  }

  /// Persists the slot and releases its lease, never overwriting a new owner.
  pub async fn persist_finish(&mut self) -> Result<()> {
    let Some(raw) = self.backend.get(&self.slot_key).await? else {
      return Ok(());
    };
    let persisted = SlotState::decode(&raw)?;
    if persisted.lease_epoch != self.slot.lease_epoch
      || persisted.lease_owner != self.slot.lease_owner
    {
      return Ok(());
    }
    self.slot.release();
    let encoded = self.slot.encode();
    let _ = self
      .backend
      .compare_and_put(&self.slot_key, Some(&raw), &encoded)
      .await?;
    Ok(())
  }

  /// Applies one `StandbyStatusUpdate` frame.
  pub async fn on_standby_status(&mut self, data: &[u8]) -> Result<()> {
    let message = ReplMsg::parse(data).map_err(|err| Error::Protocol(err.to_string()))?;
    let ReplMsg::StandbyStatusUpdate { flush_lsn, .. } = message else {
      return Err(Error::Protocol("expected StandbyStatusUpdate".into()));
    };
    self.confirm(flush_lsn).await
  }

  /// Persists a confirmed flush position and renews the PD safe point.
  async fn confirm(&mut self, flush_lsn: u64) -> Result<()> {
    let Some(raw) = self.backend.get(&self.slot_key).await? else {
      return Err(Error::SlotMissing(self.slot.name.clone()));
    };
    let persisted = SlotState::decode(&raw)?;
    if persisted.lease_epoch != self.slot.lease_epoch
      || persisted.lease_owner != self.slot.lease_owner
    {
      return Err(Error::LeaseFenced(
        self.slot.name.clone(),
        self.slot.lease_epoch,
        persisted.lease_epoch,
      ));
    }
    let flush_ts = LsnTsoCodec::lsn_to_commit_ts(flush_lsn)?;
    if flush_ts > self.last_commit_ts {
      return Err(Error::Protocol(
        "subscriber confirmed a position that was never sent".into(),
      ));
    }
    self.slot.acknowledge(flush_lsn)?;
    self
      .slot
      .renew(self.slot.lease_epoch, now_stamp(), self.cfg.lease_ttl_us)?;
    let confirmed = self.slot.confirmed_commit_ts;
    let encoded = self.slot.encode();
    if !self
      .backend
      .compare_and_put(&self.slot_key, Some(&raw), &encoded)
      .await?
    {
      return Err(Error::Protocol(
        "replication slot changed concurrently".into(),
      ));
    }
    self
      .backend
      .update_service_safe_point(
        &self.service_id,
        safe_point(confirmed),
        self.cfg.safe_point_ttl_s,
      )
      .await
  }
}

impl<B: ReplBackend> ReplSinkSpi for PgReplSink<B> {
  const ENGINE: EngineKind = EngineKind::Pg;

  type Frame<'a>
    = Vec<Vec<u8>>
  where
    B: 'a;

  async fn encode_batch(
    &mut self,
    batch: &LogicalBatch<'_>,
    abort: &AbortToken,
  ) -> BaseResult<Option<Vec<Vec<u8>>>> {
    if abort.is_aborted() {
      return Ok(None);
    }
    if batch.engine != Self::ENGINE {
      return Err(base_error(Error::Protocol(
        "logical batch belongs to another engine".into(),
      )));
    }
    let mutation_li = batch.mutation_li;
    let mut index = 0_usize;
    while index < mutation_li.len() {
      let commit_ts = mutation_li[index].commit_ts.get();
      let start_ts = mutation_li[index].start_ts.get();
      self.begin_txn(commit_ts, start_ts).map_err(base_error)?;
      while index < mutation_li.len() && mutation_li[index].commit_ts.get() == commit_ts {
        let change = RowChange::from_mutation(&mutation_li[index]);
        self
          .apply_row(commit_ts, &change)
          .await
          .map_err(base_error)?;
        index += 1;
        if abort.is_aborted() {
          break;
        }
      }
      self.commit_txn(commit_ts).map_err(base_error)?;
    }
    let mut frame_li = Vec::with_capacity(self.queued_cnt());
    while let Some(body) = self.pop_queued() {
      frame_li.push(body);
    }
    if frame_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(frame_li))
  }

  async fn ack_watermark(&mut self, confirmed_ts: Tso) -> BaseResult<()> {
    let flush_lsn = LsnTsoCodec::commit_lsn(confirmed_ts.get());
    self.confirm(flush_lsn).await.map_err(base_error)
  }
}

/// Maps a replication failure onto the engine SPI error surface.
fn base_error(err: Error) -> BaseError {
  BaseError::Io(IoError::other(err.to_string()))
}

/// Selects the replica-identity key columns from a full row projection.
///
/// PostgreSQL 19 `logicalrep_read_tuple` requires a `'K'` tuple to carry one
/// entry per relation column, with `'n'` on every non-key column, so the key
/// payload keeps the full width instead of collapsing to the key columns.
fn key_payload<T: Clone>(key_index_li: &[usize], payload_li: &[Option<T>]) -> Vec<Option<T>> {
  let mut out = vec![None; payload_li.len()];
  for index in key_index_li {
    if let Some(value) = payload_li.get(*index) {
      out[*index] = value.clone();
    }
  }
  out
}

/// Derives a stable 32-bit PostgreSQL transaction id.
#[inline]
fn transaction_id(start_ts: u64, commit_ts: u64) -> u32 {
  let mixed = start_ts ^ (commit_ts.rotate_left(17));
  (mixed as u32).max(1)
}
