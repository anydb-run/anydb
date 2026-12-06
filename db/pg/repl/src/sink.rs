//! Outbound `pgoutput` sink driven by the shared `engine/cdc` change stream.
//!
//! [`PgReplSink`] is the concrete [`ReplSinkSpi`] client of `anydb_cdc`: it
//! consumes an already ordered, old-value-complete `LogicalBatch` and encodes
//! `pgoutput` v1-v4 frames. Ordering, the `OldValueCache` fallback and the
//! anti-loop `txn_source` filter stay in `engine/cdc`; this module only keeps
//! the PostgreSQL wire rules, the slot lease and its GC barrier watermark.

use std::{collections::VecDeque, rc::Rc};

use anydb_base::{ColId, EngineKind, TimeoutBudget, Tso, now_us};
use anydb_catalog::{GeneratedKind, ReplicaIdentity, TableMeta};
use anydb_cdc::{origin_of, service_id_wide};
use anydb_engine_spi::{CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, ReplSinkSpi};
use anydb_kv::{CdcEvent, CdcOp};
use anydb_pg_err::OidMap;
use anydb_pg_proto::{OldTuple, PgOutputMsg, PgOutputVersion, ReplMsg};
use anydb_store::decode_row;
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  backend::{
    ChangeBatch, MetaEvent, ReplBackend, ReplConfig, ReplWrite, in_scope, parse_event_key,
  },
  command::Origin,
  error::{Error, Result},
  lsn::{LsnTsoCodec, tso_physical_ms},
  pgoutput::{self, TypeAnnouncer},
  slot::{SlotState, safe_point, slot_key},
  snapshot::snapshot_key,
};

/// Zero scope key used when a Mode B table has no `_scope_id`.
const NO_SCOPE: u64 = 0;

/// Upper bound of every per-stream descriptor cache.
const CACHE_LIMIT: usize = 4096;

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
  ext_array_li: Vec<bool>,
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
  mode_map: HashMap<i64, bool>,
  type_cache: TypeAnnouncer,
  retired_map: HashMap<(i64, u64), u64>,
  queued: VecDeque<Vec<u8>>,
  pending_byte_cnt: usize,
  last_commit_ts: u64,
  last_keepalive_lsn: u64,
  last_keepalive_ms: u64,
  last_maintain_ms: u64,
  min_unflushed: Option<u64>,
  pending_begin: Option<(u64, u64)>,
  begun_commit_ts: Option<u64>,
  open_commit_ts: Option<u64>,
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
      mode_map: HashMap::new(),
      type_cache: TypeAnnouncer::new(),
      retired_map: HashMap::new(),
      queued: VecDeque::new(),
      pending_byte_cnt: 0,
      last_commit_ts,
      last_keepalive_lsn: LsnTsoCodec::commit_lsn(last_commit_ts),
      last_keepalive_ms: 0,
      last_maintain_ms: 0,
      min_unflushed: None,
      pending_begin: None,
      begun_commit_ts: None,
      open_commit_ts: None,
      binary: setup.binary,
      streaming: setup.streaming.is_streaming(),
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

  /// Starts the transaction `commit_ts`.
  ///
  /// `Begin` is deferred until the first in-scope row or truncate actually
  /// passes filtering, so a stream never emits empty transactions for foreign
  /// tenants or metadata-only events.
  pub fn begin_txn(&mut self, commit_ts: u64, start_ts: u64) -> Result<()> {
    LsnTsoCodec::assert_commit_ts(commit_ts)?;
    if self.pending_begin.is_some() || self.begun_commit_ts.is_some() {
      return Err(Error::Protocol(
        "nested replication transaction begin".into(),
      ));
    }
    self.pending_begin = Some((commit_ts, start_ts));
    Ok(())
  }

  /// Queues the deferred `Begin` of `commit_ts`.
  fn ensure_begin(&mut self, commit_ts: u64) -> Result<()> {
    if self.begun_commit_ts == Some(commit_ts) {
      return Ok(());
    }
    let Some((pending_ts, start_ts)) = self.pending_begin else {
      return Err(Error::Protocol(
        "row emitted outside a replication transaction".into(),
      ));
    };
    if pending_ts != commit_ts {
      return Err(Error::Protocol(
        "row commit timestamp differs from its transaction".into(),
      ));
    }
    self.pending_begin = None;
    self.begun_commit_ts = Some(commit_ts);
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

  /// Closes the transaction with its `Commit` message when `Begin` was sent.
  pub fn commit_txn(&mut self, commit_ts: u64) -> Result<()> {
    if let Some(begun) = self.begun_commit_ts
      && begun != commit_ts
    {
      return Err(Error::Protocol(
        "commit timestamp differs from the open transaction".into(),
      ));
    }
    if self.begun_commit_ts.is_some() {
      self.queue_msg(
        commit_ts,
        &PgOutputMsg::Commit {
          flag: 0,
          commit_lsn: LsnTsoCodec::commit_lsn(commit_ts),
          end_lsn: LsnTsoCodec::end_lsn(commit_ts),
          commit_time: LsnTsoCodec::commit_time_micro(commit_ts),
        },
      )?;
    }
    self.pending_begin = None;
    self.begun_commit_ts = None;
    self.min_unflushed = None;
    self.last_commit_ts = self.last_commit_ts.max(commit_ts);
    Ok(())
  }

  /// Drops the deferred or partially emitted transaction `commit_ts`.
  fn abandon_txn(&mut self, commit_ts: u64) {
    if self.pending_begin.is_some_and(|(ts, _)| ts == commit_ts) {
      self.pending_begin = None;
    }
    if self.begun_commit_ts == Some(commit_ts) {
      self.begun_commit_ts = None;
    }
    self.min_unflushed = None;
    if self.open_commit_ts == Some(commit_ts) {
      self.open_commit_ts = None;
    }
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
        let target_scope = new_scope_id.or(*old_scope_id);
        let Some(relation) = self.relation(*phys_table_id, target_scope).await? else {
          return Ok(());
        };
        if !in_scope(&relation.meta, self.cfg.tenant_id, self.cfg.db_id)
          || !self.is_published(relation.meta.pg_oid)
        {
          return Ok(());
        }
        self.ensure_begin(commit_ts)?;
        if let Some(scope_id) = old_scope_id {
          self.retire_scope(*phys_table_id, *scope_id, commit_ts);
          let key = (*phys_table_id, *scope_id);
          self.relation_map.remove(&key);
          self.relation_sent.remove(&key);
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
    let Some(event_key) = parse_event_key(change.key) else {
      return Ok(());
    };
    let Some((scope, relation)) = self
      .resolve_event(event_key.phys_table_id, event_key.scope_id)
      .await?
    else {
      return Ok(());
    };
    let meta = &relation.meta;
    if !in_scope(meta, self.cfg.tenant_id, self.cfg.db_id) || !self.is_published(meta.pg_oid) {
      return Ok(());
    }
    let expected_scope = (scope != NO_SCOPE).then_some(scope);
    if meta.scope_id.map(|scope| scope.get()) != expected_scope {
      // A Mode A table belongs to exactly one scope; events from another tenant
      // share the physical template but never its publication.
      return Ok(());
    }
    if self.is_retired(event_key.phys_table_id, scope, commit_ts) {
      return Ok(());
    }
    match change.op {
      RowOp::Insert => {}
      RowOp::Update | RowOp::Delete if !has_identity(meta) => {
        return Err(Error::Protocol(format!(
          "cannot replicate {} on a table without a replica identity",
          if change.op == RowOp::Delete {
            "DELETE"
          } else {
            "UPDATE"
          }
        )));
      }
      RowOp::Update | RowOp::Delete => {}
    }
    let projection = &relation.projection_li;
    let new_payload = if change.op == RowOp::Delete {
      None
    } else {
      let raw = change
        .value
        .ok_or_else(|| Error::Protocol("insert or update carries no after-image".into()))?;
      let value_li =
        decode_row(raw, projection, meta).map_err(|err| Error::Backend(err.to_string()))?;
      Some(pgoutput::encode_row_cell_with(
        &value_li,
        self.binary,
        &relation.ext_array_li,
      )?)
    };
    let old_payload = match change.op {
      RowOp::Insert => None,
      RowOp::Update | RowOp::Delete => {
        // `engine/cdc` already resolved the before-image through its
        // `OldValueCache` and point-lookup fallback, so the batch is complete.
        let raw = change
          .old_value
          .ok_or_else(|| Error::Protocol("update is missing its previous row".into()))?;
        let value_li =
          decode_row(raw, projection, meta).map_err(|err| Error::Backend(err.to_string()))?;
        Some(pgoutput::encode_row_cell_with(
          &value_li,
          self.binary,
          &relation.ext_array_li,
        )?)
      }
    };
    self.ensure_begin(commit_ts)?;
    self.ensure_relation(commit_ts, event_key.phys_table_id, scope, &relation)?;
    let old_payload = old_payload.unwrap_or_default();
    let new_payload = new_payload.unwrap_or_default();
    // The key projection is built only for a `'K'` old tuple, and it outlives
    // the wire view borrowing it.
    let key_cell_li = (change.op != RowOp::Insert
      && meta.replica_identity != ReplicaIdentity::Full)
      .then(|| key_payload(&relation.key_index_li, &old_payload));
    let message = match change.op {
      RowOp::Insert => PgOutputMsg::Insert {
        stream_xid: None,
        rel_id: meta.pg_oid,
        tuple: pgoutput::tuple_data_mixed(&new_payload),
      },
      RowOp::Update => {
        let old = if meta.replica_identity == ReplicaIdentity::Full {
          OldTuple::Full(pgoutput::tuple_data_mixed(&old_payload))
        } else {
          OldTuple::Key(pgoutput::tuple_data_mixed(
            key_cell_li.as_deref().unwrap_or(&[]),
          ))
        };
        PgOutputMsg::Update {
          stream_xid: None,
          rel_id: meta.pg_oid,
          old: Some(old),
          tuple: pgoutput::tuple_data_mixed(&new_payload),
        }
      }
      RowOp::Delete => {
        let old = if meta.replica_identity == ReplicaIdentity::Full {
          OldTuple::Full(pgoutput::tuple_data_mixed(&old_payload))
        } else {
          OldTuple::Key(pgoutput::tuple_data_mixed(
            key_cell_li.as_deref().unwrap_or(&[]),
          ))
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

  /// Resolves a row key to its scope and descriptor, distinguishing Mode A and
  /// Mode B through the catalog rather than the first handle byte alone.
  async fn resolve_event(
    &mut self,
    phys_table_id: i64,
    scope_candidate: Option<u64>,
  ) -> Result<Option<(u64, Rc<CachedRelation>)>> {
    if let Some(shared) = self.mode_map.get(&phys_table_id).copied() {
      if shared {
        let Some(scope) = scope_candidate else {
          return Ok(None);
        };
        let Some(relation) = self.relation(phys_table_id, Some(scope)).await? else {
          return Ok(None);
        };
        return Ok(Some((scope, relation)));
      }
      let Some(relation) = self.relation(phys_table_id, None).await? else {
        return Ok(None);
      };
      return Ok(Some((NO_SCOPE, relation)));
    }
    if let Some(scope) = scope_candidate
      && let Some(relation) = self.relation(phys_table_id, Some(scope)).await?
    {
      return Ok(Some((scope, relation)));
    }
    if let Some(relation) = self.relation(phys_table_id, None).await? {
      return Ok(Some((NO_SCOPE, relation)));
    }
    Ok(None)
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
        if self.schema_map.len() >= CACHE_LIMIT {
          self.schema_map.clear();
        }
        self.schema_map.insert(schema_id, schema.clone());
        schema
      }
    };
    let projected: Vec<&anydb_catalog::ColumnMeta> = meta
      .column_li
      .iter()
      .filter(|column| !column.dropped && column.attgenerated == GeneratedKind::None)
      .collect();
    let projection_li: Vec<ColId> = projected.iter().map(|column| column.col_id).collect();
    let ext_array_li: Vec<bool> = projected
      .iter()
      .map(|column| column.elem_type.is_some_and(OidMap::is_extension))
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
      ext_array_li,
    });
    if self.relation_map.len() >= CACHE_LIMIT {
      self.relation_map.clear();
    }
    self.relation_map.insert(key, Rc::clone(&relation));
    let shared = scope_id.is_some();
    if self.mode_map.len() >= CACHE_LIMIT {
      self.mode_map.clear();
    }
    self.mode_map.insert(phys_table_id, shared);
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
    if self.relation_sent.contains(&key) {
      return Ok(());
    }
    if self.relation_sent.len() >= CACHE_LIMIT {
      self.relation_sent.clear();
    }
    self.relation_sent.insert(key);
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
    if self.retired_map.len() >= CACHE_LIMIT {
      self.retired_map.clear();
    }
    self
      .retired_map
      .insert((phys_table_id, scope_id), truncate_ts);
  }

  /// Whether an event targets a scope already retired by truncate.
  fn is_retired(&self, phys_table_id: i64, scope_id: u64, commit_ts: u64) -> bool {
    self
      .retired_map
      .get(&(phys_table_id, scope_id))
      .is_some_and(|truncate_ts| commit_ts >= *truncate_ts)
  }

  /// Queues one `pgoutput` message as an `XLogData` frame.
  ///
  /// The `'w'` header and the message body are written into one buffer, so the
  /// payload is never copied between a scratch vector and the frame.
  fn queue_msg(&mut self, commit_ts: u64, message: &PgOutputMsg<'_>) -> Result<()> {
    let mut body = Vec::with_capacity(34);
    body.push(b'w');
    body.extend_from_slice(&LsnTsoCodec::commit_lsn(commit_ts).to_be_bytes());
    body.extend_from_slice(&LsnTsoCodec::end_lsn(commit_ts).to_be_bytes());
    body.extend_from_slice(&LsnTsoCodec::now_micro().to_be_bytes());
    message
      .encode(self.version, &mut body)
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

  /// Queues a keepalive when the transaction watermark moved or the lease needs
  /// a heartbeat.
  ///
  /// An idle stream still emits a `reply_requested` heartbeat every third of the
  /// lease TTL, which keeps both the PostgreSQL `wal_sender_timeout` and the
  /// slot lease fresh without any committed transaction.
  pub fn queue_keepalive(&mut self) -> Result<bool> {
    let now_ms = now_ms();
    let interval = (self.cfg.lease_ttl_ms / 3).max(1);
    let periodic = now_ms.saturating_sub(self.last_keepalive_ms) >= interval;
    let wal_end = self.safe_wal_end()?;
    if wal_end <= self.last_keepalive_lsn && !periodic {
      return Ok(false);
    }
    self.emit_keepalive(wal_end, periodic)?;
    Ok(true)
  }

  /// Emits one keepalive immediately, for example after a subscriber asked for
  /// an immediate reply.
  fn emit_keepalive(&mut self, wal_end: u64, reply_requested: bool) -> Result<()> {
    let frame = ReplMsg::PrimaryKeepalive {
      wal_end,
      send_time: LsnTsoCodec::now_micro(),
      reply_requested,
    };
    let mut body = Vec::with_capacity(18);
    frame
      .encode(&mut body)
      .map_err(|err| Error::Protocol(err.to_string()))?;
    self.last_keepalive_lsn = self.last_keepalive_lsn.max(wal_end);
    self.last_keepalive_ms = now_ms();
    self.push_body(body)
  }

  /// Safe `wal_end` that never acknowledges an in-flight transaction.
  fn safe_wal_end(&self) -> Result<u64> {
    let safe_ts = match self.min_unflushed {
      Some(unflushed) => LsnTsoCodec::lsn_to_commit_ts(LsnTsoCodec::keepalive_wal_end(unflushed)?)?,
      None => self.last_commit_ts,
    };
    Ok(LsnTsoCodec::commit_lsn(safe_ts))
  }

  /// Renews the slot lease and PD safe point at most once per third of the TTL.
  ///
  /// The check itself is allocation- and RPC-free, so an idle 10 ms poll loop no
  /// longer issues a TiKV `Get` per tick.
  pub async fn maintain(&mut self) -> Result<()> {
    let interval = (self.cfg.lease_ttl_ms / 3).max(1);
    let wall_ms = now_ms();
    if wall_ms.saturating_sub(self.last_maintain_ms) < interval {
      return Ok(());
    }
    let tso = self.backend.current_tso().await?;
    let now_ms = tso_physical_ms(tso);
    self.last_maintain_ms = wall_ms;
    let Some(raw) = self.backend.get(&self.slot_key).await? else {
      return Err(Error::SlotMissing(self.slot.name.clone()));
    };
    let persisted = SlotState::decode(&raw)?;
    self.check_fence(&persisted)?;
    self
      .slot
      .renew(self.slot.lease_epoch, now_ms, self.cfg.lease_ttl_ms)?;
    self
      .backend
      .update_service_safe_point(
        &self.service_id,
        safe_point(self.slot.confirmed_commit_ts),
        self.cfg.safe_point_ttl_s,
      )
      .await?;
    let encoded = self.slot.encode();
    if !self
      .backend
      .compare_and_put(&self.slot_key, Some(&raw), &encoded)
      .await?
    {
      return self.fenced_error().await;
    }
    Ok(())
  }

  /// Fails when another worker replaced this stream's lease.
  fn check_fence(&self, persisted: &SlotState) -> Result<()> {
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

  /// Builds a fencing error from the freshly persisted epoch.
  async fn fenced_error(&self) -> Result<()> {
    let persisted_epoch = match self.backend.get(&self.slot_key).await? {
      Some(raw) => SlotState::decode(&raw).map_or(0, |state| state.lease_epoch),
      None => 0,
    };
    Err(Error::LeaseFenced(
      self.slot.name.clone(),
      self.slot.lease_epoch,
      persisted_epoch,
    ))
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
    if self.slot.temporary {
      // A temporary slot never outlives its stream; remove both rows and the
      // PD GC barrier in one guarded transaction.
      let snapshot = snapshot_key(
        self.cfg.tenant_id.get(),
        self.cfg.db_id.get(),
        &self.slot.name,
      );
      let write_li = [
        ReplWrite::Delete {
          key: self.slot_key.clone(),
        },
        ReplWrite::Delete { key: snapshot },
      ];
      let guard_li = [(self.slot_key.clone(), Some(raw))];
      self.backend.write_atomic(&guard_li, &write_li).await?;
      self
        .backend
        .update_service_safe_point(&self.service_id, 0, -1)
        .await?;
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

  /// Applies one subscriber feedback frame.
  pub async fn on_standby_status(&mut self, data: &[u8]) -> Result<()> {
    let message = ReplMsg::parse(data).map_err(|err| Error::Protocol(err.to_string()))?;
    match message {
      ReplMsg::StandbyStatusUpdate {
        flush_lsn,
        reply_requested,
        ..
      } => {
        self.confirm(flush_lsn).await?;
        if reply_requested {
          let wal_end = self.safe_wal_end()?;
          self.emit_keepalive(wal_end, true)?;
        }
        Ok(())
      }
      // Hot-standby feedback is meaningful only to a physical standby; consuming
      // it keeps a standard PostgreSQL 19 subscriber connected.
      ReplMsg::HotStandbyFeedback { .. } => Ok(()),
      _ => Err(Error::Protocol(
        "expected StandbyStatusUpdate or HotStandbyFeedback".into(),
      )),
    }
  }

  /// Persists a confirmed flush position and renews the PD safe point.
  async fn confirm(&mut self, flush_lsn: u64) -> Result<()> {
    let Some(raw) = self.backend.get(&self.slot_key).await? else {
      return Err(Error::SlotMissing(self.slot.name.clone()));
    };
    let persisted = SlotState::decode(&raw)?;
    self.check_fence(&persisted)?;
    let flush_ts = LsnTsoCodec::lsn_to_commit_ts(flush_lsn)?;
    if flush_ts > self.last_commit_ts {
      return Err(Error::Protocol(
        "subscriber confirmed a position that was never sent".into(),
      ));
    }
    self.slot.acknowledge(flush_lsn)?;
    // Lease expiry must follow the globally monotonic PD clock, not this
    // node's wall clock.
    let tso = self.backend.current_tso().await?;
    self.slot.renew(
      self.slot.lease_epoch,
      tso_physical_ms(tso),
      self.cfg.lease_ttl_ms,
    )?;
    let confirmed = self.slot.confirmed_commit_ts;
    let encoded = self.slot.encode();
    if !self
      .backend
      .compare_and_put(&self.slot_key, Some(&raw), &encoded)
      .await?
    {
      return self.fenced_error().await;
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

  async fn encode_batch<'b>(
    &mut self,
    batch: &'b LogicalBatch<'b>,
    _timeout: TimeoutBudget,
    abort: &'b AbortToken,
  ) -> anydb_base::Result<Option<Vec<Vec<u8>>>> {
    if abort.is_aborted() {
      return Ok(None);
    }
    if batch.engine != Self::ENGINE {
      return Err(Error::Protocol("logical batch belongs to another engine".into()).into());
    }
    let mutation_li = batch.mutation_li;
    let resolved_ts = batch.resolved_ts.get();
    let mut index = 0_usize;
    let mut txn_frame_base = 0_usize;
    while index < mutation_li.len() {
      let commit_ts = mutation_li[index].commit_ts.get();
      let start_ts = mutation_li[index].start_ts.get();
      if self.open_commit_ts != Some(commit_ts) {
        if let Some(open) = self.open_commit_ts {
          self.commit_txn(open)?;
        }
        self.begin_txn(commit_ts, start_ts)?;
        self.open_commit_ts = Some(commit_ts);
        txn_frame_base = self.queued.len();
      }
      while index < mutation_li.len() && mutation_li[index].commit_ts.get() == commit_ts {
        let change = RowChange::from_mutation(&mutation_li[index]);
        self.apply_row(commit_ts, &change).await?;
        index += 1;
        if abort.is_aborted() {
          // Roll back the half-applied transaction: drop its uncommitted
          // frames and never emit `Commit` for it.
          self.truncate_queued(txn_frame_base);
          self.abandon_txn(commit_ts);
          return Ok(self.take_queued());
        }
      }
    }
    // A transaction whose commit is still below the resolved watermark is
    // complete; one that reaches it may continue in the next batch, so key the
    // open transaction by `commit_ts` and emit `Commit` exactly once.
    if let Some(open) = self.open_commit_ts
      && open <= resolved_ts
    {
      self.commit_txn(open)?;
      self.open_commit_ts = None;
    }
    Ok(self.take_queued())
  }

  async fn ack_watermark(
    &mut self,
    confirmed_ts: Tso,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> anydb_base::Result<()> {
    let flush_lsn = LsnTsoCodec::commit_lsn(confirmed_ts.get());
    self.confirm(flush_lsn).await?;
    Ok(())
  }
}

impl<B: ReplBackend> PgReplSink<B> {
  /// Drops queued frames above `base` and releases their byte budget.
  fn truncate_queued(&mut self, base: usize) {
    while self.queued.len() > base {
      if let Some(body) = self.queued.pop_back() {
        self.pending_byte_cnt = self.pending_byte_cnt.saturating_sub(body.len());
      }
    }
  }

  /// Drains every queued frame into the SPI result.
  fn take_queued(&mut self) -> Option<Vec<Vec<u8>>> {
    let mut frame_li = Vec::with_capacity(self.queued.len());
    while let Some(body) = self.pop_queued() {
      frame_li.push(body);
    }
    (!frame_li.is_empty()).then_some(frame_li)
  }
}

/// Whether a table exposes any replica identity column.
fn has_identity(meta: &TableMeta) -> bool {
  meta.replica_identity == ReplicaIdentity::Full || !pgoutput::key_col_li(meta).is_empty()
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

/// Current Unix milliseconds.
#[inline]
fn now_ms() -> u64 {
  u64::try_from(now_us()).unwrap_or(0) / 1_000
}
