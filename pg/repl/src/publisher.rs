//! Outbound publisher: TiKV CDC to `pgoutput` v1-v4.
//!
//! The stream merges data and metadata events in one `(commit_ts, start_ts)`
//! heap, emits a `Begin`/`Commit` pair per committed transaction, and keeps the
//! slot lease and PD service safe point current on every subscriber
//! acknowledgement. The per-stream buffer is capped at
//! [`ReplConfig::max_buffer_len`] (64 MiB by default).

use std::{collections::VecDeque, rc::Rc};

use anydb_base::ColId;
use anydb_catalog::{ReplicaIdentity, TableMeta};
use anydb_kv::{CdcEvent, CdcOp};
use anydb_pg_proto::{OldTuple, PgOutputMsg, PgOutputVersion, ReplMsg};
use anydb_pg_spi::{PgResult, ReplFrame, ReplStreamSpi};
use anydb_store::decode_row;
use hio::{Either, select};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  backend::{ChangeBatch, MetaEvent, ReplBackend, ReplConfig, in_scope, parse_event_key},
  command::Origin,
  error::{Error, Result},
  heap::ResolvedHeap,
  lsn::{LsnTsoCodec, lsn_text, now_stamp},
  pgoutput::{self, TypeAnnouncer},
  slot::{SlotState, safe_point, service_id, slot_key},
};

/// Zero scope key used when a Mode B table has no `_scope_id`.
const NO_SCOPE: u64 = 0;

/// One buffered event in publication order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum StreamItem {
  /// Committed data change.
  Data(CdcEvent),
  /// Mode A truncate or DDL invalidation.
  Meta(MetaEvent),
}

/// One cached relation descriptor with its schema and projections.
#[derive(Debug)]
struct CachedRelation {
  meta: TableMeta,
  schema: String,
  projection_li: Vec<ColId>,
  key_index_li: Vec<usize>,
}

/// One transaction whose `Begin` reached the wire but whose rows are still
/// being produced. Keeping the cursor here lets `next_frame` drain the frame
/// queue between items, so the 64 MiB bound is real backpressure instead of a
/// hard failure for large transactions.
struct TxnPending {
  commit_ts: u64,
  start_ts: u64,
  item_li: VecDeque<StreamItem>,
  begun: bool,
}

/// One step of a pending transaction.
enum TxnStep {
  Begin { commit_ts: u64, start_ts: u64 },
  Item { commit_ts: u64, item: StreamItem },
  Commit { commit_ts: u64 },
}

/// A Mode A scope retired by truncate.
#[derive(Debug, Clone, Copy)]
struct RetiredScope {
  phys_table_id: i64,
  scope_id: u64,
  truncate_ts: u64,
}

/// Negotiated options of one outbound stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSetup {
  /// Negotiated `pgoutput` version.
  pub version: PgOutputVersion,
  /// Decoding origin requested by the subscriber.
  pub origin: Origin,
  /// Publication table OIDs; `None` publishes every table.
  pub publication_oid_li: Option<Vec<u32>>,
  /// Whether tuples use the binary representation.
  pub binary: bool,
  /// Whether the subscriber negotiated streaming transactions.
  pub streaming: bool,
  /// Whether the subscriber negotiated two-phase messages.
  pub two_phase: bool,
  /// Whether the subscriber requested logical decoding messages.
  pub logical_message: bool,
}

/// Outbound replication stream owned by one PostgreSQL session.
pub struct PgReplStream<B: ReplBackend> {
  backend: B,
  cfg: ReplConfig,
  slot_key: Vec<u8>,
  slot: SlotState,
  service_id: Vec<u8>,
  version: PgOutputVersion,
  origin: Origin,
  publication_oid_li: Option<Vec<u32>>,
  heap: ResolvedHeap<StreamItem>,
  relation_map: HashMap<(i64, u64), Rc<CachedRelation>>,
  relation_sent: HashSet<(i64, u64)>,
  schema_map: HashMap<u64, String>,
  type_cache: TypeAnnouncer,
  retired_scope_li: Vec<RetiredScope>,
  queued: VecDeque<Vec<u8>>,
  pending_byte_cnt: usize,
  started: bool,
  finished: bool,
  resolved_ts: u64,
  poll_ts: u64,
  last_commit_ts: u64,
  last_keepalive_lsn: u64,
  min_unflushed: Option<u64>,
  binary: bool,
  streaming: bool,
  two_phase: bool,
  logical_message: bool,
  txn: Option<TxnPending>,
}

impl<B: ReplBackend> PgReplStream<B> {
  /// Creates a stream continuing `slot`.
  #[must_use]
  pub fn new(backend: B, cfg: ReplConfig, slot: SlotState, setup: StreamSetup) -> Self {
    let slot_key = slot_key(cfg.tenant_id.get(), cfg.db_id.get(), &slot.name);
    let service_id = service_id(backend.keyspace_id(), slot.slot_id);
    let poll_ts = slot.confirmed_commit_ts;
    Self {
      backend,
      cfg,
      slot_key,
      slot,
      service_id,
      version: setup.version,
      origin: setup.origin,
      publication_oid_li: setup.publication_oid_li,
      heap: ResolvedHeap::new(),
      relation_map: HashMap::new(),
      relation_sent: HashSet::new(),
      schema_map: HashMap::new(),
      type_cache: TypeAnnouncer::new(),
      retired_scope_li: Vec::new(),
      queued: VecDeque::new(),
      pending_byte_cnt: 0,
      started: false,
      finished: false,
      resolved_ts: 0,
      poll_ts,
      last_commit_ts: poll_ts,
      last_keepalive_lsn: LsnTsoCodec::commit_lsn(poll_ts),
      min_unflushed: None,
      binary: setup.binary,
      streaming: setup.streaming,
      two_phase: setup.two_phase,
      logical_message: setup.logical_message,
      txn: None,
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

  /// Polls one batch and merges it into the heap.
  ///
  /// Returns `false` only when the backend signalled the end of the stream;
  /// `true` means a batch was absorbed, even if it carried no event that is
  /// resolved yet.
  async fn fill(&mut self) -> Result<bool> {
    self.ensure_lease().await?;
    let Some(batch) = self.backend.poll(self.poll_ts).await? else {
      return Ok(false);
    };
    self.absorb(batch);
    Ok(true)
  }

  /// Merges one batch into the ordered heap.
  ///
  /// `poll_ts` follows the resolved watermark only. An event may commit later
  /// than the current watermark; advancing the poll position to its
  /// `commit_ts` would skip every commit in between on the next poll.
  fn absorb(&mut self, batch: ChangeBatch) {
    self.resolved_ts = self.resolved_ts.max(batch.resolved_ts);
    self.poll_ts = self.poll_ts.max(batch.resolved_ts);
    for event in batch.event_li {
      self
        .heap
        .push(event.commit_ts, event.start_ts, StreamItem::Data(event));
    }
    for meta in batch.meta_li {
      self.heap.push(meta.commit_ts(), 0, StreamItem::Meta(meta));
    }
  }

  /// Starts one transaction whose commit position is resolved.
  fn start_txn(&mut self) -> bool {
    let Some(first) = self.heap.pop_ready(self.resolved_ts) else {
      return false;
    };
    let commit_ts = first.commit_ts;
    let mut item_li = VecDeque::new();
    item_li.push_back(first.item);
    while self.heap.peek_commit_ts() == Some(commit_ts) {
      if let Some(entry) = self.heap.pop() {
        item_li.push_back(entry.item);
      }
    }
    self.txn = Some(TxnPending {
      commit_ts,
      start_ts: first.start_ts,
      item_li,
      begun: false,
    });
    true
  }

  /// Advances the pending transaction by one message and returns.
  ///
  /// At most one item is applied per call, which lets `next_frame` drain the
  /// queued frames before the next item is encoded. A transaction larger than
  /// the buffer bound therefore streams instead of failing.
  async fn step_txn(&mut self) -> Result<()> {
    let step = {
      let Some(txn) = self.txn.as_mut() else {
        return Ok(());
      };
      if !txn.begun {
        txn.begun = true;
        TxnStep::Begin {
          commit_ts: txn.commit_ts,
          start_ts: txn.start_ts,
        }
      } else if let Some(item) = txn.item_li.pop_front() {
        TxnStep::Item {
          commit_ts: txn.commit_ts,
          item,
        }
      } else {
        TxnStep::Commit {
          commit_ts: txn.commit_ts,
        }
      }
    };
    match step {
      TxnStep::Begin {
        commit_ts,
        start_ts,
      } => {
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
      TxnStep::Item { commit_ts, item } => match item {
        StreamItem::Meta(meta) => self.apply_meta(commit_ts, meta).await,
        StreamItem::Data(event) => self.apply_data(commit_ts, event).await,
      },
      TxnStep::Commit { commit_ts } => {
        self.txn = None;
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
    }
  }

  /// Applies one metadata change.
  async fn apply_meta(&mut self, commit_ts: u64, meta: MetaEvent) -> Result<()> {
    match meta {
      MetaEvent::Relation {
        phys_table_id,
        scope_id,
        ..
      } => {
        let key = (phys_table_id, scope_id.unwrap_or(NO_SCOPE));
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
          self.retire_scope(phys_table_id, scope_id, commit_ts);
          let key = (phys_table_id, scope_id);
          self.relation_map.remove(&key);
          self.relation_sent.remove(&key);
        }
        // Resolve the surviving descriptor so a truncate of a foreign tenant
        // never reaches the wire and the subscriber always has the matching
        // `Relation` and `Type` messages before the `Truncate`.
        let target_scope = new_scope_id.or(old_scope_id);
        let Some(relation) = self.relation(phys_table_id, target_scope).await? else {
          return Ok(());
        };
        if !in_scope(&relation.meta, self.cfg.tenant_id, self.cfg.db_id)
          || !self.is_published(relation.meta.pg_oid)
        {
          return Ok(());
        }
        let scope = target_scope.unwrap_or(NO_SCOPE);
        self.ensure_relation(commit_ts, phys_table_id, scope, &relation)?;
        self.queue_msg(
          commit_ts,
          &pgoutput::truncate(&[relation.meta.pg_oid], cascade, restart_identity),
        )?;
      }
    }
    Ok(())
  }

  /// Applies one committed data change.
  async fn apply_data(&mut self, commit_ts: u64, event: CdcEvent) -> Result<()> {
    if self.origin == Origin::None && event.txn_source & 0xFF != 0 {
      return Ok(());
    }
    let event_key = parse_event_key(&event.key)?;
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
    if event.op == CdcOp::Delete && meta.replica_identity == ReplicaIdentity::Nothing {
      return Err(Error::Protocol(
        "cannot replicate DELETE from a table with REPLICA IDENTITY NOTHING".into(),
      ));
    }
    self.ensure_relation(commit_ts, event_key.phys_table_id, scope, &relation)?;
    let projection = &relation.projection_li;
    let new_payload = if event.op == CdcOp::Delete {
      None
    } else {
      let value_li = decode_row(&event.value, projection, meta)
        .map_err(|err| Error::Backend(err.to_string()))?;
      Some(pgoutput::encode_row_cell_li(meta, &value_li, self.binary)?)
    };
    let old_payload = match event.op {
      CdcOp::Insert => None,
      CdcOp::Update | CdcOp::Delete if meta.replica_identity == ReplicaIdentity::Nothing => None,
      CdcOp::Update | CdcOp::Delete => {
        let raw = match event.old_value {
          Some(raw) => raw,
          None => self
            .backend
            .read_at(&event.key, event.commit_ts.saturating_sub(1))
            .await?
            .ok_or_else(|| {
              Error::Protocol("update is missing its previous row at commit_ts - 1".into())
            })?,
        };
        let value_li =
          decode_row(&raw, projection, meta).map_err(|err| Error::Backend(err.to_string()))?;
        Some(pgoutput::encode_row_cell_li(meta, &value_li, self.binary)?)
      }
    };
    // Payloads outlive the match so the wire message can borrow them until the
    // frame is encoded and queued.
    let old_present = old_payload.is_some() && meta.replica_identity != ReplicaIdentity::Nothing;
    let old_payload = old_payload.unwrap_or_default();
    let new_payload = new_payload.unwrap_or_default();
    let old_key_payload = key_payload(&relation.key_index_li, &old_payload);
    let message = match event.op {
      CdcOp::Insert => PgOutputMsg::Insert {
        rel_id: meta.pg_oid,
        tuple: pgoutput::tuple_data_mixed(&new_payload),
      },
      CdcOp::Update => {
        let old = old_present.then(|| {
          if meta.replica_identity == ReplicaIdentity::Full {
            OldTuple::Full(pgoutput::tuple_data_mixed(&old_payload))
          } else {
            OldTuple::Key(pgoutput::tuple_data_mixed(&old_key_payload))
          }
        });
        PgOutputMsg::Update {
          rel_id: meta.pg_oid,
          old,
          tuple: pgoutput::tuple_data_mixed(&new_payload),
        }
      }
      CdcOp::Delete => {
        let old = if meta.replica_identity == ReplicaIdentity::Full {
          OldTuple::Full(pgoutput::tuple_data_mixed(&old_payload))
        } else {
          OldTuple::Key(pgoutput::tuple_data_mixed(&old_key_payload))
        };
        PgOutputMsg::Delete {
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
  fn queue_keepalive(&mut self) -> Result<bool> {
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
  async fn ensure_lease(&self) -> Result<()> {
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
  async fn persist_finish(&mut self) -> Result<()> {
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
}

impl<B: ReplBackend> ReplStreamSpi for PgReplStream<B> {
  async fn next_frame(&mut self, abort: &AbortToken) -> PgResult<Option<ReplFrame<'_>>> {
    if !self.started {
      self.started = true;
      return Ok(Some(ReplFrame::CopyBothStart));
    }
    loop {
      if let Some(body) = self.queued.pop_front() {
        self.pending_byte_cnt = self.pending_byte_cnt.saturating_sub(body.len());
        return Ok(Some(ReplFrame::CopyData(body)));
      }
      if self.finished {
        return Ok(None);
      }
      if abort.is_aborted() {
        self.finished = true;
        self.persist_finish().await?;
        return Ok(None);
      }
      if self.txn.is_some() {
        self.step_txn().await?;
        continue;
      }
      if self.start_txn() {
        continue;
      }
      let has_more = match select(self.fill(), abort.aborted()).await {
        Either::Left(res) => res?,
        Either::Right(()) => false,
      };
      if !has_more {
        self.finished = true;
        self.persist_finish().await?;
        return Ok(None);
      }
      // A batch may only buffer events above the resolved watermark, or carry
      // nothing at all; keep polling instead of ending the stream early.
      if self.start_txn() {
        continue;
      }
      if self.queue_keepalive()? {
        continue;
      }
    }
  }

  async fn on_standby_status(&mut self, data: &[u8]) -> PgResult<()> {
    let message = ReplMsg::parse(data).map_err(|err| Error::Protocol(err.to_string()))?;
    let ReplMsg::StandbyStatusUpdate { flush_lsn, .. } = message else {
      return Err(Error::Protocol("expected StandbyStatusUpdate".into()).into());
    };
    let Some(raw) = self.backend.get(&self.slot_key).await? else {
      return Err(Error::SlotMissing(self.slot.name.clone()).into());
    };
    let persisted = SlotState::decode(&raw)?;
    if persisted.lease_epoch != self.slot.lease_epoch
      || persisted.lease_owner != self.slot.lease_owner
    {
      return Err(
        Error::LeaseFenced(
          self.slot.name.clone(),
          self.slot.lease_epoch,
          persisted.lease_epoch,
        )
        .into(),
      );
    }
    let flush_ts = LsnTsoCodec::lsn_to_commit_ts(flush_lsn)?;
    if flush_ts > self.last_commit_ts {
      return Err(
        Error::Protocol("subscriber confirmed a position that was never sent".into()).into(),
      );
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
      return Err(Error::Protocol("replication slot changed concurrently".into()).into());
    }
    self
      .backend
      .update_service_safe_point(
        &self.service_id,
        safe_point(confirmed),
        self.cfg.safe_point_ttl_s,
      )
      .await?;
    Ok(())
  }

  async fn finish(&mut self) -> PgResult<()> {
    if !self.finished {
      self.finished = true;
      self.persist_finish().await?;
    }
    Ok(())
  }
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

/// Position after which the stream may resume.
#[inline]
pub fn resume_text(commit_ts: u64) -> String {
  lsn_text(LsnTsoCodec::end_lsn(commit_ts))
}
