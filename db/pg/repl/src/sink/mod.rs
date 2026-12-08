//! Outbound `pgoutput` sink driven by the shared `engine/cdc` change stream.
//!
//! [`PgReplSink`] is the concrete [`ReplSinkSpi`](anydb_engine_spi::ReplSinkSpi)
//! client of `anydb_cdc`: it
//! consumes an already ordered, old-value-complete `LogicalBatch` and encodes
//! `pgoutput` v1-v4 frames. Ordering, the `OldValueCache` fallback and the
//! anti-loop `txn_source` filter stay in `engine/cdc`; this module only keeps
//! the PostgreSQL wire rules, the slot lease and its GC barrier watermark.
//!
//! The encoding rules live in sibling modules: row projection in [`row`],
//! relation caching in [`relation`], frame buffering in [`frame`], lease and
//! PD barrier maintenance in [`lease`], and the
//! [`ReplSinkSpi`](anydb_engine_spi::ReplSinkSpi) entry points in [`encode`].

use std::{collections::VecDeque, rc::Rc};

use anydb_base::{EngineKind, now_us};
use anydb_cdc::service_id_wide;
use anydb_engine_spi::{CdcOrigin, ChangeOp, LogicalMutation};
use anydb_kv::{CdcEvent, CdcOp};
use anydb_pg_proto::{PgOutputMsg, PgOutputVersion};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  backend::{ChangeBatch, ReplBackend, ReplConfig},
  command::Origin,
  error::{Error, Result},
  lsn::LsnTsoCodec,
  pgoutput::TypeAnnouncer,
  publisher::StreamSetup,
  slot::{SlotState, slot_key},
};

mod encode;
mod frame;
mod lease;
mod relation;
mod row;

use relation::CachedRelation;

/// Zero scope key used when a Mode B table has no `_scope_id`.
pub(super) const NO_SCOPE: u64 = 0;

/// Upper bound of every per-stream descriptor cache.
pub(super) const CACHE_LIMIT: usize = 4096;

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
      origin: CdcOrigin::from_txn_source(event.txn_source),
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

/// Outbound PostgreSQL replication sink bound to one slot and session.
pub struct PgReplSink<B: ReplBackend + 'static> {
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
  /// Reusable frame buffers returned by the publisher after each flush.
  recycle_li: Vec<Vec<u8>>,
  pending_byte_cnt: usize,
  /// Whether the current transaction uses the v2 streaming protocol.
  txn_streaming: bool,
  /// Streaming transaction id carried by every in-stream message.
  active_xid: Option<u32>,
  last_commit_ts: u64,
  last_keepalive_lsn: u64,
  last_keepalive_ms: u64,
  last_maintain_ms: u64,
  min_unflushed: Option<u64>,
  pending_begin: Option<(u64, u64)>,
  begun_commit_ts: Option<u64>,
  open_commit_ts: Option<u64>,
  /// Last PD GC barrier timestamp installed by this stream; never regresses.
  safe_point_ts: u64,
  /// Whether the slot lease is still held and must be released on drop.
  lease_active: bool,
  binary: bool,
  streaming: bool,
  two_phase: bool,
  logical_message: bool,
}

impl<B: ReplBackend + 'static> PgReplSink<B> {
  /// Creates a sink continuing `slot` with the negotiated stream options.
  #[must_use]
  pub fn new(backend: B, cfg: ReplConfig, slot: SlotState, setup: StreamSetup) -> Self {
    let slot_key = slot_key(cfg.tenant_id.get(), cfg.db_id.get(), &slot.name);
    let service_id = service_id_wide(backend.keyspace_id(), EngineKind::Pg, slot.slot_id);
    let last_commit_ts = slot.confirmed_commit_ts;
    let lease_active = slot.lease_owner != 0;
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
      recycle_li: Vec::new(),
      pending_byte_cnt: 0,
      txn_streaming: false,
      active_xid: None,
      last_commit_ts,
      last_keepalive_lsn: LsnTsoCodec::commit_lsn(last_commit_ts),
      last_keepalive_ms: 0,
      last_maintain_ms: 0,
      min_unflushed: None,
      pending_begin: None,
      begun_commit_ts: None,
      open_commit_ts: None,
      safe_point_ts: 0,
      lease_active,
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

  /// Returns one drained frame buffer for reuse by the next message.
  pub fn recycle(&mut self, mut body: Vec<u8>) {
    if self.recycle_li.len() >= 16 {
      return;
    }
    body.clear();
    self.recycle_li.push(body);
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
  pub fn begin_txn(&mut self, commit_ts: u64, start_ts: u64, streaming: bool) -> Result<()> {
    LsnTsoCodec::assert_commit_ts(commit_ts)?;
    if self.pending_begin.is_some() || self.begun_commit_ts.is_some() {
      return Err(Error::Protocol(
        "nested replication transaction begin".into(),
      ));
    }
    self.pending_begin = Some((commit_ts, start_ts));
    self.txn_streaming = streaming && self.streaming;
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
    let xid = transaction_id(start_ts, commit_ts);
    if self.txn_streaming {
      self.active_xid = Some(xid);
      return self.queue_msg(commit_ts, PgOutputMsg::StreamStart { xid, first_seg: 1 });
    }
    self.queue_msg(
      commit_ts,
      PgOutputMsg::Begin {
        final_lsn: LsnTsoCodec::begin_final_lsn(commit_ts),
        commit_time: LsnTsoCodec::commit_time_micro(commit_ts),
        xid,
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
      if self.txn_streaming {
        // A streamed transaction is closed with `StreamStop` (end of segment)
        // followed by `StreamCommit` (transaction commit); a normal `Commit`
        // would make the subscriber expect a matching `Begin`.
        self.queue_msg(commit_ts, PgOutputMsg::StreamStop)?;
        self.queue_msg(
          commit_ts,
          PgOutputMsg::StreamCommit {
            xid: self.active_xid.unwrap_or_default(),
            flag: 0,
            commit_lsn: LsnTsoCodec::commit_lsn(commit_ts),
            end_lsn: LsnTsoCodec::end_lsn(commit_ts),
            commit_time: LsnTsoCodec::commit_time_micro(commit_ts),
          },
        )?;
      } else {
        self.queue_msg(
          commit_ts,
          PgOutputMsg::Commit {
            flag: 0,
            commit_lsn: LsnTsoCodec::commit_lsn(commit_ts),
            end_lsn: LsnTsoCodec::end_lsn(commit_ts),
            commit_time: LsnTsoCodec::commit_time_micro(commit_ts),
          },
        )?;
      }
    }
    self.pending_begin = None;
    self.begun_commit_ts = None;
    self.min_unflushed = None;
    self.txn_streaming = false;
    self.active_xid = None;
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
    self.txn_streaming = false;
    self.active_xid = None;
    if self.open_commit_ts == Some(commit_ts) {
      self.open_commit_ts = None;
    }
  }
}

/// Derives a stable 32-bit PostgreSQL transaction id.
#[inline]
fn transaction_id(start_ts: u64, commit_ts: u64) -> u32 {
  let mixed = start_ts ^ (commit_ts.rotate_left(17));
  (mixed as u32).max(1)
}

/// Current Unix milliseconds.
#[inline]
pub(super) fn now_ms() -> u64 {
  u64::try_from(now_us()).unwrap_or(0) / 1_000
}
