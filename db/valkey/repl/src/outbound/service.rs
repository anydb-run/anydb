//! Per-core outbound replication plane shared by the server and its CDC tap.
//!
//! Every exported `(tenant, database)` owns one [`OutboundStream`]: a bounded
//! backlog, the CDC projector of the exported scope and one wake handle per
//! attached replica. The CDC tap appends encoded batches; a replica transport
//! reads the backlog from its own offset and waits on its own [`Notify`], so a
//! steady replica never polls and no shared lock reaches the hot path.

use std::{
  collections::{BTreeMap, VecDeque},
  rc::Rc,
};

use anydb_base::{DatabaseId, EngineKind, TenantId, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{LogicalBatch, LogicalMutation};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_store::PhysDb;
use hio_sync::Notify;

use crate::{
  backlog::DEFAULT_BACKLOG_BYTES,
  error::{Error, Result},
  outbound::OutboundCfg,
  psync::{OutboundRepl, ReplCfg, ReplReply, ReplScope, ReplSession, Replica},
  sink::ValkeyReplSink,
  source::REPL_ID_LEN,
};

/// One attached replica and the wake handle of its transport.
#[derive(Debug)]
struct LinkSlot {
  /// Identifier inside the owned backlog replica list.
  replica_id: u64,
  /// Single transport wake handle.
  wake: Rc<Notify>,
}

/// One exported scope and its live replication stream.
#[derive(Debug)]
struct OutboundStream {
  /// Backlog, identity and replica list of this stream.
  repl: OutboundRepl,
  /// Canonical RESP projector of the exported tenant and database.
  sink: ValkeyReplSink,
  /// Offset preceding the oldest retained segment.
  base_offset: u64,
  /// `(end offset, commit timestamp)` of every encoded batch group.
  segment_li: VecDeque<(u64, u64)>,
  /// Highest commit timestamp fully encoded into this stream.
  last_commit_ts: u64,
  /// Watermark below which the CDC feed already delivered every row.
  resolved_ts: u64,
  /// Attached replicas keyed by wire connection identifier.
  link_map: BTreeMap<u64, LinkSlot>,
  /// Wakes a `WAIT` caller whenever a replica acknowledgement arrives.
  ack_notify: Rc<Notify>,
}

impl OutboundStream {
  /// Builds one stream bound to an exported scope.
  ///
  /// # Errors
  ///
  /// Forwards a backlog bound rejection or an entropy-source failure.
  fn new(scope: ReplScope, phys_db: PhysDb, version: RespVersion) -> Result<Self> {
    let cfg = ReplCfg {
      scope,
      max_backlog_bytes: DEFAULT_BACKLOG_BYTES,
      version,
    };
    Ok(Self {
      repl: OutboundRepl::new(cfg)?,
      sink: ValkeyReplSink::new(OutboundCfg::new(
        scope.tenant_id,
        scope.db_id,
        phys_db,
        version,
      )),
      base_offset: 0,
      segment_li: VecDeque::new(),
      last_commit_ts: 0,
      resolved_ts: 0,
      link_map: BTreeMap::new(),
      ack_notify: Rc::new(Notify::new()),
    })
  }

  /// Appends every not-yet-encoded commit group of one CDC batch.
  ///
  /// The projector is cloned before the first group and only installed after
  /// every group encoded, so a failure in the last group leaves both the offset
  /// and the projection state at the last durable group. A retry therefore
  /// never re-emits an earlier group.
  ///
  /// # Errors
  ///
  /// Forwards the first projection or offset failure without publishing any
  /// frame of the batch.
  fn append_change_li(
    &mut self,
    change_li: &[CdcChange],
    resolved_ts: u64,
  ) -> Result<(usize, bool)> {
    let prev_resolved = self.resolved_ts;
    let prev_commit = self.last_commit_ts;
    let mut trial = self.sink.clone();
    let mut frame_li = Vec::new();
    let mut last_commit_ts = self.last_commit_ts;
    let mut applied = 0_usize;
    let mut start = 0_usize;
    while start < change_li.len() {
      let commit_ts = change_li[start].commit_ts.get();
      let mut end = start + 1;
      while end < change_li.len() && change_li[end].commit_ts.get() == commit_ts {
        end += 1;
      }
      if commit_ts > last_commit_ts {
        let mutation_li: Vec<LogicalMutation<'_>> = change_li[start..end]
          .iter()
          .map(|change| LogicalMutation {
            key: &change.key,
            change: change.mutation_change(),
            old_value: change.old_value.as_deref(),
            start_ts: change.start_ts,
            commit_ts: change.commit_ts,
            origin: change.origin,
          })
          .collect();
        let batch = LogicalBatch {
          engine: EngineKind::Valkey,
          resolved_ts: Tso::new(resolved_ts),
          mutation_li: &mutation_li,
        };
        if let Some(frame) = trial.encode_row_batch(&batch)? {
          frame_li.push((commit_ts, frame.bytes));
          applied = applied.saturating_add(1);
        }
        last_commit_ts = commit_ts;
      }
      start = end;
    }
    self.sink = trial;
    self.last_commit_ts = last_commit_ts;
    for (commit_ts, bytes) in frame_li {
      self.repl.append(&bytes)?;
      let end = self.repl.identity().offset();
      self.segment_li.push_back((end, commit_ts));
    }
    self.prune();
    self.resolved_ts = self.resolved_ts.max(resolved_ts);
    let progressed = self.resolved_ts > prev_resolved || self.last_commit_ts > prev_commit;
    if progressed {
      // Wake any parked `WAIT` caller that was waiting for projection to cover
      // its session write timestamp.
      self.ack_notify.notify_waiter_li();
      self.ack_notify.notify_one();
    }
    Ok((applied, progressed))
  }

  /// Drops segment boundaries the backlog no longer retains.
  fn prune(&mut self) {
    let earliest = self.repl.backlog().earliest_offset();
    while self
      .segment_li
      .front()
      .is_some_and(|(end, _)| *end <= earliest)
    {
      if let Some((end, _)) = self.segment_li.pop_front() {
        self.base_offset = end;
      }
    }
  }

  /// Offset a full resync at `snapshot_ts` must start streaming from.
  fn snapshot_offset(&self, snapshot_ts: u64) -> u64 {
    let mut offset = self.base_offset;
    for (end, commit_ts) in &self.segment_li {
      if *commit_ts > snapshot_ts {
        return offset;
      }
      offset = *end;
    }
    self.repl.identity().offset()
  }

  /// Target log end offset for `target_ts`, or `None` when not projected yet.
  fn target_offset_for_ts(&self, target_ts: u64) -> Option<u64> {
    if target_ts == 0 {
      return Some(0);
    }
    if self.resolved_ts < target_ts && self.last_commit_ts < target_ts {
      return None;
    }
    Some(self.snapshot_offset(target_ts))
  }

  /// Replicas that acknowledged at least the end offset of `target_ts`.
  fn count_acked_at_ts(&self, target_ts: u64) -> usize {
    let Some(offset) = self.target_offset_for_ts(target_ts) else {
      return 0;
    };
    self.repl.count_acked_at(offset)
  }

  /// Highest commit timestamp fully acknowledged by a replica at `ack_offset`.
  fn acked_ts(&self, ack_offset: u64) -> u64 {
    if ack_offset < self.base_offset {
      return 0;
    }
    for &(end, commit_ts) in &self.segment_li {
      if end > ack_offset {
        return commit_ts.saturating_sub(1);
      }
    }
    self.resolved_ts.max(self.last_commit_ts)
  }

  /// Highest acknowledged commit timestamp of every attached replica.
  fn ack_ts_li(&self) -> Vec<u64> {
    self
      .repl
      .replica_li()
      .iter()
      .map(|replica| self.acked_ts(replica.ack_offset))
      .collect()
  }

  /// Registers one replica transport and returns the backlog replica id.
  fn attach(&mut self, client_id: u64, ip: &str, port: u16) -> u64 {
    let replica_id = self.repl.attach_replica(ip, port);
    self.link_map.insert(
      client_id,
      LinkSlot {
        replica_id,
        wake: Rc::new(Notify::new()),
      },
    );
    replica_id
  }

  /// Removes one replica transport.
  fn detach(&mut self, client_id: u64) -> bool {
    let Some(slot) = self.link_map.remove(&client_id) else {
      return false;
    };
    self.repl.detach_replica(slot.replica_id)
  }

  /// Advances the acknowledgement offset of one replica transport.
  fn ack(&mut self, client_id: u64, offset: u64) -> bool {
    let Some(slot) = self.link_map.get(&client_id) else {
      return false;
    };
    let advanced = self.repl.ack_replica(slot.replica_id, offset);
    if advanced {
      self.ack_notify.notify_waiter_li();
      // A broadcast only wakes queued waiters; the permit closes the window in
      // which a `WAIT` caller read the old count but had not queued yet.
      self.ack_notify.notify_one();
    }
    advanced
  }

  /// Wake handle of one attached replica transport.
  fn wake(&self, client_id: u64) -> Option<Rc<Notify>> {
    self
      .link_map
      .get(&client_id)
      .map(|slot| Rc::clone(&slot.wake))
  }

  /// Wakes every attached replica transport.
  fn wake_link_li(&self) {
    for slot in self.link_map.values() {
      slot.wake.notify_one();
    }
  }

  /// Wake handle observed by `WAIT` waiters.
  fn ack_wait(&self) -> Rc<Notify> {
    Rc::clone(&self.ack_notify)
  }
}

/// Outbound replication plane of one worker core.
#[derive(Debug, Default)]
pub struct OutboundPlane {
  stream_map: BTreeMap<(u64, u64), OutboundStream>,
}

impl OutboundPlane {
  /// Builds an empty plane.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      stream_map: BTreeMap::new(),
    }
  }

  /// Registers the exported stream of one scope when it is missing.
  ///
  /// Returns `true` when a fresh stream was created.
  ///
  /// # Errors
  ///
  /// Forwards a backlog bound rejection or an entropy-source failure.
  pub fn ensure(
    &mut self,
    scope: ReplScope,
    phys_db: PhysDb,
    version: RespVersion,
  ) -> Result<bool> {
    let key = (scope.tenant_id.get(), scope.db_id.get());
    if self.stream_map.contains_key(&key) {
      return Ok(false);
    }
    let stream = OutboundStream::new(scope, phys_db, version)?;
    self.stream_map.insert(key, stream);
    Ok(true)
  }

  /// Dispatches one replication command to the exported stream of `session`.
  ///
  /// # Errors
  ///
  /// Rejects an unregistered scope and forwards the protocol failure.
  pub fn handle(&mut self, session: &mut ReplSession, arg_li: &[&[u8]]) -> Result<ReplReply> {
    let stream = self
      .stream_map
      .get_mut(&(session.scope.tenant_id.get(), session.scope.db_id.get()))
      .ok_or(Error::Scope)?;
    stream.repl.handle(session, arg_li)
  }

  /// Appends ordered CDC rows to every exported stream.
  ///
  /// Rows of one batch are grouped by commit timestamp so a replica can resume
  /// exactly at the first commit newer than its snapshot watermark.
  ///
  /// # Errors
  ///
  /// Returns the first projection or offset failure instead of dropping rows.
  pub fn append_batch(&mut self, resolved_ts: u64, change_li: &[CdcChange]) -> Result<usize> {
    let (applied, _) = self.append_batch_prog(resolved_ts, change_li)?;
    Ok(applied)
  }

  /// Appends ordered CDC rows and returns `(applied, changed_scope_li)` for replica broadcasts.
  ///
  /// Only scopes with attached replicas whose watermark or commit timestamp
  /// advanced are included in `changed_scope_li`.
  ///
  /// # Errors
  ///
  /// Returns the first projection or offset failure instead of dropping rows.
  pub fn append_batch_prog(
    &mut self,
    resolved_ts: u64,
    change_li: &[CdcChange],
  ) -> Result<(usize, Vec<ReplScope>)> {
    if self.stream_map.is_empty() {
      return Ok((0, Vec::new()));
    }
    let mut applied = 0_usize;
    let mut changed_scope_li = Vec::new();
    for (&(tenant_id, db_id), stream) in &mut self.stream_map {
      let (stream_applied, progressed) = stream.append_change_li(change_li, resolved_ts)?;
      applied = applied.saturating_add(stream_applied);
      // A sibling scope that already published this batch must wake its
      // replicas even when a later scope fails and the caller retries.
      if stream_applied > 0 {
        stream.wake_link_li();
      }
      if progressed && !stream.repl.replica_li().is_empty() {
        changed_scope_li.push(ReplScope::new(
          TenantId::new(tenant_id),
          DatabaseId::new(db_id),
        ));
      }
    }
    Ok((applied, changed_scope_li))
  }

  /// Registers one replica transport on the exported stream of `scope`.
  pub fn attach(&mut self, scope: ReplScope, client_id: u64, ip: &str, port: u16) -> bool {
    self
      .stream_map
      .get_mut(&(scope.tenant_id.get(), scope.db_id.get()))
      .is_some_and(|stream| {
        stream.attach(client_id, ip, port);
        true
      })
  }

  /// Removes one replica transport from every exported stream.
  pub fn detach_client(&mut self, client_id: u64) -> bool {
    let mut removed = false;
    for stream in self.stream_map.values_mut() {
      removed |= stream.detach(client_id);
    }
    removed
  }

  /// Advances one replica acknowledgement across every exported stream.
  pub fn ack_client(&mut self, client_id: u64, offset: u64) -> bool {
    let mut found = false;
    for stream in self.stream_map.values_mut() {
      found |= stream.ack(client_id, offset);
    }
    found
  }

  /// Wake handle of one attached replica transport.
  #[must_use]
  pub fn wake(&self, scope: ReplScope, client_id: u64) -> Option<Rc<Notify>> {
    self
      .stream_map
      .get(&(scope.tenant_id.get(), scope.db_id.get()))
      .and_then(|stream| stream.wake(client_id))
  }

  /// Wake handle that fires when any replica of `scope` acknowledges.
  #[must_use]
  pub fn ack_wait(&self, scope: ReplScope) -> Option<Rc<Notify>> {
    self
      .stream_map
      .get(&(scope.tenant_id.get(), scope.db_id.get()))
      .map(OutboundStream::ack_wait)
  }

  /// Replicas of `scope` that acknowledged at least `offset`.
  #[must_use]
  pub fn count_acked(&self, scope: ReplScope, offset: u64) -> Option<usize> {
    self
      .stream_map
      .get(&(scope.tenant_id.get(), scope.db_id.get()))
      .map(|stream| stream.repl.count_acked_at(offset))
  }

  /// Target log end offset for `target_ts`, or `None` when projection has not reached it.
  #[must_use]
  pub fn target_offset_for_ts(&self, scope: ReplScope, target_ts: u64) -> Option<u64> {
    self
      .stream_map
      .get(&(scope.tenant_id.get(), scope.db_id.get()))
      .and_then(|stream| stream.target_offset_for_ts(target_ts))
  }

  /// Replicas of `scope` that acknowledged at least the projected end offset of `target_ts`.
  #[must_use]
  pub fn count_acked_at_ts(&self, scope: ReplScope, target_ts: u64) -> Option<usize> {
    self
      .stream_map
      .get(&(scope.tenant_id.get(), scope.db_id.get()))
      .map(|stream| stream.count_acked_at_ts(target_ts))
  }

  /// Highest acknowledged commit timestamp of every replica attached to `scope`.
  #[must_use]
  pub fn replica_ack_ts_li(&self, scope: ReplScope) -> Vec<u64> {
    self
      .stream_map
      .get(&(scope.tenant_id.get(), scope.db_id.get()))
      .map_or_else(Vec::new, OutboundStream::ack_ts_li)
  }

  /// Whether the local AOF of `scope` is configured as fsynced.
  #[must_use]
  pub fn aof_fsync(&self, scope: ReplScope) -> Option<bool> {
    self
      .stream_map
      .get(&(scope.tenant_id.get(), scope.db_id.get()))
      .map(|stream| stream.repl.aof_fsync_enabled())
  }

  /// Watermark already delivered to the exported stream of `scope`.
  #[must_use]
  pub fn resolved_ts(&self, scope: ReplScope) -> Option<u64> {
    self
      .stream_map
      .get(&(scope.tenant_id.get(), scope.db_id.get()))
      .map(|stream| stream.resolved_ts)
  }

  /// Backlog bytes from `offset` of one exported stream.
  ///
  /// Returns `None` when the offset fell out of the retained window, so the
  /// transport must reconnect and request a fresh full resync.
  #[must_use]
  pub fn slice_from(&self, scope: ReplScope, offset: u64) -> Option<Vec<u8>> {
    self
      .stream_map
      .get(&(scope.tenant_id.get(), scope.db_id.get()))
      .and_then(|stream| stream.repl.backlog().slice_from(offset))
  }

  /// Offset a full resync at `snapshot_ts` must continue from.
  #[must_use]
  pub fn snapshot_offset(&self, scope: ReplScope, snapshot_ts: u64) -> Option<u64> {
    self
      .stream_map
      .get(&(scope.tenant_id.get(), scope.db_id.get()))
      .map(|stream| stream.snapshot_offset(snapshot_ts))
  }

  /// Replication identity of one exported stream.
  #[must_use]
  pub fn identity(&self, scope: ReplScope) -> Option<(u64, [u8; REPL_ID_LEN])> {
    self
      .stream_map
      .get(&(scope.tenant_id.get(), scope.db_id.get()))
      .map(|stream| {
        (
          stream.repl.identity().offset(),
          *stream.repl.identity().repl_id(),
        )
      })
  }

  /// Attached replicas of one exported stream.
  #[must_use]
  pub fn replica_li(&self, scope: ReplScope) -> Vec<Replica> {
    self
      .stream_map
      .get(&(scope.tenant_id.get(), scope.db_id.get()))
      .map_or_else(Vec::new, |stream| stream.repl.replica_li().to_vec())
  }
}
