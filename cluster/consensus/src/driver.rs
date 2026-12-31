//! Strict async write-ahead witness driver executing `quepaxa_io::Replica` actions in order.

use std::{
  cell::OnceCell,
  collections::{BTreeMap, VecDeque},
  mem::take,
};

use anydb_spi_cluster::{
  CommittedEntry as SpiCommittedEntry, ConsensusEvent, Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_type::NodeId as SpiNodeId;
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConfigCmd, ConsensusCfg, DropReason, Envelope, Input, PersistMode, PersistRecord,
  Proposal, Replica, Slot, Snapshot, SnapshotMeta, ValueKey, VoterConfig,
};

use crate::{
  error::{DriverErr, DriverResult},
  store::{DurableLog, SnapPayloadStore},
};

#[derive(Clone)]
pub(crate) enum StoredSnapshot {
  Inline(Snapshot),
  External { epoch: u64, meta: SnapshotMeta },
}

impl StoredSnapshot {
  pub(crate) fn through_slot(&self) -> Slot {
    match self {
      Self::Inline(s) => s.through_slot,
      Self::External { meta, .. } => meta.through_slot,
    }
  }

  pub(crate) fn meta(&self) -> SnapshotMeta {
    match self {
      Self::Inline(s) => s.meta(),
      Self::External { meta, .. } => meta.clone(),
    }
  }
}

/// Contiguously committed entry emitted by [`WitnessDriver`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedEntry {
  /// Committed log slot index.
  pub slot: Slot,
  /// Globally unique value key.
  pub key: ValueKey,
  /// Agreed command payload.
  pub payload: Vec<u8>,
}

/// Proposal identifier, optional slot hint, and rejection reason returned when dropped.
pub type DroppedProposal = (ValueKey, Option<Slot>, DropReason);

/// External outputs released only after required durable writes succeed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct StepOut {
  /// Outbound envelopes cleared for network transmission.
  pub outbound: Vec<Envelope>,
  /// Contiguously committed log entries ready for state machine application.
  pub commits: Vec<CommittedEntry>,
  /// Peer snapshots that reached durable storage and replaced local state.
  pub installed_snapshots: Vec<Snapshot>,
  /// Committed voter configuration transitions produced during this step.
  pub config_changes: Vec<VoterConfig>,
  /// Committed internal gap-fill noop slots skipped during this step.
  pub skipped_slots: Vec<Slot>,
  /// Local proposals dropped due to contention, snapshot coverage, or fencing.
  pub dropped: Vec<DroppedProposal>,
  /// Requests to fetch a peer snapshot covering at least the given slot.
  pub need_snapshots: Vec<(NodeId, Slot)>,
}

/// Durable witness replica driver enforcing persist-before-reply semantics.
pub struct WitnessDriver<L: DurableLog> {
  replica: Replica,
  log: L,
  last_snapshot: Option<StoredSnapshot>,
  last_external_cache: OnceCell<Snapshot>,
  committed_cnt: u64,
  recovered_out: StepOut,
  recovered_external: Option<(u64, SnapshotMeta)>,
  fenced_dropped: Vec<DroppedProposal>,
}

impl<L: DurableLog> WitnessDriver<L> {
  /// Loads durable state from `log` and reconstructs the witness replica with explicit `cfg` and `tick_now`.
  pub async fn open(cfg: ConsensusCfg, log: L, tick_now: u64) -> DriverResult<Self> {
    Self::open_inner(cfg, log, tick_now, false, false).await
  }

  /// Loads durable state from `log` for a catch-up candidate (`self_id` absent from genesis `cfg.member_li`).
  pub async fn open_learner(cfg: ConsensusCfg, log: L, tick_now: u64) -> DriverResult<Self> {
    Self::open_inner(cfg, log, tick_now, true, false).await
  }

  /// Loads durable state from a strictly bound `log` enforcing `log.identity().is_bound()`
  /// and `log.identity().replica_id == cfg.self_id.0` before loading.
  pub async fn open_bound(cfg: ConsensusCfg, log: L, tick_now: u64) -> DriverResult<Self> {
    Self::open_inner(cfg, log, tick_now, false, true).await
  }

  /// Loads durable state from a strictly bound `log` for a catch-up candidate,
  /// enforcing `log.identity().is_bound()` and `log.identity().replica_id == cfg.self_id.0` before loading.
  pub async fn open_learner_bound(cfg: ConsensusCfg, log: L, tick_now: u64) -> DriverResult<Self> {
    Self::open_inner(cfg, log, tick_now, true, true).await
  }

  async fn open_inner(
    cfg: ConsensusCfg,
    mut log: L,
    tick_now: u64,
    learner_mode: bool,
    require_bound: bool,
  ) -> DriverResult<Self> {
    let id = log.identity();
    if require_bound {
      if !id.is_bound() {
        return Err(DriverErr::InvalidState(
          "bound witness driver requires non-zero cluster_id and replica_id".into(),
        ));
      }
      if id.replica_id != cfg.self_id.0 {
        return Err(DriverErr::InvalidState(
          "durable log replica_id does not match consensus self_id".into(),
        ));
      }
    } else if !id.is_unbound() {
      if !id.is_bound() {
        return Err(DriverErr::InvalidState(
          "half-zero durable log identity is forbidden".into(),
        ));
      }
      if id.replica_id != cfg.self_id.0 {
        return Err(DriverErr::InvalidState(
          "durable log replica_id does not match consensus self_id".into(),
        ));
      }
    }
    let records = log.load().await?;
    let log_epoch = log.epoch();
    let mut last_snapshot: Option<StoredSnapshot> = None;
    for rec in &records {
      match rec {
        PersistRecord::Snapshot(snap) => {
          if !snap.verify() {
            return Err(DriverErr::CorruptSnapshot);
          }
          if last_snapshot
            .as_ref()
            .is_none_or(|prev| snap.through_slot > prev.through_slot())
          {
            last_snapshot = Some(StoredSnapshot::Inline(snap.clone()));
          }
        }
        PersistRecord::SnapshotMeta(meta) => {
          if !meta.verify_meta() {
            return Err(DriverErr::CorruptSnapshot);
          }
          if last_snapshot
            .as_ref()
            .is_none_or(|prev| meta.through_slot > prev.through_slot())
          {
            last_snapshot = Some(StoredSnapshot::External {
              epoch: log_epoch,
              meta: meta.clone(),
            });
          }
        }
        _ => {}
      }
    }
    let replica = if learner_mode {
      Replica::recover_learner(cfg, &records, tick_now)?
    } else {
      Replica::recover(cfg, &records, tick_now)?
    };
    let committed_cnt = replica.next_commit_slot().0;
    let inline_snap = match last_snapshot.as_ref() {
      Some(StoredSnapshot::Inline(s)) => Some(s),
      _ => None,
    };
    let recovered_external = match last_snapshot.as_ref() {
      Some(StoredSnapshot::External { epoch, meta }) => Some((*epoch, meta.clone())),
      _ => None,
    };
    let recovered_out = build_recovered_out(&records, &replica, inline_snap)?;
    let mut driver = Self {
      replica,
      log,
      last_snapshot,
      last_external_cache: OnceCell::new(),
      committed_cnt,
      recovered_out,
      recovered_external,
      fenced_dropped: Vec::new(),
    };
    let startup = driver.replica.startup_incarnation_actions();
    if !startup.is_empty() {
      let mut out = StepOut::default();
      driver.drain_actions(startup, &mut out).await?;
    }
    Ok(driver)
  }

  /// Processes one input event, strictly persisting durable records before releasing replies.
  pub async fn step(&mut self, input: Input) -> DriverResult<StepOut> {
    let initial = self.replica.step(input)?;
    let mut out = StepOut::default();
    self.drain_actions(initial, &mut out).await?;
    Ok(out)
  }

  /// Admits an opaque command payload on this witness replica, returning its unique [`ValueKey`].
  pub async fn propose(&mut self, payload: Vec<u8>) -> DriverResult<(ValueKey, StepOut)> {
    let (key, initial) = self.replica.propose(payload)?;
    let mut out = StepOut::default();
    self.drain_actions(initial, &mut out).await?;
    Ok((key, out))
  }

  /// Advances the discrete logical tick clock by one step.
  pub async fn tick(&mut self) -> DriverResult<StepOut> {
    self.step(Input::Tick).await
  }

  /// Delivers an inbound consensus envelope from a peer.
  pub async fn deliver(&mut self, env: Envelope) -> DriverResult<StepOut> {
    self.step(Input::Msg(env)).await
  }

  /// Compacts state through `slot`, atomically replacing durable checkpoint state before replying.
  pub async fn compact_through(
    &mut self,
    slot: Slot,
    state_byte: Vec<u8>,
  ) -> DriverResult<(Snapshot, StepOut)> {
    let (snap, action) = self.replica.compact_through(slot, state_byte)?;
    let mut out = StepOut::default();
    self.drain_actions(vec![action], &mut out).await?;
    Ok((snap, out))
  }

  /// Verifies and installs a snapshot received from a peer without mutating state on bad CRC32.
  pub async fn install_snapshot(&mut self, snap: Snapshot) -> DriverResult<StepOut> {
    if !snap.verify() {
      return Err(DriverErr::CorruptSnapshot);
    }
    self.step(Input::InstallSnapshot(snap)).await
  }

  /// Permanently fences the underlying replica and returns all dropped local proposals.
  pub fn fence(&mut self) -> Vec<DroppedProposal> {
    let mut dropped = take(&mut self.fenced_dropped);
    dropped.extend(fence_dropped(&mut self.replica));
    dropped
  }

  /// Returns `true` when this driver has permanently self-fenced.
  #[inline]
  pub const fn is_fenced(&self) -> bool {
    self.replica.is_fenced()
  }

  /// Drains recovered state without blocking on external snapshot file I/O.
  pub fn drain_recovered(&mut self) -> StepOut {
    take(&mut self.recovered_out)
  }

  /// Drains recovered state synchronously, returning an explicit error when an
  /// unconsumed external snapshot requires async or streaming recovery.
  pub fn try_drain_recovered(&mut self) -> DriverResult<StepOut> {
    if self.recovered_external.is_some() {
      return Err(DriverErr::InvalidState(
        "external snapshot requires drain_recovered_async or drain_events_async".into(),
      ));
    }
    Ok(take(&mut self.recovered_out))
  }

  /// Drains recovered state asynchronously, loading any external snapshot via
  /// [`SnapPayloadStore::open_reader`] and propagating any disk read failure.
  pub async fn drain_recovered_async(&mut self) -> DriverResult<StepOut> {
    let mut out = take(&mut self.recovered_out);
    if let Some((epoch, meta)) = self.recovered_external.take() {
      match self
        .log
        .snap_store()
        .read_snapshot_async(epoch, &meta)
        .await
      {
        Ok(snap) => out.installed_snapshots.insert(0, snap),
        Err(err) => {
          self.recovered_external = Some((epoch, meta));
          self.recovered_out = out;
          return Err(err);
        }
      }
    }
    Ok(out)
  }

  /// Drains recovered state as ordered [`ConsensusEvent`] items (inline snapshot first, then commits/configs).
  pub fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    let out = self.drain_recovered();
    collect_recovered_events(
      out.installed_snapshots,
      &out.commits,
      &out.config_changes,
      &out.skipped_slots,
    )
  }

  /// Drains recovered events asynchronously, loading external snapshots via [`SnapPayloadStore::open_reader`].
  pub async fn drain_events_async(&mut self) -> DriverResult<Vec<ConsensusEvent>> {
    let out = self.drain_recovered_async().await?;
    Ok(collect_recovered_events(
      out.installed_snapshots,
      &out.commits,
      &out.config_changes,
      &out.skipped_slots,
    ))
  }

  pub(crate) fn into_parts(
    self,
  ) -> (
    Replica,
    L,
    Option<StoredSnapshot>,
    StepOut,
    Option<(u64, SnapshotMeta)>,
  ) {
    (
      self.replica,
      self.log,
      self.last_snapshot,
      self.recovered_out,
      self.recovered_external,
    )
  }

  async fn drain_actions(&mut self, initial: Vec<Action>, out: &mut StepOut) -> DriverResult<()> {
    let mut queue: VecDeque<Action> = initial.into();
    while let Some(action) = queue.pop_front() {
      match action {
        Action::Persist {
          id,
          mode,
          records,
          then,
        } => {
          struct DrainPersistFence<'a> {
            replica: &'a mut Replica,
            dropped: &'a mut Vec<DroppedProposal>,
            armed: bool,
          }
          impl Drop for DrainPersistFence<'_> {
            fn drop(&mut self) {
              if self.armed {
                self.dropped.extend(fence_dropped(self.replica));
              }
            }
          }
          let persist_res = {
            let mut fence = DrainPersistFence {
              replica: &mut self.replica,
              dropped: &mut self.fenced_dropped,
              armed: true,
            };
            let res = match mode {
              PersistMode::Append => self.log.append_batch(&records).await,
              PersistMode::Replace => self.log.replace_checkpoint(&records).await,
            };
            if res.is_ok() {
              fence.armed = false;
            }
            res
          };
          persist_res?;
          for rec in &records {
            if let PersistRecord::Snapshot(snap) = rec
              && self
                .last_snapshot
                .as_ref()
                .is_none_or(|prev| snap.through_slot >= prev.through_slot())
            {
              self.last_snapshot = Some(StoredSnapshot::Inline(snap.clone()));
              let _ = self.last_external_cache.take();
            }
          }
          out.outbound.extend(then);
          let follow_up = self.replica.step(Input::Persisted(id))?;
          queue.extend(follow_up);
        }
        Action::Send(env) => out.outbound.push(env),
        Action::Commit { slot, key, payload } => {
          let next = slot.0.saturating_add(1);
          if next > self.committed_cnt {
            self.committed_cnt = next;
          }
          out.commits.push(CommittedEntry { slot, key, payload });
        }
        Action::Skip { slot } => {
          let next = slot.0.saturating_add(1);
          if next > self.committed_cnt {
            self.committed_cnt = next;
          }
          out.skipped_slots.push(slot);
        }
        Action::SnapshotInstalled(snap) => {
          if self
            .last_snapshot
            .as_ref()
            .is_none_or(|prev| snap.through_slot >= prev.through_slot())
          {
            self.last_snapshot = Some(StoredSnapshot::Inline(snap.clone()));
            let _ = self.last_external_cache.take();
          }
          out.installed_snapshots.push(snap);
        }
        Action::SnapshotMetaInstalled(meta) => {
          let epoch = self.log.epoch();
          if self
            .last_snapshot
            .as_ref()
            .is_none_or(|prev| meta.through_slot >= prev.through_slot())
          {
            self.last_snapshot = Some(StoredSnapshot::External {
              epoch,
              meta: meta.clone(),
            });
            let _ = self.last_external_cache.take();
          }
          let snap = self
            .log
            .snap_store()
            .read_snapshot_async(epoch, &meta)
            .await?;
          let _ = self.last_external_cache.set(snap.clone());
          out.installed_snapshots.push(snap);
        }
        Action::ConfigChanged { cfg, .. } => {
          out.config_changes.push(cfg);
        }
        Action::Dropped { key, slot, reason } => {
          out.dropped.push((key, slot, reason));
        }
        Action::NeedSnapshot { peer, through } => {
          out.need_snapshots.push((peer, through));
        }
      }
    }
    let replica_next = self.replica.next_commit_slot().0;
    if replica_next > self.committed_cnt {
      self.committed_cnt = replica_next;
    }
    Ok(())
  }

  /// Borrows the underlying `quepaxa_io::Replica`.
  #[inline]
  pub const fn replica(&self) -> &Replica {
    &self.replica
  }

  /// Borrows the backing durable log.
  #[inline]
  pub const fn log(&self) -> &L {
    &self.log
  }

  /// Mutably borrows the backing durable log (for fault injection or inspection).
  #[inline]
  pub fn log_mut(&mut self) -> &mut L {
    &mut self.log
  }

  /// Returns the latest verified snapshot metadata without loading external payload bytes.
  #[inline]
  pub fn last_snapshot_meta(&self) -> Option<SnapshotMeta> {
    self.last_snapshot.as_ref().map(StoredSnapshot::meta)
  }

  /// Returns the latest verified snapshot without blocking on external disk I/O.
  #[inline]
  pub fn last_snapshot(&self) -> Option<&Snapshot> {
    match self.last_snapshot.as_ref()? {
      StoredSnapshot::Inline(snap) => Some(snap),
      StoredSnapshot::External { .. } => self.last_external_cache.get(),
    }
  }

  /// Returns the latest verified snapshot, loading any external payload asynchronously
  /// via [`SnapPayloadStore::open_reader`].
  pub async fn last_snapshot_async(&self) -> DriverResult<Option<Snapshot>> {
    match self.last_snapshot.as_ref() {
      None => Ok(None),
      Some(StoredSnapshot::Inline(snap)) => Ok(Some(snap.clone())),
      Some(StoredSnapshot::External { epoch, meta }) => {
        if let Some(cached) = self.last_external_cache.get() {
          return Ok(Some(cached.clone()));
        }
        let snap = self
          .log
          .snap_store()
          .read_snapshot_async(*epoch, meta)
          .await?;
        let _ = self.last_external_cache.set(snap.clone());
        Ok(Some(snap))
      }
    }
  }

  /// Streams the latest verified snapshot payload in bounded chunks via [`SnapPayloadStore::open_reader`].
  pub async fn stream_last_snapshot<F>(&self, mut on_chunk: F) -> DriverResult<Option<SnapshotMeta>>
  where
    F: FnMut(&[u8]) -> DriverResult<()>,
  {
    match self.last_snapshot.as_ref() {
      None => Ok(None),
      Some(StoredSnapshot::Inline(snap)) => {
        on_chunk(&snap.state_byte)?;
        Ok(Some(snap.meta()))
      }
      Some(StoredSnapshot::External { epoch, meta }) => {
        self
          .log
          .snap_store()
          .stream_snapshot_chunks(*epoch, meta, &mut on_chunk)
          .await?;
        Ok(Some(meta.clone()))
      }
    }
  }

  /// Returns the highest contiguously committed and durably recorded slot, if any.
  #[inline]
  pub const fn committed_slot(&self) -> Option<Slot> {
    self.replica.committed_slot()
  }

  /// Returns the next uncommitted slot index (`next_commit_slot`).
  #[inline]
  pub const fn next_commit_slot(&self) -> Slot {
    self.replica.next_commit_slot()
  }

  /// Returns the monotonic logical clock tick of the replica.
  #[inline]
  pub const fn tick_now(&self) -> u64 {
    self.replica.tick_now()
  }

  /// Returns this replica's monotonically increasing startup incarnation.
  #[inline]
  pub const fn incarnation(&self) -> u64 {
    self.replica.incarnation()
  }

  /// Returns the monotonically increasing committed voter configuration epoch.
  #[inline]
  pub const fn cfg_epoch(&self) -> u64 {
    self.replica.committed_cfg().cfg_epoch
  }

  /// Returns the sorted current witness voter list.
  #[inline]
  pub fn member_li(&self) -> &[NodeId] {
    self.replica.member_li()
  }

  /// Returns the committed voter configuration currently governing new slots.
  #[inline]
  pub const fn committed_cfg(&self) -> &VoterConfig {
    self.replica.committed_cfg()
  }

  /// Registers `peer` as a non-voting catch-up candidate.
  pub async fn add_learner(&mut self, peer: NodeId) -> DriverResult<StepOut> {
    let initial = self.replica.add_learner(peer)?;
    let mut out = StepOut::default();
    self.drain_actions(initial, &mut out).await?;
    Ok(out)
  }

  /// Starts a catch-up-gated witness reconfiguration to `target_voters`.
  pub async fn begin_reconfig(&mut self, target_voters: Vec<NodeId>) -> DriverResult<StepOut> {
    let initial = self.replica.begin_reconfig(target_voters)?;
    let mut out = StepOut::default();
    self.drain_actions(initial, &mut out).await?;
    Ok(out)
  }

  /// Proposes `Joint` reconfiguration immediately once candidates have caught up.
  pub async fn propose_joint(&mut self, target_voters: Vec<NodeId>) -> DriverResult<StepOut> {
    let initial = self.replica.propose_joint(target_voters)?;
    let mut out = StepOut::default();
    self.drain_actions(initial, &mut out).await?;
    Ok(out)
  }

  /// Finalizes a committed `Joint` configuration into `Single`.
  pub async fn propose_finalize(&mut self) -> DriverResult<StepOut> {
    let initial = self.replica.propose_finalize()?;
    let mut out = StepOut::default();
    self.drain_actions(initial, &mut out).await?;
    Ok(out)
  }
}

fn fence_dropped(replica: &mut Replica) -> Vec<DroppedProposal> {
  replica
    .fence()
    .into_iter()
    .filter_map(|act| match act {
      Action::Dropped { key, slot, reason } => Some((key, slot, reason)),
      _ => None,
    })
    .collect()
}

pub(crate) fn build_recovered_out(
  records: &[PersistRecord],
  replica: &Replica,
  last_snapshot: Option<&Snapshot>,
) -> DriverResult<StepOut> {
  let mut out = StepOut::default();
  if let Some(snap) = last_snapshot {
    out.installed_snapshots.push(snap.clone());
  }
  let start_slot = replica.snap_through().map_or(0, |s| s.0.saturating_add(1));
  let end_slot = replica.next_commit_slot().0;
  if start_slot >= end_slot {
    return Ok(out);
  }
  let mut decided: BTreeMap<Slot, &Proposal> = BTreeMap::new();
  for rec in records {
    if let PersistRecord::Decided { slot, proposal } = rec
      && slot.0 >= start_slot
      && slot.0 < end_slot
    {
      decided.insert(*slot, proposal);
    }
  }
  // Verify the durable prefix is fully covered before allocating, so a corrupted commit frontier
  // cannot trigger an unbounded pre-allocation for a huge slot gap.
  let span = end_slot - start_slot;
  if u64::try_from(decided.len()) != Ok(span) {
    return Err(DriverErr::InvalidState(
      "missing committed entry in durable prefix".into(),
    ));
  }
  out.commits.reserve(decided.len());
  for raw in start_slot..end_slot {
    let slot = Slot(raw);
    let Some(prop) = decided.get(&slot) else {
      return Err(DriverErr::InvalidState(
        "missing committed entry in durable prefix".into(),
      ));
    };
    if let Some(cmd) = ConfigCmd::decode(&prop.payload) {
      out
        .config_changes
        .push(cmd.into_voter_config(Slot(slot.0.saturating_add(quepaxa_io::CFG_LAG))));
    } else if ConfigCmd::is_noop_payload(&prop.payload) {
      out.skipped_slots.push(slot);
    } else {
      out.commits.push(CommittedEntry {
        slot,
        key: prop.key,
        payload: prop.payload.clone(),
      });
    }
  }
  Ok(out)
}

pub(crate) fn collect_recovered_events(
  installed_snapshots: Vec<Snapshot>,
  commits: &[CommittedEntry],
  config_changes: &[VoterConfig],
  skipped_slots: &[Slot],
) -> Vec<ConsensusEvent> {
  let mut out = Vec::with_capacity(
    installed_snapshots.len() + commits.len() + config_changes.len() + skipped_slots.len(),
  );
  for snap in installed_snapshots {
    out.push(ConsensusEvent::Snapshot {
      through: SpiSlot(snap.through_slot.0),
      state_byte: snap.state_byte,
    });
  }
  let mut ci = 0;
  let mut gi = 0;
  let mut si = 0;
  loop {
    let next_commit = commits.get(ci).map(|c| c.slot);
    let next_cfg = config_changes.get(gi).and_then(|vc| {
      vc.effective_slot
        .0
        .checked_sub(quepaxa_io::CFG_LAG)
        .map(Slot)
    });
    let next_skip = skipped_slots.get(si).copied();

    enum Pick {
      Commit,
      Config(Option<Slot>),
      Skip(Slot),
    }

    let mut pick: Option<(Slot, Pick)> = None;
    if let Some(cs) = next_commit {
      pick = Some((cs, Pick::Commit));
    }
    if let Some(gs) = next_cfg {
      if pick.as_ref().is_none_or(|(best, _)| gs < *best) {
        pick = Some((gs, Pick::Config(Some(gs))));
      }
    } else if gi < config_changes.len() {
      pick = Some((Slot(0), Pick::Config(None)));
    }
    if let Some(ss) = next_skip
      && pick.as_ref().is_none_or(|(best, _)| ss < *best)
    {
      pick = Some((ss, Pick::Skip(ss)));
    }

    match pick {
      None => break,
      Some((_, Pick::Commit)) => {
        let entry = &commits[ci];
        ci += 1;
        out.push(ConsensusEvent::Commit(SpiCommittedEntry {
          slot: SpiSlot(entry.slot.0),
          key: SpiValueKey {
            origin: SpiNodeId(entry.key.origin.0),
            incarnation: entry.key.incarnation,
            seq: entry.key.seq,
          },
          payload: entry.payload.clone(),
        }));
      }
      Some((_, Pick::Config(opt_slot))) => {
        if let Some(cfg_slot) = opt_slot {
          out.push(ConsensusEvent::ConfigChanged {
            slot: SpiSlot(cfg_slot.0),
          });
        }
        gi += 1;
      }
      Some((_, Pick::Skip(slot))) => {
        out.push(ConsensusEvent::Skip {
          slot: SpiSlot(slot.0),
        });
        si += 1;
      }
    }
  }
  out
}
