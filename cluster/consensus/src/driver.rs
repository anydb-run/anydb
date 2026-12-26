//! Strict async write-ahead witness driver executing `quepaxa_io::Replica` actions in order.

use std::{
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
  Proposal, Replica, Slot, Snapshot, ValueKey, VoterConfig,
};

use crate::{
  error::{DriverErr, DriverResult},
  store::DurableLog,
};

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
  last_snapshot: Option<Snapshot>,
  committed_cnt: u64,
  recovered_out: StepOut,
}

impl<L: DurableLog> WitnessDriver<L> {
  /// Loads durable state from `log` and reconstructs the witness replica with explicit `cfg` and `tick_now`.
  pub async fn open(cfg: ConsensusCfg, log: L, tick_now: u64) -> DriverResult<Self> {
    Self::open_inner(cfg, log, tick_now, false).await
  }

  /// Loads durable state from `log` for a catch-up candidate (`self_id` absent from genesis `cfg.member_li`).
  pub async fn open_learner(cfg: ConsensusCfg, log: L, tick_now: u64) -> DriverResult<Self> {
    Self::open_inner(cfg, log, tick_now, true).await
  }

  async fn open_inner(
    cfg: ConsensusCfg,
    mut log: L,
    tick_now: u64,
    learner_mode: bool,
  ) -> DriverResult<Self> {
    let records = log.load().await?;
    let mut last_snapshot: Option<Snapshot> = None;
    for rec in &records {
      if let PersistRecord::Snapshot(snap) = rec {
        if !snap.verify() {
          return Err(DriverErr::CorruptSnapshot);
        }
        if last_snapshot
          .as_ref()
          .is_none_or(|prev| snap.through_slot > prev.through_slot)
        {
          last_snapshot = Some(snap.clone());
        }
      }
    }
    let replica = if learner_mode {
      Replica::recover_learner(cfg, &records, tick_now)?
    } else {
      Replica::recover(cfg, &records, tick_now)?
    };
    let committed_cnt = replica.next_commit_slot().0;
    let recovered_out = build_recovered_out(&records, &replica, last_snapshot.as_ref())?;
    Ok(Self {
      replica,
      log,
      last_snapshot,
      committed_cnt,
      recovered_out,
    })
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
    self
      .replica
      .fence()
      .into_iter()
      .filter_map(|act| match act {
        Action::Dropped { key, slot, reason } => Some((key, slot, reason)),
        _ => None,
      })
      .collect()
  }

  /// Returns `true` when this driver has permanently self-fenced.
  #[inline]
  pub const fn is_fenced(&self) -> bool {
    self.replica.is_fenced()
  }

  /// Drains the recovered snapshot and contiguous committed prefix produced during [`Self::open`].
  pub fn drain_recovered(&mut self) -> StepOut {
    take(&mut self.recovered_out)
  }

  /// Drains recovered state as ordered [`ConsensusEvent`] items (latest snapshot first, then commits/configs).
  pub fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    let out = self.drain_recovered();
    collect_recovered_events(
      out.installed_snapshots,
      &out.commits,
      &out.config_changes,
      &out.skipped_slots,
    )
  }

  pub(crate) fn into_parts(self) -> (Replica, L, Option<Snapshot>, StepOut) {
    (
      self.replica,
      self.log,
      self.last_snapshot,
      self.recovered_out,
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
            armed: bool,
          }
          impl Drop for DrainPersistFence<'_> {
            fn drop(&mut self) {
              if self.armed {
                let _ = self.replica.fence();
              }
            }
          }
          let persist_res = {
            let mut fence = DrainPersistFence {
              replica: &mut self.replica,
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
                .is_none_or(|prev| snap.through_slot >= prev.through_slot)
            {
              self.last_snapshot = Some(snap.clone());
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
            .is_none_or(|prev| snap.through_slot >= prev.through_slot)
          {
            self.last_snapshot = Some(snap.clone());
          }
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

  /// Returns the latest verified snapshot persisted or recovered on this replica.
  #[inline]
  pub fn last_snapshot(&self) -> Option<&Snapshot> {
    self.last_snapshot.as_ref()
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

fn build_recovered_out(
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
  out.commits.reserve((end_slot - start_slot) as usize);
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
