//! Strict async write-ahead witness driver executing `quepaxa_io::Replica` actions in order.

use std::collections::VecDeque;

use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConsensusCfg, DropReason, Envelope, Input, PersistMode, PersistRecord, Replica, Slot,
  Snapshot, ValueKey,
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
}

impl<L: DurableLog> WitnessDriver<L> {
  /// Loads durable state from `log` and reconstructs the witness replica with explicit `cfg` and `tick_now`.
  pub async fn open(cfg: ConsensusCfg, mut log: L, tick_now: u64) -> DriverResult<Self> {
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
    let replica = Replica::recover(cfg, &records, tick_now)?;
    let committed_cnt = replica.next_commit_slot().0;
    Ok(Self {
      replica,
      log,
      last_snapshot,
      committed_cnt,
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

  pub(crate) fn into_parts(self) -> (Replica, L, Option<Snapshot>) {
    (self.replica, self.log, self.last_snapshot)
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
          let persist_res = match mode {
            PersistMode::Append => self.log.append_batch(&records).await,
            PersistMode::Replace => self.log.replace_checkpoint(&records).await,
          };
          if let Err(err) = persist_res {
            let _ = self.replica.fence();
            return Err(err);
          }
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

  /// Returns the sorted witness membership list.
  #[inline]
  pub fn member_li(&self) -> &[NodeId] {
    self.replica.member_li()
  }
}
