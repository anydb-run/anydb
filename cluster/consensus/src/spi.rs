//! `anydb_spi_cluster` adapters for [`FsDurableLog`], [`CrashableMemLog`], and [`WitnessDriver`].

use std::fs;

use anydb_spi_cluster::{
  ConsensusDriver, DriverErr as SpiDriverErr, DriverResult as SpiDriverResult,
  DurableLog as SpiDurableLog, LogFrame, LogSnapshot, OutboundMsg, ProposalRes, TrafficClass,
};
use anydb_spi_type::{Epoch, NodeId as SpiNodeId};
use memento_hash::NodeId;
use quepaxa_io::{
  ConsensusErr, Envelope, PersistRecord, Proposal, Slot, Snapshot, ValueKey, crc32,
};

use crate::{
  driver::WitnessDriver,
  error::DriverErr,
  proto::{EnvelopeMsg, envelope_from_wire, envelope_to_wire},
  store::{CrashableMemLog, DurableLog as StoreDurableLog, FsDurableLog},
};

fn map_driver_err(err: DriverErr) -> SpiDriverErr {
  match err {
    DriverErr::Io(msg) => SpiDriverErr::Io(msg),
    DriverErr::Codec(msg) | DriverErr::InvalidState(msg) | DriverErr::Rpc(msg) => {
      SpiDriverErr::Internal(msg)
    }
    DriverErr::CorruptRecord(_) | DriverErr::CorruptSnapshot => SpiDriverErr::TornLog { offset: 0 },
    DriverErr::Consensus(ConsensusErr::Fenced) | DriverErr::Closed => SpiDriverErr::Fenced,
    DriverErr::Consensus(ConsensusErr::CorruptSnapshot) => SpiDriverErr::TornLog { offset: 0 },
    DriverErr::Consensus(other) => SpiDriverErr::Internal(other.to_string().into()),
    DriverErr::NoSnapshot => SpiDriverErr::NotFound("no covering snapshot".into()),
    DriverErr::SnapshotBudgetExceeded => {
      SpiDriverErr::Internal("snapshot chunk exceeds byte budget".into())
    }
  }
}

fn frame_checksum(index: u64, epoch: Epoch, payload: &[u8]) -> u32 {
  let mut buf = Vec::with_capacity(16 + payload.len());
  buf.extend_from_slice(&index.to_le_bytes());
  buf.extend_from_slice(&epoch.0.to_le_bytes());
  buf.extend_from_slice(payload);
  crc32(&buf)
}

fn check_epoch_monotonic(cur: Epoch, incoming: Epoch) -> SpiDriverResult<()> {
  if incoming < cur {
    return Err(SpiDriverErr::StaleEpoch {
      expected: cur,
      actual: incoming,
    });
  }
  Ok(())
}

fn encode_frame_batch(
  cur_epoch: Epoch,
  frame_li: &[LogFrame],
) -> SpiDriverResult<(Epoch, Vec<PersistRecord>)> {
  let mut max_epoch = cur_epoch;
  let mut rec_li = Vec::with_capacity(frame_li.len());
  for frame in frame_li {
    check_epoch_monotonic(cur_epoch, frame.epoch)?;
    if frame.epoch > max_epoch {
      max_epoch = frame.epoch;
    }
    let checksum = if frame.checksum == 0 {
      frame_checksum(frame.index, frame.epoch, &frame.payload)
    } else {
      frame.checksum
    };
    rec_li.push(PersistRecord::Decided {
      slot: Slot(frame.index),
      proposal: Proposal {
        priority: frame.epoch.0,
        key: ValueKey {
          origin: NodeId(u64::from(checksum)),
          seq: frame.index,
        },
        payload: frame.payload.clone(),
      },
    });
  }
  Ok((max_epoch, rec_li))
}

fn encode_checkpoint_batch(
  cur_epoch: Epoch,
  epoch: Epoch,
  checkpoint_index: u64,
  checkpoint: &[u8],
) -> SpiDriverResult<Vec<PersistRecord>> {
  check_epoch_monotonic(cur_epoch, epoch)?;
  let snap = Snapshot::new(Slot(checkpoint_index), checkpoint.to_vec());
  Ok(vec![
    PersistRecord::Seq { next_seq: epoch.0 },
    PersistRecord::Snapshot(snap),
  ])
}

fn decode_snapshot(rec_li: Vec<PersistRecord>) -> LogSnapshot {
  let mut epoch = 0_u64;
  let mut checkpoint_index = 0_u64;
  let mut has_checkpoint = false;
  let mut checkpoint = Vec::new();
  let mut frame_li = Vec::new();

  for rec in rec_li {
    match rec {
      PersistRecord::Seq { next_seq } => {
        epoch = epoch.max(next_seq);
      }
      PersistRecord::Snapshot(snap) => {
        if !has_checkpoint || snap.through_slot.0 >= checkpoint_index {
          has_checkpoint = true;
          checkpoint_index = snap.through_slot.0;
          checkpoint = snap.state_byte;
        }
      }
      PersistRecord::Decided { slot, proposal } => {
        let frame_epoch = proposal.priority;
        epoch = epoch.max(frame_epoch);
        frame_li.push(LogFrame {
          index: slot.0,
          epoch: Epoch(frame_epoch),
          payload: proposal.payload,
          checksum: proposal.key.origin.0 as u32,
        });
      }
      PersistRecord::Register { .. }
      | PersistRecord::CommitFrontier { .. }
      | PersistRecord::Meta { .. } => {}
    }
  }

  LogSnapshot {
    epoch: Epoch(epoch),
    checkpoint_index,
    checkpoint,
    frame_li,
  }
}

fn encode_outbound_li(env_li: Vec<Envelope>, epoch: Epoch) -> Vec<OutboundMsg> {
  env_li
    .into_iter()
    .map(|env| {
      let to = SpiNodeId(env.to.0);
      let wire = envelope_to_wire(&env);
      OutboundMsg {
        to,
        class: TrafficClass::Consensus,
        epoch,
        payload: icode::encode(&wire),
      }
    })
    .collect()
}

/// Zero-overhead `anydb_spi_cluster::DurableLog` wrapper around [`FsDurableLog`].
pub struct SpiFsDurableLog {
  inner: FsDurableLog,
  epoch: Epoch,
}

impl SpiFsDurableLog {
  /// Wraps an opened [`FsDurableLog`] for use behind the cluster SPI contract.
  pub const fn new(inner: FsDurableLog) -> Self {
    Self {
      inner,
      epoch: Epoch(0),
    }
  }

  /// Borrows the underlying filesystem durable log.
  pub const fn inner(&self) -> &FsDurableLog {
    &self.inner
  }

  /// Consumes this wrapper and returns the underlying filesystem durable log.
  pub fn into_inner(self) -> FsDurableLog {
    self.inner
  }

  fn wal_byte_len(&self) -> SpiDriverResult<u64> {
    let wal_path = self.inner.wal_path();
    if !wal_path.exists() {
      return Ok(0);
    }
    fs::metadata(&wal_path)
      .map(|meta| meta.len())
      .map_err(|err| SpiDriverErr::Io(err.to_string().into()))
  }
}

impl SpiDurableLog for SpiFsDurableLog {
  async fn load(&mut self) -> SpiDriverResult<LogSnapshot> {
    let rec_li = self.inner.load().map_err(map_driver_err)?;
    let snap = decode_snapshot(rec_li);
    self.epoch = snap.epoch;
    Ok(snap)
  }

  async fn append_batch(&mut self, frame_li: &[LogFrame]) -> SpiDriverResult<u64> {
    let (next_epoch, rec_li) = encode_frame_batch(self.epoch, frame_li)?;
    if !rec_li.is_empty() {
      self.inner.append_batch(&rec_li).map_err(map_driver_err)?;
      self.epoch = next_epoch;
    }
    self.wal_byte_len()
  }

  async fn replace_checkpoint(
    &mut self,
    epoch: Epoch,
    checkpoint_index: u64,
    checkpoint: &[u8],
  ) -> SpiDriverResult<()> {
    let rec_li = encode_checkpoint_batch(self.epoch, epoch, checkpoint_index, checkpoint)?;
    self
      .inner
      .replace_checkpoint(&rec_li)
      .map_err(map_driver_err)?;
    self.epoch = epoch;
    Ok(())
  }

  async fn sync_epoch(&mut self, epoch: Epoch) -> SpiDriverResult<()> {
    check_epoch_monotonic(self.epoch, epoch)?;
    self
      .inner
      .append_batch(&[PersistRecord::Seq { next_seq: epoch.0 }])
      .map_err(map_driver_err)?;
    self.epoch = epoch;
    Ok(())
  }
}

/// Zero-overhead `anydb_spi_cluster::DurableLog` wrapper around [`CrashableMemLog`].
#[derive(Clone)]
pub struct SpiMemDurableLog {
  inner: CrashableMemLog,
  epoch: Epoch,
}

impl Default for SpiMemDurableLog {
  fn default() -> Self {
    Self::new(CrashableMemLog::new())
  }
}

impl SpiMemDurableLog {
  /// Wraps a [`CrashableMemLog`] for use behind the cluster SPI contract.
  pub const fn new(inner: CrashableMemLog) -> Self {
    Self {
      inner,
      epoch: Epoch(0),
    }
  }

  /// Borrows the underlying in-memory durable log.
  pub const fn inner(&self) -> &CrashableMemLog {
    &self.inner
  }

  /// Mutably borrows the underlying in-memory durable log for fault injection.
  pub const fn inner_mut(&mut self) -> &mut CrashableMemLog {
    &mut self.inner
  }

  /// Creates a fresh SPI handle observing only previously durable bytes across a reboot.
  pub fn reboot(&self) -> Self {
    Self {
      inner: self.inner.reboot(),
      epoch: Epoch(0),
    }
  }

  /// Consumes this wrapper and returns the underlying in-memory durable log.
  pub fn into_inner(self) -> CrashableMemLog {
    self.inner
  }
}

impl SpiDurableLog for SpiMemDurableLog {
  async fn load(&mut self) -> SpiDriverResult<LogSnapshot> {
    let rec_li = self.inner.load().map_err(map_driver_err)?;
    let snap = decode_snapshot(rec_li);
    self.epoch = snap.epoch;
    Ok(snap)
  }

  async fn append_batch(&mut self, frame_li: &[LogFrame]) -> SpiDriverResult<u64> {
    let (next_epoch, rec_li) = encode_frame_batch(self.epoch, frame_li)?;
    if !rec_li.is_empty() {
      self.inner.append_batch(&rec_li).map_err(map_driver_err)?;
      self.epoch = next_epoch;
    }
    Ok(self.inner.wal_len() as u64)
  }

  async fn replace_checkpoint(
    &mut self,
    epoch: Epoch,
    checkpoint_index: u64,
    checkpoint: &[u8],
  ) -> SpiDriverResult<()> {
    let rec_li = encode_checkpoint_batch(self.epoch, epoch, checkpoint_index, checkpoint)?;
    self
      .inner
      .replace_checkpoint(&rec_li)
      .map_err(map_driver_err)?;
    self.epoch = epoch;
    Ok(())
  }

  async fn sync_epoch(&mut self, epoch: Epoch) -> SpiDriverResult<()> {
    check_epoch_monotonic(self.epoch, epoch)?;
    self
      .inner
      .append_batch(&[PersistRecord::Seq { next_seq: epoch.0 }])
      .map_err(map_driver_err)?;
    self.epoch = epoch;
    Ok(())
  }
}

/// Per-core `!Send` `anydb_spi_cluster::ConsensusDriver` adapter wrapping [`WitnessDriver`].
pub struct SpiConsensusDriver<L: StoreDurableLog> {
  inner: WitnessDriver<L>,
  epoch: Epoch,
  fenced: bool,
  quorum_rtt_us: Option<u32>,
}

impl<L: StoreDurableLog> SpiConsensusDriver<L> {
  /// Wraps a [`WitnessDriver`] with an initial monotonic fencing `epoch`.
  pub const fn new(inner: WitnessDriver<L>, epoch: Epoch) -> Self {
    Self {
      inner,
      epoch,
      fenced: false,
      quorum_rtt_us: None,
    }
  }

  /// Updates the latest measured quorum round-trip latency in microseconds.
  pub fn set_quorum_rtt_us(&mut self, rtt_us: Option<u32>) {
    self.quorum_rtt_us = rtt_us;
  }

  /// Borrows the underlying witness driver.
  pub const fn inner(&self) -> &WitnessDriver<L> {
    &self.inner
  }

  /// Mutably borrows the underlying witness driver.
  pub const fn inner_mut(&mut self) -> &mut WitnessDriver<L> {
    &mut self.inner
  }

  /// Consumes this adapter and returns the underlying witness driver.
  pub fn into_inner(self) -> WitnessDriver<L> {
    self.inner
  }
}

impl<L: StoreDurableLog> ConsensusDriver for SpiConsensusDriver<L> {
  async fn propose(&mut self, payload: &[u8]) -> SpiDriverResult<ProposalRes> {
    if self.fenced {
      return Err(SpiDriverErr::Fenced);
    }
    let out = self
      .inner
      .propose(payload.to_vec())
      .map_err(map_driver_err)?;
    let msg_li = encode_outbound_li(out.outbound, self.epoch);
    Ok(ProposalRes {
      index: self.commit_index(),
      epoch: self.epoch,
      msg_li,
    })
  }

  async fn step(
    &mut self,
    _from: SpiNodeId,
    epoch: Epoch,
    payload: &[u8],
  ) -> SpiDriverResult<Vec<OutboundMsg>> {
    if self.fenced {
      return Err(SpiDriverErr::Fenced);
    }
    check_epoch_monotonic(self.epoch, epoch)?;
    if epoch > self.epoch {
      self.step_down(epoch);
    }
    let Ok(wire) = icode::decode::<EnvelopeMsg>(payload) else {
      return Ok(Vec::new());
    };
    let env = envelope_from_wire(wire);
    let out = self.inner.deliver(env).map_err(map_driver_err)?;
    Ok(encode_outbound_li(out.outbound, self.epoch))
  }

  fn fence(&mut self) {
    self.fenced = true;
  }

  fn is_fenced(&self) -> bool {
    self.fenced
  }

  fn step_down(&mut self, next_epoch: Epoch) {
    self.epoch = Epoch(self.epoch.0.max(next_epoch.0));
  }

  fn quorum_rtt_us(&self) -> Option<u32> {
    self.quorum_rtt_us
  }

  fn commit_index(&self) -> u64 {
    self.inner.next_commit_slot().0
  }

  fn epoch(&self) -> Epoch {
    self.epoch
  }
}
