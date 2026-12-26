//! Deterministic in-memory crash-injectable [`DurableLog`] used by simulation tests.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::poll_fn,
  mem::take,
  rc::Rc,
  task::{Poll, Waker},
};

use quepaxa_io::{ConsensusErr, PersistRecord};

use super::{DurableLog, verify_records_snapshots};
use crate::{
  codec::{
    FrameSpec, WalIdentity, decode_checkpoint_with, decode_wal_stream_with, encode_wal_frame,
  },
  error::{DriverErr, DriverResult},
  spool::MemSnapSpoolStore,
};

/// Fault injection point modeling power loss during WAL or checkpoint transitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashPoint {
  /// Power loss before appending bytes to the WAL.
  BeforeWalWrite,
  /// Partial truncated frame written to WAL tail before power loss.
  TornWalTail,
  /// WAL frame synced durably, then power loss occurs before releasing outbound reply.
  AfterWalSyncBeforeReply,
  /// Checkpoint written to temp file, then power loss occurs before atomic rename.
  BeforeSnapRename,
  /// Checkpoint renamed atomically, then power loss occurs before WAL truncation.
  AfterSnapRenameBeforeWalTruncate,
}

#[derive(Default)]
struct PersistGate {
  paused: bool,
  in_flight: usize,
  resume_wakers: VecDeque<Waker>,
  arrived_wakers: VecDeque<Waker>,
}

#[derive(Default)]
struct MemState {
  checkpoint: Vec<u8>,
  wal: Vec<u8>,
  epoch: u64,
}

/// Deterministic async in-memory durable log supporting power-loss and suspension injection.
#[derive(Clone)]
pub struct CrashableMemLog {
  state: Rc<RefCell<MemState>>,
  gate: Rc<RefCell<PersistGate>>,
  epoch: u64,
  wal_next_seq: u64,
  wal_parent_crc: u32,
  identity: WalIdentity,
  armed: Rc<Cell<Option<CrashPoint>>>,
  fenced: bool,
}

impl Default for CrashableMemLog {
  fn default() -> Self {
    Self::new()
  }
}

impl CrashableMemLog {
  /// Creates an empty crash-injectable async durable log.
  pub fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(MemState::default())),
      gate: Rc::new(RefCell::new(PersistGate::default())),
      epoch: 0,
      wal_next_seq: 0,
      wal_parent_crc: 0,
      identity: WalIdentity::default(),
      armed: Rc::new(Cell::new(None)),
      fenced: false,
    }
  }

  /// Binds explicit cluster and replica identity checked on load and stamped on writes.
  #[must_use]
  pub const fn with_identity(mut self, identity: WalIdentity) -> Self {
    self.identity = identity;
    self
  }

  /// Arms a single-shot simulated power loss at `point`.
  pub fn arm_crash(&self, point: CrashPoint) {
    self.armed.set(Some(point));
  }

  /// Pauses future `append_batch` / `replace_checkpoint` completions until [`Self::resume_persist`].
  pub fn pause_persist(&self) {
    self.gate.borrow_mut().paused = true;
  }

  /// Resumes all paused persistence operations and wakes waiting futures.
  pub fn resume_persist(&self) {
    let wakers = {
      let mut g = self.gate.borrow_mut();
      g.paused = false;
      take(&mut g.resume_wakers)
    };
    for w in wakers {
      w.wake();
    }
  }

  /// Waits until at least one persistence call is suspended inside the pause gate.
  pub async fn wait_persist_paused(&self) {
    poll_fn(|cx| {
      let mut g = self.gate.borrow_mut();
      if g.in_flight > 0 {
        return Poll::Ready(());
      }
      g.arrived_wakers.push_back(cx.waker().clone());
      Poll::Pending
    })
    .await;
  }

  /// Creates a fresh log handle observing only previously durable bytes.
  pub fn reboot(&self) -> Self {
    Self {
      state: Rc::clone(&self.state),
      gate: Rc::new(RefCell::new(PersistGate::default())),
      epoch: 0,
      wal_next_seq: 0,
      wal_parent_crc: 0,
      identity: self.identity,
      armed: Rc::new(Cell::new(None)),
      fenced: false,
    }
  }

  /// Returns current durable WAL byte length.
  pub fn wal_len(&self) -> usize {
    self.state.borrow().wal.len()
  }

  /// Returns `true` when a durable checkpoint image exists.
  pub fn has_checkpoint(&self) -> bool {
    !self.state.borrow().checkpoint.is_empty()
  }

  /// Returns the current durable checkpoint epoch.
  pub const fn epoch(&self) -> u64 {
    self.epoch
  }

  /// Returns `true` when this log handle self-fenced on a persistence error.
  pub const fn is_fenced(&self) -> bool {
    self.fenced
  }

  fn take_crash(&self, point: CrashPoint) -> bool {
    if self.armed.get() == Some(point) {
      self.armed.set(None);
      true
    } else {
      false
    }
  }

  async fn wait_gate(&self) {
    let need_wait = self.gate.borrow().paused;
    if !need_wait {
      return;
    }
    {
      let mut g = self.gate.borrow_mut();
      if !g.paused {
        return;
      }
      g.in_flight += 1;
      for w in take(&mut g.arrived_wakers) {
        w.wake();
      }
    }
    struct GateGuard<'a>(&'a Rc<RefCell<PersistGate>>);
    impl Drop for GateGuard<'_> {
      fn drop(&mut self) {
        let mut g = self.0.borrow_mut();
        g.in_flight = g.in_flight.saturating_sub(1);
      }
    }
    let _guard = GateGuard(&self.gate);
    poll_fn(|cx| {
      let mut g = self.gate.borrow_mut();
      if !g.paused {
        return Poll::Ready(());
      }
      g.resume_wakers.push_back(cx.waker().clone());
      Poll::Pending
    })
    .await;
  }
}

impl DurableLog for CrashableMemLog {
  type Spool = MemSnapSpoolStore;

  fn snap_spool(&self) -> Self::Spool {
    MemSnapSpoolStore
  }

  async fn load(&mut self) -> DriverResult<Vec<PersistRecord>> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    let mut records = Vec::new();
    let mut st = self.state.borrow_mut();
    let ckpt_epoch = if st.checkpoint.is_empty() {
      0
    } else {
      let (epoch, ckpt_recs) = decode_checkpoint_with(&st.checkpoint, self.identity)?;
      records.extend(ckpt_recs);
      epoch
    };
    st.epoch = ckpt_epoch;
    self.epoch = ckpt_epoch;
    if st.wal.is_empty() {
      self.wal_next_seq = 0;
      self.wal_parent_crc = 0;
    } else {
      let wal_out = decode_wal_stream_with(&st.wal, ckpt_epoch, self.identity)?;
      records.extend(wal_out.records);
      if !wal_out.saw_zero_tail && wal_out.valid_len < st.wal.len() {
        st.wal.truncate(wal_out.valid_len);
      }
      self.wal_next_seq = wal_out.next_seq;
      self.wal_parent_crc = wal_out.tail_crc;
    }
    Ok(records)
  }

  async fn append_batch(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    verify_records_snapshots(records)?;
    self.wait_gate().await;
    if self.take_crash(CrashPoint::BeforeWalWrite) {
      self.fenced = true;
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    let (frame, hdr_crc) = encode_wal_frame(
      FrameSpec {
        epoch: self.epoch,
        frame_seq: self.wal_next_seq,
        parent_crc: self.wal_parent_crc,
        identity: self.identity,
        is_checkpoint: false,
      },
      records,
    )?;
    if self.take_crash(CrashPoint::TornWalTail) {
      let half = (frame.len() / 2).max(1);
      self
        .state
        .borrow_mut()
        .wal
        .extend_from_slice(&frame[..half]);
      self.fenced = true;
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    self.state.borrow_mut().wal.extend_from_slice(&frame);
    self.wal_next_seq = self.wal_next_seq.saturating_add(1);
    self.wal_parent_crc = hdr_crc;
    if self.take_crash(CrashPoint::AfterWalSyncBeforeReply) {
      self.fenced = true;
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    Ok(())
  }

  async fn replace_checkpoint(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    verify_records_snapshots(records)?;
    self.wait_gate().await;
    let next_epoch = self.epoch.saturating_add(1);
    let (frame, _) = encode_wal_frame(
      FrameSpec {
        epoch: next_epoch,
        frame_seq: 0,
        parent_crc: 0,
        identity: self.identity,
        is_checkpoint: true,
      },
      records,
    )?;
    if self.take_crash(CrashPoint::BeforeSnapRename) {
      self.fenced = true;
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    {
      let mut st = self.state.borrow_mut();
      st.checkpoint = frame;
      st.epoch = next_epoch;
    }
    if self.take_crash(CrashPoint::AfterSnapRenameBeforeWalTruncate) {
      self.fenced = true;
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    self.state.borrow_mut().wal.clear();
    self.wal_next_seq = 0;
    self.wal_parent_crc = 0;
    self.epoch = next_epoch;
    Ok(())
  }
}
