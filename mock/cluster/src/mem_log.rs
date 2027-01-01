//! Deterministic in-memory crash-injectable durable log and snapshot spool doubles.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::poll_fn,
  mem::take,
  rc::Rc,
  task::{Poll, Waker},
};

use anydb_cluster_consensus::{
  DriverErr, DriverResult, DurableLog, FrameSpec, SnapPayloadReader, SnapPayloadStore,
  SnapSpoolReader, SnapSpoolStore, WalIdentity, decode_checkpoint_with, decode_wal_stream_with,
  encode_wal_frame,
};
use ihash::HashMap;
use quepaxa_io::{ConsensusErr, PersistRecord, crc32};

/// Per-chunk allocation hint cap for in-memory snapshot spools.
const SPOOL_READ_CHUNK_BYTE: usize = 64 * 1024;

/// Validates every embedded snapshot checksum or metadata header before writing to durable storage.
fn verify_records_snapshots(records: &[PersistRecord]) -> DriverResult<()> {
  for rec in records {
    match rec {
      PersistRecord::Snapshot(snap) if !snap.verify() => return Err(DriverErr::CorruptSnapshot),
      PersistRecord::SnapshotMeta(meta) if !meta.verify_meta() => {
        return Err(DriverErr::CorruptSnapshot);
      }
      _ => {}
    }
  }
  Ok(())
}

/// Returns `true` when exactly one of `cluster_id` or `replica_id` is zero.
const fn is_half_zero(identity: WalIdentity) -> bool {
  (identity.cluster_id == 0) != (identity.replica_id == 0)
}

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
  snapshots: HashMap<u64, Vec<u8>>,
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
  type SnapStore = MemSnapStore;

  fn snap_spool(&self) -> Self::Spool {
    MemSnapSpoolStore
  }

  fn snap_store(&self) -> Self::SnapStore {
    MemSnapStore(Rc::clone(&self.state))
  }

  fn epoch(&self) -> u64 {
    self.epoch
  }

  fn identity(&self) -> WalIdentity {
    self.identity
  }

  async fn load(&mut self) -> DriverResult<Vec<PersistRecord>> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    if is_half_zero(self.identity) {
      return Err(DriverErr::InvalidState(
        "half-zero wal identity is forbidden".into(),
      ));
    }
    let mut records = Vec::new();
    let mut st = self.state.borrow_mut();
    let (ckpt_epoch, has_ext_meta) = if st.checkpoint.is_empty() {
      (0, false)
    } else {
      let (epoch, ckpt_recs) = decode_checkpoint_with(&st.checkpoint, self.identity)?;
      let has_ext = ckpt_recs
        .iter()
        .any(|rec| matches!(rec, PersistRecord::SnapshotMeta(_)));
      records.extend(ckpt_recs);
      (epoch, has_ext)
    };
    st.snapshots
      .retain(|&ep, _| has_ext_meta && ep == ckpt_epoch);
    st.epoch = ckpt_epoch;
    self.epoch = ckpt_epoch;
    if st.wal.is_empty() {
      self.wal_next_seq = 0;
      self.wal_parent_crc = 0;
    } else {
      let wal_out = decode_wal_stream_with(&st.wal, ckpt_epoch, self.identity)?;
      records.extend(wal_out.records);
      if wal_out.valid_len < st.wal.len() {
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

  async fn replace_checkpoint_spooled(
    &mut self,
    records: &[PersistRecord],
    mut reader: <Self::Spool as SnapSpoolStore>::Reader,
    cleanup_errs: &Cell<u64>,
  ) -> DriverResult<()> {
    if self.fenced {
      let _ = reader.finish(cleanup_errs).await;
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    if let Err(err) = verify_records_snapshots(records) {
      let _ = reader.finish(cleanup_errs).await;
      return Err(err);
    }
    let Some(meta) = records.iter().find_map(|rec| match rec {
      PersistRecord::SnapshotMeta(m) => Some(m.clone()),
      _ => None,
    }) else {
      let _ = reader.finish(cleanup_errs).await;
      return Err(DriverErr::InvalidState(
        "spooled checkpoint missing SnapshotMeta".into(),
      ));
    };
    let mut payload = Vec::new();
    let stream_res = async {
      loop {
        let chunk = reader.next_chunk().await?;
        if chunk.is_empty() {
          break;
        }
        payload.extend_from_slice(chunk);
      }
      if payload.len() as u64 != meta.total_bytes || crc32(&payload) != meta.crc32 {
        return Err(DriverErr::CorruptSnapshot);
      }
      Ok(())
    }
    .await;
    let close_res = reader.finish(cleanup_errs).await;
    stream_res?;
    close_res?;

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
      st.snapshots.insert(next_epoch, payload);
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

/// In-memory snapshot spool store used by volatile test logs.
#[derive(Clone, Default)]
pub struct MemSnapSpoolStore;

/// In-memory temporary snapshot buffer handle.
pub struct MemSnapSpoolFile(Vec<u8>);

/// In-memory chunked reader over a finished [`MemSnapSpoolFile`].
pub struct MemSnapSpoolReader {
  data: Vec<u8>,
  off: usize,
}

impl SnapSpoolReader for MemSnapSpoolReader {
  async fn next_chunk(&mut self) -> DriverResult<&[u8]> {
    if self.off >= self.data.len() {
      return Ok(&[]);
    }
    let start = self.off;
    let end = self
      .off
      .saturating_add(SPOOL_READ_CHUNK_BYTE)
      .min(self.data.len());
    self.off = end;
    Ok(&self.data[start..end])
  }

  async fn finish(self, _cleanup_errs: &Cell<u64>) -> DriverResult<()> {
    Ok(())
  }
}

impl SnapSpoolStore for MemSnapSpoolStore {
  type File = MemSnapSpoolFile;
  type Reader = MemSnapSpoolReader;

  async fn create_spool(&self, total_hint: usize) -> DriverResult<Self::File> {
    Ok(MemSnapSpoolFile(Vec::with_capacity(
      total_hint.min(SPOOL_READ_CHUNK_BYTE),
    )))
  }

  async fn write_chunk(&self, file: &mut Self::File, chunk: Vec<u8>) -> DriverResult<()> {
    file.0.extend_from_slice(&chunk);
    Ok(())
  }

  fn open_reader(&self, file: Self::File) -> DriverResult<Self::Reader> {
    Ok(MemSnapSpoolReader {
      data: file.0,
      off: 0,
    })
  }

  async fn cleanup_file(&self, _file: Self::File, _cleanup_errs: &Cell<u64>) {}

  async fn drain_pending_unlinks(&self, _cleanup_errs: &Cell<u64>) {}
}

/// In-memory external snapshot store paired with [`CrashableMemLog`].
#[derive(Clone)]
pub struct MemSnapStore(Rc<RefCell<MemState>>);

/// In-memory chunk reader over an externally persisted snapshot in [`MemSnapStore`].
pub struct MemSnapReader(Vec<u8>);

impl SnapPayloadReader for MemSnapReader {
  async fn read_chunk_at(
    &mut self,
    offset: u64,
    max_bytes: usize,
    mut buf: Vec<u8>,
  ) -> DriverResult<(usize, Vec<u8>)> {
    let Ok(off) = usize::try_from(offset) else {
      return Ok((0, buf));
    };
    if off >= self.0.len() {
      return Ok((0, buf));
    }
    let n = (self.0.len() - off).min(max_bytes);
    buf.clear();
    buf.extend_from_slice(&self.0[off..off + n]);
    Ok((n, buf))
  }

  async fn close(self) {}
}

impl SnapPayloadStore for MemSnapStore {
  type Reader = MemSnapReader;

  async fn open_reader(&self, epoch: u64) -> DriverResult<Self::Reader> {
    let st = self.0.borrow();
    let Some(bytes) = st.snapshots.get(&epoch) else {
      return Err(DriverErr::CorruptSnapshot);
    };
    Ok(MemSnapReader(bytes.clone()))
  }

  async fn prune_snapshots(
    &self,
    keep_epoch: Option<u64>,
    pinned_epochs: &[u64],
  ) -> DriverResult<()> {
    let mut st = self.0.borrow_mut();
    st.snapshots
      .retain(|&ep, _| keep_epoch.is_some_and(|keep| ep == keep) || pinned_epochs.contains(&ep));
    Ok(())
  }
}
