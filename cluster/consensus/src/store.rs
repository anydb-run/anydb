//! Durable storage trait, atomic filesystem WAL/checkpoint log, and crash-testable memory log.

use std::{
  cell::RefCell,
  fs::{self, File, OpenOptions},
  io::{self, Write},
  path::{Path, PathBuf},
  rc::Rc,
};

use quepaxa_io::PersistRecord;

use crate::{
  codec::{decode_checkpoint, decode_wal_stream, encode_frame},
  error::{DriverErr, DriverResult},
};

const CKPT_FILE: &str = "checkpoint.bin";
const CKPT_TMP_FILE: &str = "checkpoint.tmp";
const WAL_FILE: &str = "wal.log";

/// Durable write-ahead log and atomic checkpoint store backing [`crate::WitnessDriver`].
pub trait DurableLog {
  /// Loads all durable records starting from the latest verified checkpoint.
  fn load(&mut self) -> DriverResult<Vec<PersistRecord>>;

  /// Appends an incremental batch durably before any dependent reply is sent.
  fn append_batch(&mut self, records: &[PersistRecord]) -> DriverResult<()>;

  /// Atomically replaces the checkpoint with `records` and truncates older WAL entries.
  fn replace_checkpoint(&mut self, records: &[PersistRecord]) -> DriverResult<()>;
}

/// Validates every embedded snapshot checksum before writing to durable storage.
pub(crate) fn verify_records_snapshots(records: &[PersistRecord]) -> DriverResult<()> {
  for rec in records {
    if let PersistRecord::Snapshot(snap) = rec
      && !snap.verify()
    {
      return Err(DriverErr::CorruptSnapshot);
    }
  }
  Ok(())
}

fn map_io(err: io::Error) -> DriverErr {
  DriverErr::Io(err.to_string().into())
}

fn sync_dir_best_effort(dir: &Path) {
  if let Ok(file) = File::open(dir) {
    let _ = file.sync_all();
  }
}

/// Atomic filesystem-backed WAL and checkpoint log.
pub struct FsDurableLog {
  dir: PathBuf,
  epoch: u64,
}

impl FsDurableLog {
  /// Opens or initializes a witness log directory, removing any stale temporary checkpoint.
  pub fn open(dir: PathBuf) -> DriverResult<Self> {
    fs::create_dir_all(&dir).map_err(map_io)?;
    let tmp = dir.join(CKPT_TMP_FILE);
    if tmp.exists() {
      let _ = fs::remove_file(&tmp);
      sync_dir_best_effort(&dir);
    }
    Ok(Self { dir, epoch: 0 })
  }

  /// Returns the current checkpoint epoch tag.
  pub const fn epoch(&self) -> u64 {
    self.epoch
  }

  /// Returns the path of the atomic checkpoint file.
  pub fn checkpoint_path(&self) -> PathBuf {
    self.dir.join(CKPT_FILE)
  }

  /// Returns the path of the write-ahead log file.
  pub fn wal_path(&self) -> PathBuf {
    self.dir.join(WAL_FILE)
  }
}

impl DurableLog for FsDurableLog {
  fn load(&mut self) -> DriverResult<Vec<PersistRecord>> {
    let mut records = Vec::new();
    let mut ckpt_epoch = 0_u64;
    let ckpt_path = self.checkpoint_path();
    if ckpt_path.exists() {
      let bytes = fs::read(&ckpt_path).map_err(map_io)?;
      let (epoch, ckpt_recs) = decode_checkpoint(&bytes)?;
      ckpt_epoch = epoch;
      records.extend(ckpt_recs);
    }
    self.epoch = ckpt_epoch;

    let wal_path = self.wal_path();
    if wal_path.exists() {
      let bytes = fs::read(&wal_path).map_err(map_io)?;
      let (wal_recs, valid_len) = decode_wal_stream(&bytes, ckpt_epoch)?;
      records.extend(wal_recs);
      if valid_len < bytes.len() {
        let file = OpenOptions::new().write(true).open(&wal_path).map_err(map_io)?;
        file.set_len(valid_len as u64).map_err(map_io)?;
        file.sync_all().map_err(map_io)?;
      }
    }
    Ok(records)
  }

  fn append_batch(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    verify_records_snapshots(records)?;
    let frame = encode_frame(self.epoch, records)?;
    let mut file = OpenOptions::new()
      .create(true)
      .append(true)
      .open(self.wal_path())
      .map_err(map_io)?;
    file.write_all(&frame).map_err(map_io)?;
    file.sync_all().map_err(map_io)
  }

  fn replace_checkpoint(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    verify_records_snapshots(records)?;
    let next_epoch = self.epoch.saturating_add(1);
    let frame = encode_frame(next_epoch, records)?;
    let tmp_path = self.dir.join(CKPT_TMP_FILE);
    {
      let mut tmp = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp_path)
        .map_err(map_io)?;
      tmp.write_all(&frame).map_err(map_io)?;
      tmp.sync_all().map_err(map_io)?;
    }
    fs::rename(&tmp_path, self.checkpoint_path()).map_err(map_io)?;
    sync_dir_best_effort(&self.dir);
    let wal_path = self.wal_path();
    let wal = OpenOptions::new()
      .create(true)
      .write(true)
      .truncate(true)
      .open(&wal_path)
      .map_err(map_io)?;
    wal.sync_all().map_err(map_io)?;
    self.epoch = next_epoch;
    Ok(())
  }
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
struct MemState {
  checkpoint: Vec<u8>,
  wal: Vec<u8>,
  epoch: u64,
}

/// Deterministic in-memory durable log supporting targeted power-loss injection.
#[derive(Clone)]
pub struct CrashableMemLog {
  state: Rc<RefCell<MemState>>,
  epoch: u64,
  armed: Option<CrashPoint>,
}

impl Default for CrashableMemLog {
  fn default() -> Self {
    Self::new()
  }
}

impl CrashableMemLog {
  /// Creates an empty crash-injectable durable log.
  pub fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(MemState::default())),
      epoch: 0,
      armed: None,
    }
  }

  /// Arms a single-shot simulated power loss at `point`.
  pub fn arm_crash(&mut self, point: CrashPoint) {
    self.armed = Some(point);
  }

  /// Creates a fresh log handle observing only previously durable bytes.
  pub fn reboot(&self) -> Self {
    Self {
      state: Rc::clone(&self.state),
      epoch: 0,
      armed: None,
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

  fn take_crash(&mut self, point: CrashPoint) -> bool {
    if self.armed == Some(point) {
      self.armed = None;
      true
    } else {
      false
    }
  }
}

impl DurableLog for CrashableMemLog {
  fn load(&mut self) -> DriverResult<Vec<PersistRecord>> {
    let mut records = Vec::new();
    let mut st = self.state.borrow_mut();
    let ckpt_epoch = if st.checkpoint.is_empty() {
      0
    } else {
      let (epoch, ckpt_recs) = decode_checkpoint(&st.checkpoint)?;
      records.extend(ckpt_recs);
      epoch
    };
    st.epoch = ckpt_epoch;
    self.epoch = ckpt_epoch;
    if !st.wal.is_empty() {
      let (wal_recs, valid_len) = decode_wal_stream(&st.wal, ckpt_epoch)?;
      records.extend(wal_recs);
      if valid_len < st.wal.len() {
        st.wal.truncate(valid_len);
      }
    }
    Ok(records)
  }

  fn append_batch(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    verify_records_snapshots(records)?;
    if self.take_crash(CrashPoint::BeforeWalWrite) {
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    let frame = encode_frame(self.epoch, records)?;
    if self.take_crash(CrashPoint::TornWalTail) {
      let half = (frame.len() / 2).max(1);
      self.state.borrow_mut().wal.extend_from_slice(&frame[..half]);
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    self.state.borrow_mut().wal.extend_from_slice(&frame);
    if self.take_crash(CrashPoint::AfterWalSyncBeforeReply) {
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    Ok(())
  }

  fn replace_checkpoint(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    verify_records_snapshots(records)?;
    let next_epoch = self.epoch.saturating_add(1);
    let frame = encode_frame(next_epoch, records)?;
    if self.take_crash(CrashPoint::BeforeSnapRename) {
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    {
      let mut st = self.state.borrow_mut();
      st.checkpoint = frame;
      st.epoch = next_epoch;
    }
    if self.take_crash(CrashPoint::AfterSnapRenameBeforeWalTruncate) {
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    self.state.borrow_mut().wal.clear();
    self.epoch = next_epoch;
    Ok(())
  }
}
