//! Crash-injectable in-memory durable log preserving persist-before-send semantics.

use std::{cell::RefCell, rc::Rc};

use anydb_spi_cluster::{DriverErr, DriverResult, DurableLog, LogFrame, LogSnapshot};
use anydb_spi_type::Epoch;
use ihash::hash32;

const FRAME_MAGIC: u32 = 0x414E_594C;
const FRAME_HEADER_LEN: usize = 4 + 8 + 8 + 4 + 4;

/// Fault injection point modeling power loss during WAL, epoch, or checkpoint transitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashPoint {
  /// Power loss before appending bytes to the WAL.
  BeforeWalWrite,
  /// Partial truncated frame written to WAL tail before power loss.
  TornWalTail,
  /// WAL frame synced durably, then power loss occurs before releasing outbound reply.
  AfterWalSyncBeforeReply,
  /// Checkpoint written to temp storage, then power loss occurs before atomic rename.
  BeforeSnapRename,
  /// Checkpoint renamed atomically, then power loss occurs before WAL truncation.
  AfterSnapRenameBeforeWalTruncate,
  /// Power loss before persisting a monotonic fencing epoch watermark.
  BeforeEpochSync,
}

#[derive(Default)]
struct MemLogState {
  checkpoint: Vec<u8>,
  checkpoint_index: u64,
  epoch: Epoch,
  wal: Vec<u8>,
}

/// Computes the deterministic checksum for a log frame header and payload.
pub fn frame_checksum(index: u64, epoch: Epoch, payload: &[u8]) -> u32 {
  let mut buf = Vec::with_capacity(16 + payload.len());
  buf.extend_from_slice(&index.to_le_bytes());
  buf.extend_from_slice(&epoch.0.to_le_bytes());
  buf.extend_from_slice(payload);
  hash32(&buf)
}

fn encode_frame(frame: &LogFrame, out: &mut Vec<u8>) -> DriverResult<()> {
  let payload_len = u32::try_from(frame.payload.len())
    .map_err(|_| DriverErr::Internal("log frame payload exceeds u32".into()))?;
  let checksum = if frame.checksum == 0 {
    frame_checksum(frame.index, frame.epoch, &frame.payload)
  } else {
    frame.checksum
  };
  out.extend_from_slice(&FRAME_MAGIC.to_le_bytes());
  out.extend_from_slice(&frame.index.to_le_bytes());
  out.extend_from_slice(&frame.epoch.0.to_le_bytes());
  out.extend_from_slice(&payload_len.to_le_bytes());
  out.extend_from_slice(&checksum.to_le_bytes());
  out.extend_from_slice(&frame.payload);
  Ok(())
}

fn read_u32(slice: &[u8]) -> Option<u32> {
  let arr: [u8; 4] = slice.try_into().ok()?;
  Some(u32::from_le_bytes(arr))
}

fn read_u64(slice: &[u8]) -> Option<u64> {
  let arr: [u8; 8] = slice.try_into().ok()?;
  Some(u64::from_le_bytes(arr))
}

/// Decodes valid frames from `wal`, returning `(frame_li, valid_len, torn)`.
fn decode_wal(wal: &[u8]) -> (Vec<LogFrame>, usize, bool) {
  let mut frame_li = Vec::new();
  let mut offset = 0usize;
  let mut torn = false;

  while offset < wal.len() {
    let Some(header) = wal.get(offset..offset + FRAME_HEADER_LEN) else {
      torn = true;
      break;
    };
    let Some(magic_raw) = header.get(0..4).and_then(read_u32) else {
      torn = true;
      break;
    };
    if magic_raw != FRAME_MAGIC {
      torn = true;
      break;
    }
    let Some(index) = header.get(4..12).and_then(read_u64) else {
      torn = true;
      break;
    };
    let Some(epoch_raw) = header.get(12..20).and_then(read_u64) else {
      torn = true;
      break;
    };
    let Some(payload_len) = header.get(20..24).and_then(read_u32) else {
      torn = true;
      break;
    };
    let Some(checksum) = header.get(24..28).and_then(read_u32) else {
      torn = true;
      break;
    };
    let payload_start = offset + FRAME_HEADER_LEN;
    let Some(payload_end) = payload_start.checked_add(payload_len as usize) else {
      torn = true;
      break;
    };
    let Some(payload) = wal.get(payload_start..payload_end) else {
      torn = true;
      break;
    };
    let epoch = Epoch(epoch_raw);
    if frame_checksum(index, epoch, payload) != checksum {
      torn = true;
      break;
    }
    frame_li.push(LogFrame {
      index,
      epoch,
      payload: payload.to_vec(),
      checksum,
    });
    offset = payload_end;
  }

  (frame_li, offset, torn)
}

/// Deterministic per-core in-memory durable log supporting power-loss fault injection.
#[derive(Clone)]
pub struct CrashableMemLog {
  state: Rc<RefCell<MemLogState>>,
  epoch: Epoch,
  armed: Option<CrashPoint>,
  strict_torn: bool,
  last_torn_offset: Option<u64>,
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
      state: Rc::new(RefCell::new(MemLogState::default())),
      epoch: Epoch(0),
      armed: None,
      strict_torn: false,
      last_torn_offset: None,
    }
  }

  /// Arms a single-shot simulated power loss at `point`.
  pub fn arm_crash(&mut self, point: CrashPoint) {
    self.armed = Some(point);
  }

  /// When `strict` is `true`, `load` returns [`DriverErr::TornLog`] instead of truncating.
  pub fn set_strict_torn(&mut self, strict: bool) {
    self.strict_torn = strict;
  }

  /// Appends arbitrary trailing bytes directly into the WAL to simulate tail corruption.
  pub fn inject_torn_tail(&mut self, byte_li: &[u8]) {
    self.state.borrow_mut().wal.extend_from_slice(byte_li);
  }

  /// Truncates any invalid tail bytes and returns the byte offset where truncation occurred.
  pub fn truncate_torn_tail(&mut self) -> Option<u64> {
    let mut st = self.state.borrow_mut();
    let (_, valid_len, torn) = decode_wal(&st.wal);
    if torn {
      st.wal.truncate(valid_len);
      let off = valid_len as u64;
      self.last_torn_offset = Some(off);
      Some(off)
    } else {
      None
    }
  }

  /// Creates a fresh handle observing only previously durable state across a reboot.
  pub fn reboot(&self) -> Self {
    Self {
      state: Rc::clone(&self.state),
      epoch: Epoch(0),
      armed: None,
      strict_torn: self.strict_torn,
      last_torn_offset: None,
    }
  }

  /// Returns the current durable WAL byte length.
  pub fn wal_len(&self) -> usize {
    self.state.borrow().wal.len()
  }

  /// Returns `true` when a durable checkpoint image exists.
  pub fn has_checkpoint(&self) -> bool {
    !self.state.borrow().checkpoint.is_empty()
  }

  /// Returns the local cached fencing epoch.
  pub const fn epoch(&self) -> Epoch {
    self.epoch
  }

  /// Returns the durably persisted fencing epoch watermark.
  pub fn synced_epoch(&self) -> Epoch {
    self.state.borrow().epoch
  }

  /// Returns the torn-tail offset detected during the most recent `load` or truncate.
  pub const fn last_torn_offset(&self) -> Option<u64> {
    self.last_torn_offset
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
  async fn load(&mut self) -> DriverResult<LogSnapshot> {
    let mut st = self.state.borrow_mut();
    let (frame_li, valid_len, torn) = decode_wal(&st.wal);
    if torn {
      let off = valid_len as u64;
      self.last_torn_offset = Some(off);
      if self.strict_torn {
        return Err(DriverErr::TornLog { offset: off });
      }
      st.wal.truncate(valid_len);
    } else {
      self.last_torn_offset = None;
    }
    self.epoch = st.epoch;
    Ok(LogSnapshot {
      epoch: st.epoch,
      checkpoint_index: st.checkpoint_index,
      checkpoint: st.checkpoint.clone(),
      frame_li,
    })
  }

  async fn append_batch(&mut self, frame_li: &[LogFrame]) -> DriverResult<u64> {
    if self.take_crash(CrashPoint::BeforeWalWrite) {
      return Err(DriverErr::Io("simulated power loss before wal write".into()));
    }
    let mut encoded = Vec::new();
    for frame in frame_li {
      if frame.epoch < self.epoch {
        return Err(DriverErr::StaleEpoch {
          expected: self.epoch,
          actual: frame.epoch,
        });
      }
      encode_frame(frame, &mut encoded)?;
    }
    if encoded.is_empty() {
      return Ok(self.state.borrow().wal.len() as u64);
    }
    if self.take_crash(CrashPoint::TornWalTail) {
      let mut st = self.state.borrow_mut();
      let offset = st.wal.len() as u64;
      let half = (encoded.len() / 2).max(1);
      if let Some(prefix) = encoded.get(..half) {
        st.wal.extend_from_slice(prefix);
      }
      self.last_torn_offset = Some(offset);
      return Err(DriverErr::TornLog { offset });
    }
    let new_len = {
      let mut st = self.state.borrow_mut();
      st.wal.extend_from_slice(&encoded);
      st.wal.len() as u64
    };
    if self.take_crash(CrashPoint::AfterWalSyncBeforeReply) {
      return Err(DriverErr::Io(
        "simulated power loss after wal sync before reply".into(),
      ));
    }
    Ok(new_len)
  }

  async fn replace_checkpoint(
    &mut self,
    epoch: Epoch,
    checkpoint_index: u64,
    checkpoint: &[u8],
  ) -> DriverResult<()> {
    if epoch < self.epoch {
      return Err(DriverErr::StaleEpoch {
        expected: self.epoch,
        actual: epoch,
      });
    }
    if self.take_crash(CrashPoint::BeforeSnapRename) {
      return Err(DriverErr::Io(
        "simulated power loss before snapshot rename".into(),
      ));
    }
    {
      let mut st = self.state.borrow_mut();
      st.checkpoint = checkpoint.to_vec();
      st.checkpoint_index = checkpoint_index;
      st.epoch = Epoch(st.epoch.0.max(epoch.0));
    }
    if self.take_crash(CrashPoint::AfterSnapRenameBeforeWalTruncate) {
      return Err(DriverErr::Io(
        "simulated power loss after snapshot rename before wal truncate".into(),
      ));
    }
    self.state.borrow_mut().wal.clear();
    self.epoch = Epoch(self.epoch.0.max(epoch.0));
    Ok(())
  }

  async fn sync_epoch(&mut self, epoch: Epoch) -> DriverResult<()> {
    let cur = self.state.borrow().epoch;
    if epoch < cur {
      return Err(DriverErr::StaleEpoch {
        expected: cur,
        actual: epoch,
      });
    }
    if self.take_crash(CrashPoint::BeforeEpochSync) {
      return Err(DriverErr::Io(
        "simulated power loss before epoch sync".into(),
      ));
    }
    self.state.borrow_mut().epoch = epoch;
    self.epoch = epoch;
    Ok(())
  }
}
