//! Deterministic in-memory [`VolStore`] implementation with alignment, grow, and discard tracking.

use std::{cell::RefCell, rc::Rc};

use anydb_spi_obj::{UnsupportedPinned, VolErr, VolKind, VolResult, VolStore};

struct MemVolState {
  align_byte: u32,
  known_capacity: u64,
  backing_capacity: u64,
  staging: Vec<u8>,
  durable: Vec<u8>,
  dirty: bool,
  flush_cnt: u64,
  discard_li: Vec<(u64, u64)>,
}

impl MemVolState {
  fn check_range(&self, offset: u64, len: u64, use_known_cap: bool) -> VolResult<(usize, usize)> {
    let align = u64::from(self.align_byte);
    if !offset.is_multiple_of(align) || !len.is_multiple_of(align) {
      return Err(VolErr::Unaligned {
        offset,
        align: self.align_byte,
      });
    }
    let cap = if use_known_cap {
      self.known_capacity
    } else {
      self.backing_capacity
    };
    let end = offset.checked_add(len).ok_or(VolErr::OutOfBounds {
      end: u64::MAX,
      capacity: cap,
    })?;
    if end > cap {
      return Err(VolErr::OutOfBounds { end, capacity: cap });
    }
    let start_idx =
      usize::try_from(offset).map_err(|_| VolErr::OutOfBounds { end, capacity: cap })?;
    let end_idx = usize::try_from(end).map_err(|_| VolErr::OutOfBounds { end, capacity: cap })?;
    Ok((start_idx, end_idx))
  }
}

/// Shareable single-core in-memory storage volume double.
#[derive(Clone)]
pub struct MemVolStore {
  state: Rc<RefCell<MemVolState>>,
}

impl MemVolStore {
  /// Creates a zero-initialized in-memory volume with `capacity_byte` and `align_byte`.
  pub fn new(capacity_byte: u64, align_byte: u32) -> VolResult<Self> {
    if align_byte == 0 || !align_byte.is_power_of_two() {
      return Err(VolErr::Unsupported(
        format!("align_byte {align_byte} must be a non-zero power of two").into(),
      ));
    }
    if !capacity_byte.is_multiple_of(u64::from(align_byte)) {
      return Err(VolErr::Unaligned {
        offset: capacity_byte,
        align: align_byte,
      });
    }
    let cap = usize::try_from(capacity_byte)
      .map_err(|_| VolErr::Backend("mem volume capacity exceeds usize".into()))?;
    Ok(Self {
      state: Rc::new(RefCell::new(MemVolState {
        align_byte,
        known_capacity: capacity_byte,
        backing_capacity: capacity_byte,
        staging: vec![0_u8; cap],
        durable: vec![0_u8; cap],
        dirty: false,
        flush_cnt: 0,
        discard_li: Vec::new(),
      })),
    })
  }

  /// Simulates an online block device resize (`lvextend` / `growpart`) visible after `refresh_capacity`.
  pub fn grow_to(&self, new_capacity_byte: u64) -> VolResult<()> {
    let mut st = self.state.borrow_mut();
    let align = u64::from(st.align_byte);
    if !new_capacity_byte.is_multiple_of(align) {
      return Err(VolErr::Unaligned {
        offset: new_capacity_byte,
        align: st.align_byte,
      });
    }
    if new_capacity_byte < st.backing_capacity {
      return Err(VolErr::Unsupported(
        "grow_to cannot shrink backing volume capacity".into(),
      ));
    }
    let cap = usize::try_from(new_capacity_byte)
      .map_err(|_| VolErr::Backend("mem volume capacity exceeds usize".into()))?;
    st.staging.resize(cap, 0);
    st.durable.resize(cap, 0);
    st.backing_capacity = new_capacity_byte;
    Ok(())
  }

  /// Returns all `(offset, len)` ranges passed to [`VolStore::discard`].
  pub fn discard_li(&self) -> Vec<(u64, u64)> {
    self.state.borrow().discard_li.clone()
  }

  /// Returns how many times [`VolStore::flush`] completed.
  pub fn flush_cnt(&self) -> u64 {
    self.state.borrow().flush_cnt
  }

  /// Whether there are unflushed writes in the staging buffer.
  pub fn is_dirty(&self) -> bool {
    self.state.borrow().dirty
  }

  /// Simulates power loss by dropping unflushed writes while preserving durable flushed state.
  pub fn simulate_crash(&self) {
    let mut st = self.state.borrow_mut();
    st.staging = st.durable.clone();
    st.dirty = false;
  }

  /// Reads flushed durable bytes directly for durability verification in tests.
  pub fn read_durable(&self, offset: u64, len: usize) -> VolResult<Vec<u8>> {
    let st = self.state.borrow();
    let (start, end) = st.check_range(offset, len as u64, true)?;
    Ok(st.durable[start..end].to_vec())
  }
}

impl VolStore for MemVolStore {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    let st = self.state.borrow();
    let (start, end) = st.check_range(offset, buf.len() as u64, true)?;
    buf.copy_from_slice(&st.staging[start..end]);
    Ok(buf.len())
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    let mut st = self.state.borrow_mut();
    let (start, end) = st.check_range(offset, data.len() as u64, true)?;
    st.staging[start..end].copy_from_slice(data);
    st.dirty = true;
    Ok(data.len())
  }

  async fn flush(&self) -> VolResult<()> {
    let st = &mut *self.state.borrow_mut();
    st.durable.copy_from_slice(&st.staging);
    st.dirty = false;
    st.flush_cnt = st.flush_cnt.saturating_add(1);
    Ok(())
  }

  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    let mut st = self.state.borrow_mut();
    let (start, end) = st.check_range(offset, len, true)?;
    st.staging[start..end].fill(0);
    st.dirty = true;
    st.discard_li.push((offset, len));
    Ok(())
  }

  fn capacity_byte(&self) -> u64 {
    self.state.borrow().known_capacity
  }

  async fn refresh_capacity(&self) -> VolResult<u64> {
    let mut st = self.state.borrow_mut();
    st.known_capacity = st.backing_capacity;
    Ok(st.known_capacity)
  }

  fn align_byte(&self) -> u32 {
    self.state.borrow().align_byte
  }

  fn vol_kind(&self) -> VolKind {
    VolKind::Mem
  }
}
