//! Probe table and ring-descriptor registration.

use super::*;

/// Words of the probe bit map, one bit per kernel operation code.
const PROBE_WORD_CNT: usize = 4;

/// Bits of a probe bit-map word.
const PROBE_WORD_BIT: u32 = u64::BITS;

/// Support table built from `IORING_REGISTER_PROBE`.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ProbeMap([u64; PROBE_WORD_CNT]);

impl ProbeMap {
  /// Marks `op` as implemented by the kernel.
  #[inline]
  fn set(&mut self, op: u8) {
    let word = usize::from(op) / PROBE_WORD_BIT as usize;
    let bit = u32::from(op) % PROBE_WORD_BIT;
    self.0[word] |= 1u64 << bit;
  }

  /// Reports whether the kernel advertises `op`.
  #[inline]
  pub(crate) fn has(&self, op: u8) -> bool {
    let word = usize::from(op) / PROBE_WORD_BIT as usize;
    let bit = u32::from(op) % PROBE_WORD_BIT;
    self.0[word] & (1u64 << bit) != 0
  }

  /// Builds the table from a filled kernel probe buffer.
  fn from_probe(probe: &IoUringProbe) -> Self {
    let mut map = Self::default();
    let len = usize::from(probe.op_len).min(PROBE_OP_MAX);
    for row in &probe.op_li[..len] {
      if row.flag & IO_URING_OP_SUPPORTED != 0 {
        map.set(row.op);
      }
    }
    map
  }
}

/// Registers the ring descriptor with itself, best effort.
///
/// Returns the descriptor `io_uring_enter` must use, whether the registration
/// happened, and whether register commands may address the ring by its index.
pub(super) fn register_ring_fd(fd: RawFd, feat_flag: u32) -> (RawFd, bool, bool) {
  let mut update = IoUringRsrcUpdate {
    offset: u32::MAX,
    resv: 0,
    data: fd as u64,
  };
  let res = sys_io_uring_register(
    fd,
    IORING_REGISTER_RING_FDS,
    (&raw mut update).cast::<c_void>().cast_const(),
    1,
  );
  if !matches!(res, Ok(1)) {
    return (fd, false, false);
  }
  // From here on register commands address the ring by its registered index,
  // but only when the kernel advertises that path.
  (
    update.offset as RawFd,
    true,
    feat_flag & IORING_FEAT_REG_REG_RING != 0,
  )
}

/// Fills the operation support table, best effort.
pub(super) fn run_probe(fd: RawFd, enter_fd: RawFd, reg_reg_ring: bool) -> ProbeMap {
  let mut probe = IoUringProbe::zeroed();
  let (op, target) = if reg_reg_ring {
    (
      IORING_REGISTER_PROBE | IORING_REGISTER_USE_REGISTERED_RING,
      enter_fd,
    )
  } else {
    (IORING_REGISTER_PROBE, fd)
  };
  if sys_io_uring_register(
    target,
    op,
    (&raw mut probe).cast::<c_void>().cast_const(),
    PROBE_OP_MAX as u32,
  )
  .is_ok()
  {
    ProbeMap::from_probe(&probe)
  } else {
    ProbeMap::default()
  }
}
