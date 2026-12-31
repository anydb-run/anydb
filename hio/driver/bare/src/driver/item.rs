//! Descriptor records exchanged with the board.

use core::mem::size_of;

use hio_trait::{assert_align, assert_size};

/// Byte count of the per-slot result buffer handed to the device.
///
/// The buffer is large enough for `FileStat` and for any future fixed-size
/// metadata record; operations with a smaller result write only their prefix.
///
/// Only the filesystem slice reads a device-written record back, so the buffer
/// and this constant are gated on [`crate::driver::BareDriver::read_out`].
#[cfg(feature = "fs")]
pub(crate) const BARE_OUT_BYTE: usize = 128;

/// Alignment of the per-slot result buffer.
///
/// Sixteen bytes covers `FileStat` and every fixed-size metadata record a board
/// may add, so a board can write the record with one naturally aligned store.
///
/// Only the fixed-size result read checks against it, so the constant is gated
/// on the filesystem slice that owns [`crate::driver::BareDriver::read_out`].
#[cfg(feature = "fs")]
pub(crate) const BARE_OUT_ALIGN: usize = 16;

/// Slot key reserved for fire-and-forget control descriptors.
///
/// A real key always carries a non-zero generation in its upper half, so zero
/// cannot collide with an operation slot.
pub(crate) const BARE_CTRL_KEY: u64 = 0;

/// Device class that owns a descriptor queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BareQueue {
  /// Block-device and file-system operations.
  Blk,
  /// Network, process and raw-handle operations.
  Net,
}

/// One descriptor handed to the board.
///
/// The layout is fixed because a board may copy it straight into a DMA ring.
/// Fields the operation does not use are zero.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BareSubmitItem {
  /// Slot that receives the completion, or `BARE_CTRL_KEY` for a control
  /// descriptor that posts no completion.
  pub slot_key: u64,
  /// File, socket, watch or process handle.
  pub handle: u64,
  /// File offset, or a second scalar argument.
  pub off: u64,
  /// Input buffer address, or the first path address.
  pub addr: u64,
  /// Optional output buffer address; only the filesystem slice sets one.
  pub out_addr: u64,
  /// First extra scalar argument.
  pub arg0: u64,
  /// Second extra scalar argument.
  pub arg1: u64,
  /// Operation selector; the meaning is fixed by the feature module.
  pub op: u16,
  /// Operation specific bit word.
  pub flag: u16,
  /// Input buffer length in bytes.
  pub len: u32,
  /// Output buffer length in bytes.
  pub out_len: u32,
  /// Explicit padding.
  ///
  /// The scalar tail is exactly sixteen bytes, so the C record has no implicit
  /// hole between the two narrow fields and the address fields above them.
  pub _pad: u32,
}

impl BareSubmitItem {
  /// A zeroed descriptor, usable as a fixed buffer initializer.
  pub const EMPTY: Self = Self {
    slot_key: BARE_CTRL_KEY,
    handle: 0,
    off: 0,
    addr: 0,
    out_addr: 0,
    arg0: 0,
    arg1: 0,
    op: 0,
    flag: 0,
    len: 0,
    out_len: 0,
    _pad: 0,
  };
}

assert_size!(BareSubmitItem, 72);
assert_align!(BareSubmitItem, 8);

/// The record has no implicit padding: every byte is a named field.
const _: () = assert!(
  size_of::<BareSubmitItem>() == 7 * size_of::<u64>() + 2 * size_of::<u16>() + 3 * size_of::<u32>()
);

/// Request fields shared by every operation constructor.
#[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct BareReq {
  pub(crate) op: u16,
  pub(crate) flag: u16,
  pub(crate) handle: u64,
  pub(crate) off: u64,
  pub(crate) addr: u64,
  pub(crate) len: u32,
  pub(crate) arg0: u64,
  pub(crate) arg1: u64,
  pub(crate) out_len: u32,
}
