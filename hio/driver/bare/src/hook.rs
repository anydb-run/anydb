//! Board supplied hardware hook.
//!
//! Every method runs on the core that owns the driver, except [`BarePlatHook::ipi_wake`],
//! which a producer core or an external thread may call. Implementations must
//! therefore keep their state interrupt safe: no heap allocation, no blocking
//! lock and no panic. A hook that needs shared state uses IRQ-safe atomics or a
//! lock-free ring, which is why this package exempts atomics from the workspace
//! ban.

#[cfg(any(feature = "fs", feature = "watch"))]
use alloc::vec::Vec;
#[cfg(feature = "shm")]
use core::ptr::NonNull;
use core::{hint::spin_loop, mem::size_of};

#[cfg(feature = "fs")]
use hio_trait::BulkDirEntry;
#[cfg(any(
  feature = "fs",
  feature = "watch",
  feature = "shm",
  feature = "proc",
  feature = "tty"
))]
use hio_trait::IoResult;
#[cfg(feature = "watch")]
use hio_trait::MountEvent;
#[cfg(feature = "signal")]
use hio_trait::SignalSet;
#[cfg(feature = "tty")]
use hio_trait::TtyInfo;
#[cfg(feature = "fs")]
use hio_trait::VolumeInfo;
use hio_trait::{CoreId, assert_align, assert_size};
#[cfg(feature = "proc")]
use hio_trait::{ProcSignal, SpawnOpt, SpawnedProc};

#[cfg(any(feature = "fs", feature = "watch", feature = "shm"))]
use crate::error::BareError;

/// One device completion posted back to the loop thread.
///
/// The layout is fixed: a DMA engine writes it as a plain C record, so the
/// field order, the 16 byte size and the 8 byte alignment never move.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BareDoneItem {
  /// Key of the operation that completed.
  pub slot_key: u64,
  /// Result of the operation: a byte count, a handle, or a negative failure.
  ///
  /// On success it is the actually transferred byte count. A read completion
  /// never exceeds the `len` registered in its descriptor, so the reported
  /// count always fits the buffer capacity.
  pub res: i32,
  /// Operation specific bit word, such as readiness or exit state.
  pub flag: u32,
}

impl BareDoneItem {
  /// A zeroed entry, usable as a fixed buffer initializer.
  pub const EMPTY: Self = Self {
    slot_key: 0,
    res: 0,
    flag: 0,
  };
}

/// Hardware services a bare-metal platform lends to the loop.
///
/// The trait is deliberately small: the driver owns descriptors and slots, the
/// board owns time, power state, inter-core interrupts and the two completion
/// rings.
pub trait BarePlatHook: Send + Sync + 'static {
  /// Monotonic nanosecond reading of the board timer.
  fn now_ns(&self) -> u64;

  /// Long sleep until `until_ns`, or until an inter-core interrupt arrives.
  ///
  /// The implementation must re-read its wake generation and completion count
  /// atomically with entering `wfi`/`hlt`: a wake raised between the driver's
  /// check and the instruction has to keep the core awake instead of being
  /// lost. A wake that is already pending when this method starts returns
  /// without sleeping.
  fn long_sleep_wfi(&self, core: CoreId, until_ns: Option<u64>);

  /// Raises an inter-core interrupt on `core`.
  fn ipi_wake(&self, core: CoreId);

  /// Drains completed block-device operations into `out_li` and reports how
  /// many entries were written.
  fn reap_blk_done_li(&self, out_li: &mut [BareDoneItem]) -> usize;

  /// Drains completed network operations into `out_li` and reports how many
  /// entries were written.
  fn reap_net_done_li(&self, out_li: &mut [BareDoneItem]) -> usize;
}

/// Portable fallback hook that owns no hardware.
///
/// It is useful for a single-core image that only needs the driver skeleton,
/// for documentation examples and for layout checks. Long sleeps spin instead
/// of parking, so a real board replaces it with a hook that drives its timer
/// and interrupt controller.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BareNullHook;

impl BarePlatHook for BareNullHook {
  #[inline]
  fn now_ns(&self) -> u64 {
    0
  }

  #[inline]
  fn long_sleep_wfi(&self, _core: CoreId, _until_ns: Option<u64>) {
    spin_loop();
  }

  #[inline]
  fn ipi_wake(&self, _core: CoreId) {}

  #[inline]
  fn reap_blk_done_li(&self, _out_li: &mut [BareDoneItem]) -> usize {
    0
  }

  #[inline]
  fn reap_net_done_li(&self, _out_li: &mut [BareDoneItem]) -> usize {
    0
  }
}

/// Reserved physical region a board hands to the shared-memory driver.
///
/// `addr` is the directly mapped base the driver reads and writes, `phys` is
/// the physical address or board handle another core or space receives, and
/// `align` is the power-of-two alignment the board guaranteed.
#[cfg(feature = "shm")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BareShmPage {
  /// Directly mapped base address of the region.
  pub addr: NonNull<u8>,
  /// Physical address or board handle used for cross-space transfer.
  pub phys: u64,
  /// Reserved byte length.
  pub len: usize,
  /// Power-of-two alignment of `addr`.
  pub align: usize,
}

/// Read-only volume access for bulk directory enumeration and mount snapshots.
///
/// The board walks its FAT32, GPT or NVMe read-only mount layer directly; the
/// driver never issues block descriptors for these calls. Methods run on the
/// core that owns the driver, so an implementation may take a short board lock
/// but must not block or allocate in interrupt context.
#[cfg(any(feature = "fs", feature = "watch"))]
pub trait BareBlkVolumeHook: Send + Sync + 'static {
  /// Appends the entries of directory `path` into `out_li`.
  #[cfg(feature = "fs")]
  fn read_dir_bulk(&self, _path: &[u8], _out_li: &mut Vec<BulkDirEntry>) -> IoResult<()> {
    Err(BareError::Unsupported.into())
  }

  /// Reports case policy and capacity of the volume hosting `path`.
  #[cfg(feature = "fs")]
  fn volume_info(&self, _path: &[u8]) -> IoResult<VolumeInfo> {
    Err(BareError::Unsupported.into())
  }

  /// Appends the current mount table into `out_li`.
  #[cfg(feature = "watch")]
  fn mount_list(&self, _out_li: &mut Vec<MountEvent>) -> IoResult<()> {
    Err(BareError::Unsupported.into())
  }
}

/// Physical page pool backing the shared-memory driver.
///
/// An implementation reserves contiguous pages from the board's reserved pool.
/// A successful [`BareShmHook::shm_alloc`] transfers ownership of the region to
/// the driver, which returns it through [`BareShmHook::shm_free`] on drop.
#[cfg(feature = "shm")]
pub trait BareShmHook: Send + Sync + 'static {
  /// Reserves and maps at least `len` bytes aligned to `align`.
  fn shm_alloc(&self, len: usize, align: usize) -> IoResult<BareShmPage>;

  /// Adopts a region named by `raw` that another space transferred.
  ///
  /// The board may reject an unknown or already released handle with an
  /// invalid-input error; the default reports that adoption is absent.
  fn shm_adopt(&self, _raw: u64, _len: usize, _align: usize) -> IoResult<BareShmPage> {
    Err(BareError::Unsupported.into())
  }

  /// Returns a region obtained from [`BareShmHook::shm_alloc`] or
  /// [`BareShmHook::shm_adopt`] to the reserved pool.
  fn shm_free(&self, page: BareShmPage);
}

/// Isolated task or address-space slot factory.
///
/// A unikernel creates a lightweight task bound to one core; a hand-written
/// kernel creates a slot with its own page table. Either way `pid` names the
/// slot and the board keeps the state behind it.
#[cfg(feature = "proc")]
pub trait BareProcHook: Send + Sync + 'static {
  /// Creates the isolated slot described by `opt` and returns its pid.
  fn spawn(
    &self,
    program: &[u8],
    opt: &SpawnOpt<'_>,
    inherit_li: &[u64],
  ) -> IoResult<SpawnedProc<u64>>;

  /// Delivers `sig` to the slot named by `pid`.
  fn signal(&self, pid: u32, sig: ProcSignal) -> IoResult<()>;
}

/// Serial, framebuffer or UEFI GOP console control.
#[cfg(feature = "tty")]
pub trait BareConsoleHook: Send + Sync + 'static {
  /// Reports whether `handle` is an interactive console and its grid size.
  fn info(&self, handle: u64) -> IoResult<TtyInfo>;

  /// Switches `handle` to raw mode when `raw` is set, or restores it otherwise.
  ///
  /// Returns the previous raw state, so the driver can restore exactly the mode
  /// the console had before the guard was created.
  fn set_raw(&self, handle: u64, raw: bool) -> IoResult<bool>;
}

/// Interrupt bitmap the board publishes for the signal driver.
///
/// The interrupt handler only sets bits in the board's atomic word;
/// [`BareSignalHook::take_pending`] drains that word on the loop core, so no
/// handler allocates or takes a blocking lock.
#[cfg(feature = "signal")]
pub trait BareSignalHook: Send + Sync + 'static {
  /// Signal kinds this board can deliver.
  fn supported(&self) -> SignalSet {
    SignalSet::ALL
  }

  /// Atomically drains and returns the pending interrupt bitmap.
  fn take_pending(&self) -> SignalSet;
}

/// Domain hooks a board may mount on one [`crate::BareDriver`].
///
/// Each field is optional: a driver without a mounted hook reports
/// `Unsupported`, so the base crate still compiles and runs on a board that
/// implements none of them.
#[cfg(any(
  feature = "fs",
  feature = "watch",
  feature = "shm",
  feature = "proc",
  feature = "tty",
  feature = "signal"
))]
#[derive(Clone, Copy, Default)]
pub(crate) struct BareExtHook {
  #[cfg(any(feature = "fs", feature = "watch"))]
  pub(crate) blk_vol: Option<&'static dyn BareBlkVolumeHook>,
  #[cfg(feature = "shm")]
  pub(crate) shm: Option<&'static dyn BareShmHook>,
  #[cfg(feature = "proc")]
  pub(crate) proc_task: Option<&'static dyn BareProcHook>,
  #[cfg(feature = "tty")]
  pub(crate) console: Option<&'static dyn BareConsoleHook>,
  #[cfg(feature = "signal")]
  pub(crate) signal: Option<&'static dyn BareSignalHook>,
}

assert_size!(BareDoneItem, 16);
assert_align!(BareDoneItem, 8);

/// The completion record has no implicit padding: every byte is a named field.
const _: () = assert!(size_of::<BareDoneItem>() == size_of::<u64>() + 2 * size_of::<u32>());
