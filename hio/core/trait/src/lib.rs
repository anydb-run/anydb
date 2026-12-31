#![cfg_attr(not(feature = "std"), no_std)]
//! Pure contract layer shared by every hio backend.
//!
//! The crate compiles under `#![no_std]` with `alloc` by default. The optional
//! `std` feature adds lossless conversions between [`IoError`], the path views
//! and the standard library types; it changes no contract signature.

extern crate alloc;

/// Nanoseconds in one second.
///
/// This is the single source of the constant for every layer, so platform
/// timeout conversions share one value and one type.
pub const NS_PER_SEC: u64 = 1_000_000_000;

mod aux;
mod bitdir;
mod buf;
mod cap;
mod deadline;
mod driver;
mod error;
mod ewma;
mod fs;
mod gso;
#[cfg(feature = "idle")]
mod idle;
mod mount;
mod net;
mod path;
mod proc;
mod profile;
mod sched;
mod shm;
mod signal;
mod stream;
mod tcp;
mod text;
mod topo;
mod tty;
mod udp;
mod uds;
mod wake;
mod watch;
mod yield_once;

pub use aux::AuxDrain;
pub use bitdir::BitDir;
pub use buf::{
  BatchMutRawGuard, BatchRawGuard, BufRawGuard, IoBuf, IoBufMut, IoSliceMutRaw, IoSliceRaw,
  IoVecBuf, IoVecBufMut, RawGuard, SetLen, UdpBatch, UdpBatchMut, UdpPktMeta, VecMutRawGuard,
  VecRawGuard,
};
pub use cap::{Cap, ReactorKind};
pub use deadline::{DeadlineElapsed, DeadlineNs};
pub use driver::{DriverCfg, DriverCfgError, DriverPair, IoDriver, Platform, PollMode, SetupTier};
pub use error::foreign_handle;
/// Completion result that hands the buffer back together with the outcome.
pub use error::{BufResult, ErrorKind, IoError, IoResult};
pub use ewma::EwmaWatermark;
pub use fs::{
  Advise, AsDriverFile, BulkDirEntry, DirEntry, FileStat, FsBulkDirDriver, FsDriver, FsExtDriver,
  OpenOpt, SendFileDriver, SyncMode, VolumeInfo,
};
pub use gso::{
  GSO_MAX_PAYLOAD_V4, GSO_MAX_PAYLOAD_V6, GSO_SEG_CAP, batch_byte_cnt, check_gso_seg_cnt,
  gso_fit_cnt, gso_seg_cnt, gso_window, max_gso_payload, max_gso_payload_for_domain,
};
#[cfg(feature = "idle")]
pub use idle::{
  IDLE_DRAIN_CAP, IdleEvent, IdleKey, IdleParkMaybeResult, IdleParkResult, IdlePoll, IdlePollDriver,
};
pub use mount::{
  MountEvent, MountEventKind, MountWatchDriver, diff_mount_li, diff_mount_snapshot, overflow_event,
  sort_mount_li,
};
#[cfg(feature = "std")]
pub use net::NetStdDriver;
pub use net::{Domain, NetDriver, NetExtDriver, Shutdown, SockCfg, SockKeepAlive, SockType};
#[cfg(all(feature = "std", not(unix)))]
pub use path::PathConvError;
#[cfg(all(feature = "std", windows))]
pub use path::wtf8_decode_at;
pub use path::{IntoPathView, PathOwned, PathView};
pub use proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, SpawnedProc, StdioMode};
pub use profile::{DEFAULT_IO_SHARE, HardwareProfile, ProfileEnv, ProfilePreset};
pub use sched::{Clock, LocalSpawn, MockClock, ReclaimHook};
pub use shm::{SharedPark, ShmDriver, ShmRegion, SyncScope, WaitOutcome};
pub use signal::{SignalDriver, SignalKind, SignalSet, SignalSetIter};
pub use stream::{
  AsyncReadAtRent, AsyncReadManaged, AsyncReadRent, AsyncReadRentVec, AsyncReadable,
  AsyncWriteAtRent, AsyncWriteRent, AsyncWriteRentVec,
};
pub use tcp::{AsDriverSock, AsKtlsFd, KtlsCipher, KtlsKey, KtlsVersion, TcpDriver};
pub(crate) use text::TXT_UDP_EMPTY_CAP;
pub use text::{
  TXT_ADDR_LEN, TXT_APPEND_TRUNCATE, TXT_BATCH_ADDR, TXT_BATCH_CAP, TXT_ENV_KEY, TXT_FAMILY,
  TXT_FILE_CLOSED, TXT_FOREIGN_FILE, TXT_FOREIGN_HANDLE, TXT_FOREIGN_MOUNT, TXT_FOREIGN_SIGNAL,
  TXT_FOREIGN_SOCK, TXT_FOREIGN_UNBOUND, TXT_FOREIGN_WATCH, TXT_NO_ACCESS, TXT_OPT_RANGE,
  TXT_PASS_CAP_ZERO, TXT_PATH_ABSTRACT, TXT_PATH_EMPTY, TXT_PATH_LONG, TXT_PATH_NUL, TXT_POOL_CFG,
  TXT_POOL_EMPTY, TXT_SEG_ZERO, TXT_SHM_LEN, TXT_SHM_SHORT, TXT_SIGNAL_EMPTY_SET,
  TXT_SIGNAL_UNSUPPORTED, TXT_WRITE_REQUIRED,
};
pub use topo::{CoreId, CoreKind, CpuInfo, NumaId, Placement, Topology};
pub use tty::{TtyDriver, TtyInfo};
pub use udp::{
  UdpDriver, batch_recv_cnt, batch_send_cnt, check_udp_batch_cap, check_udp_cap, udp_empty_cap_err,
};
pub use uds::{MAX_PASS_FD, UdsDriver, UdsHandlePassDriver};
pub use wake::{DropReturn, DropTicket, RemoteWake, UiWakeAdapter, WakeRaw, WakeSink};
pub use watch::{
  DirEvent, DirEventKind, ProcExitStatus, RawPollKind, RawPollReady, WatchDriver, WatchFilter,
};
pub use yield_once::yield_once;

/// Byte size of `T`, reached through the 2024 prelude.
///
/// Keeps the exported macros free of absolute paths such as
/// `::core::mem::size_of` in their expansion.
#[doc(hidden)]
pub const fn __size_of<T>() -> usize {
  size_of::<T>()
}

/// Byte alignment of `T`, reached through the 2024 prelude.
#[doc(hidden)]
pub const fn __align_of<T>() -> usize {
  align_of::<T>()
}

/// Fails compilation when `$ty` violates its pinned byte count.
///
/// Two forms share one check:
///
/// - `assert_size!(T, 64)` pins the size to exactly 64 bytes.
/// - `assert_size!(T <= 24)` allows shrinking but forbids growth past 24 bytes.
///
/// Expands to an anonymous constant, so it costs nothing at run time. It works
/// at module scope and inside a function body, but `$ty` must be concrete: a
/// const item cannot name a generic parameter. Both forms accept any type: the
/// upper-bound form munches the type as token trees up to the `<=` separator
/// and re-parses it as a whole, so module paths, generics and arrays all work,
/// as in `inner::Pair<u64> <= 16` or `[u8; 24] <= 24`.
#[macro_export]
macro_rules! assert_size {
  (@check $ty:ty, $size:expr, $op:tt $(,)?) => {
    const _: () = assert!(
      $crate::__size_of::<$ty>() $op $size,
      "type size violates the pinned layout bound",
    );
  };
  // A `ty` fragment cannot be followed by `<=`, so munch one token tree per
  // step until the separator, then re-parse the accumulated tokens as one type.
  (@split [ $($ty:tt)* ] <= $bound:expr $(,)?) => {
    $crate::assert_size!(@check $($ty)*, $bound, <=);
  };
  (@split [ $($ty:tt)* ] $head:tt $($rest:tt)*) => {
    $crate::assert_size!(@split [ $($ty)* $head ] $($rest)*);
  };
  ($ty:ty, $size:expr $(,)?) => {
    $crate::assert_size!(@check $ty, $size, ==);
  };
  ($($ty:tt)+) => {
    $crate::assert_size!(@split [] $($ty)+);
  };
}

/// Fails compilation when `$ty` is not aligned to exactly `$align` bytes.
#[macro_export]
macro_rules! assert_align {
  ($ty:ty, $align:expr $(,)?) => {
    const _: () = assert!(
      $crate::__align_of::<$ty>() == $align,
      "type alignment differs from the pinned alignment",
    );
  };
}
