//! macOS operating-system backend for hio.

// Every macOS module is gated on the target, so a host build of this package
// has no source reference to the contract crate; naming it here keeps the
// unconditional dependency in use without affecting a macOS build.
#[cfg(not(target_os = "macos"))]
use hio_trait as _;

#[cfg(target_os = "macos")]
mod tune;

#[cfg(all(target_os = "macos", feature = "fs"))]
mod fs;
#[cfg(all(target_os = "macos", feature = "fs"))]
mod fs_bulk;
#[cfg(all(target_os = "macos", feature = "fs"))]
mod fs_ext;
#[cfg(target_os = "macos")]
mod kqueue;
#[cfg(all(target_os = "macos", feature = "watch"))]
mod mount;

#[cfg(all(target_os = "macos", feature = "idle"))]
mod idle;
#[cfg(all(target_os = "macos", feature = "net"))]
mod net;
#[cfg(all(target_os = "macos", feature = "net"))]
mod net_ext;

#[cfg(all(target_os = "macos", feature = "proc"))]
mod proc;

#[cfg(all(target_os = "macos", feature = "shm"))]
mod shm;

#[cfg(all(target_os = "macos", feature = "signal"))]
mod signal;

#[cfg(all(target_os = "macos", feature = "tcp"))]
mod tcp;

#[cfg(target_os = "macos")]
mod topo;

#[cfg(all(target_os = "macos", feature = "tty"))]
mod tty;

#[cfg(all(target_os = "macos", feature = "udp"))]
mod udp;

#[cfg(all(target_os = "macos", feature = "uds"))]
mod uds;
#[cfg(all(target_os = "macos", feature = "uds"))]
mod uds_pass;
#[cfg(all(target_os = "macos", any(feature = "fs", feature = "watch")))]
mod volume;

#[cfg(all(target_os = "macos", feature = "watch"))]
mod watch;

#[cfg(target_os = "macos")]
mod wake;

#[cfg(all(target_os = "macos", feature = "fs"))]
pub use fs::MacFile;
#[cfg(target_os = "macos")]
pub use kqueue::{MacDriver, MacPlatform};
#[cfg(all(target_os = "macos", feature = "watch"))]
pub use mount::MacMountWatch;
#[cfg(all(target_os = "macos", feature = "net"))]
pub use net::{MacBufPool, MacManagedBuf, MacSock, UnboundSock};
#[cfg(all(target_os = "macos", feature = "shm"))]
pub use shm::MacShm;
#[cfg(all(target_os = "macos", feature = "signal"))]
pub use signal::MacSignal;
#[cfg(target_os = "macos")]
pub use topo::{
  MacClock, MacTopo, background_worker_init, mono_now_ns, probe_low_power, probe_page_byte,
  profile_env,
};
#[cfg(all(target_os = "macos", feature = "tty"))]
pub use tty::MacRawGuard;
#[cfg(all(target_os = "macos", feature = "udp"))]
pub use udp::{MsgXFn, RecvX, SendX, msg_x, msg_x_unavailable};
#[cfg(target_os = "macos")]
pub use wake::MacWake;
#[cfg(all(target_os = "macos", feature = "watch"))]
pub use watch::MacDirWatch;
