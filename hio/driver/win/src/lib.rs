//! Windows operating-system backend for hio.

// A completion token carries a slot generation beside the slot index, and the
// kernel hands it back through a `usize`. The watch and file layers therefore
// need a 64-bit target; the network layers work on both widths.
#[cfg(all(
  target_os = "windows",
  target_pointer_width = "32",
  any(feature = "fs", feature = "watch")
))]
compile_error!("hio_win needs a 64-bit Windows target for its completion tokens");

#[cfg(all(
  target_os = "windows",
  any(
    feature = "fs",
    feature = "proc",
    feature = "shm",
    feature = "signal",
    feature = "tty",
    feature = "watch"
  )
))]
mod error;
#[cfg(target_os = "windows")]
mod iocp;
#[cfg(target_os = "windows")]
mod key;
#[cfg(target_os = "windows")]
mod topo;
#[cfg(target_os = "windows")]
mod wake;

#[cfg(all(target_os = "windows", feature = "fs"))]
mod fs;
#[cfg(all(target_os = "windows", feature = "fs"))]
mod fs_bulk;
#[cfg(all(target_os = "windows", feature = "fs"))]
mod fs_ext;
#[cfg(all(target_os = "windows", any(feature = "fs", feature = "watch")))]
mod handle;
#[cfg(all(target_os = "windows", feature = "idle"))]
mod idle;
#[cfg(all(target_os = "windows", feature = "fs"))]
mod ioring;
#[cfg(all(target_os = "windows", feature = "watch"))]
mod mount;
#[cfg(all(target_os = "windows", feature = "net"))]
mod net;
#[cfg(all(target_os = "windows", feature = "net"))]
mod net_ext;
#[cfg(all(target_os = "windows", any(feature = "fs", feature = "watch")))]
mod offload;
// The file layer, the child-process spawner and the directory watches encode
// paths as UTF-16, so the shared encoder is compiled exactly for them.
#[cfg(all(
  target_os = "windows",
  any(feature = "fs", feature = "proc", feature = "watch")
))]
mod path;
// Only the TCP, UDP and UDS transports lend cells from the pool; a build with
// the bare network slice alone compiles no transport and therefore no pool.
#[cfg(all(target_os = "windows", feature = "net"))]
mod op_pool;
#[cfg(all(target_os = "windows", feature = "proc"))]
mod proc;
#[cfg(all(target_os = "windows", any(feature = "net", feature = "fs")))]
mod raw_guard;
#[cfg(all(target_os = "windows", feature = "shm"))]
mod shm;
#[cfg(all(target_os = "windows", feature = "signal"))]
mod signal;
#[cfg(all(target_os = "windows", any(feature = "net", feature = "fs")))]
mod slice_table;
#[cfg(all(target_os = "windows", feature = "tcp"))]
mod tcp;
#[cfg(all(target_os = "windows", feature = "tty"))]
mod tty;
#[cfg(all(target_os = "windows", feature = "udp"))]
mod udp;
#[cfg(all(target_os = "windows", feature = "uds"))]
mod uds;
#[cfg(all(target_os = "windows", feature = "uds"))]
mod uds_pass;
#[cfg(all(target_os = "windows", any(feature = "fs", feature = "watch")))]
mod wait_packet;
#[cfg(all(target_os = "windows", feature = "watch"))]
mod watch;

#[cfg(all(target_os = "windows", feature = "fs"))]
pub use fs::{FixedIoRef, WinFile};
#[cfg(all(target_os = "windows", feature = "idle"))]
pub use idle::WinIdleSet;
#[cfg(all(target_os = "windows", feature = "test-support"))]
pub use iocp::teardown_leak_cnt;
#[cfg(target_os = "windows")]
pub use iocp::{WinDriver, WinPlatform};
#[cfg(all(target_os = "windows", feature = "fs"))]
pub use ioring::IoRingSummary;
#[cfg(all(target_os = "windows", feature = "watch"))]
pub use mount::WinMountWatch;
#[cfg(all(target_os = "windows", feature = "tcp"))]
pub use net::ZeroRecvProbe;
#[cfg(all(target_os = "windows", feature = "net"))]
pub use net::{UnboundSock, WinBufPool, WinManagedBuf, WinSock};
#[cfg(all(target_os = "windows", feature = "shm"))]
pub use shm::WinShm;
#[cfg(all(target_os = "windows", feature = "signal"))]
pub use signal::WinSignal;
#[cfg(all(target_os = "windows", feature = "signal", feature = "test-support"))]
pub use signal::simulate_ctrl_event;
#[cfg(target_os = "windows")]
pub use topo::{
  WinClock, WinTopo, apply_worker_qos, eco_qos_enabled, low_power, mono_now_ns,
  request_worker_eco_qos, set_eco_qos, set_normal_priority, set_preferred_node, worker_eco_qos,
};
#[cfg(all(target_os = "windows", feature = "tty"))]
pub use tty::WinRawGuard;
#[cfg(target_os = "windows")]
pub use wake::WinWake;
#[cfg(all(target_os = "windows", feature = "watch"))]
pub use watch::WinDirWatch;
