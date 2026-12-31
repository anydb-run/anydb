//! Linux epoll operating-system backend for hio.

#[cfg(target_os = "linux")]
mod epoll;

#[cfg(all(target_os = "linux", feature = "net"))]
mod net;
#[cfg(all(target_os = "linux", feature = "net"))]
mod net_ext;

#[cfg(all(target_os = "linux", feature = "tcp"))]
mod tcp;

#[cfg(all(target_os = "linux", feature = "udp"))]
mod udp;

#[cfg(all(target_os = "linux", feature = "fs"))]
mod fs;
#[cfg(all(target_os = "linux", feature = "fs"))]
mod fs_bulk;
#[cfg(all(target_os = "linux", feature = "fs"))]
mod fs_ext;

#[cfg(all(target_os = "linux", feature = "proc"))]
mod proc;
#[cfg(all(target_os = "linux", feature = "shm"))]
mod shm;
#[cfg(all(target_os = "linux", feature = "signal"))]
mod signal;
#[cfg(all(target_os = "linux", feature = "tty"))]
mod tty;

#[cfg(all(target_os = "linux", feature = "fs", feature = "tcp"))]
mod splice;

#[cfg(all(target_os = "linux", feature = "uds"))]
mod uds;
#[cfg(all(target_os = "linux", feature = "uds"))]
mod uds_pass;

#[cfg(all(target_os = "linux", feature = "watch"))]
mod mount;
#[cfg(target_os = "linux")]
mod wake;
#[cfg(all(target_os = "linux", feature = "watch"))]
mod watch;

#[cfg(target_os = "linux")]
pub use epoll::{EpollDriver, EpollPlatform};
#[cfg(all(target_os = "linux", feature = "fs"))]
pub use fs::EpollFile;
#[cfg(all(target_os = "linux", feature = "watch"))]
pub use mount::EpollMountWatch;
#[cfg(all(target_os = "linux", feature = "net"))]
pub use net::{EpollBufPool, EpollManagedBuf, EpollSock, UnboundSock};
#[cfg(all(target_os = "linux", feature = "shm"))]
pub use shm::EpollShm;
#[cfg(all(target_os = "linux", feature = "tty"))]
pub use tty::EpollRawGuard;
#[cfg(target_os = "linux")]
pub use wake::EpollWake;
