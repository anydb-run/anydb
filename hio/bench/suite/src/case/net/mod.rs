//! Loopback network scenarios shared across the async runtimes.
//!
//! The scenes measure what a real server pays for: the 64 byte request round
//! trip, the bulk 64 KiB stream, the connection churn, the UDP ping-pong and
//! the unix domain echo. `scene.rs` writes each topology once over the `NetRt`
//! adapters, so `tokio`, `smol`, `std`, `compio` and `monoio` run the same code
//! over their own sockets; `hio_tcp`, `hio_udp` and `hio_uds` keep a separate
//! implementation for their dedicated threads and mesh.

#[cfg(unix)]
use std::{env::temp_dir, path::PathBuf, process};

#[cfg(feature = "bench-compio")]
use crate::lib_meta::META_COMPIO;
#[cfg(all(target_os = "linux", feature = "bench-monoio"))]
use crate::lib_meta::META_MONOIO;
#[cfg(feature = "bench-smol")]
use crate::lib_meta::META_SMOL;
#[cfg(feature = "bench-tokio")]
use crate::lib_meta::META_TOKIO_CT;
use crate::{Registry, RowMeta, lib_meta::META_STD};

mod scene;
mod std_net;

#[cfg(feature = "bench-tokio")]
mod tokio_net;

#[cfg(feature = "bench-compio")]
mod compio_net;

mod hio_net;
#[cfg(all(target_os = "linux", feature = "bench-monoio"))]
mod monoio_net;
#[cfg(feature = "bench-smol")]
mod smol_net;

/// Payload size of the request round trip scenes, in bytes.
pub(crate) const MSG: usize = 64;
/// Chunk size of the bulk stream scenes, in bytes.
pub(crate) const CHUNK: usize = 65536;
/// Total bytes one bulk stream round moves.
pub(crate) const TOTAL: u64 = 64 << 20;
/// Connections held open by the multi-connection echo scene.
pub(crate) const MULTI_CONN: usize = 64;
/// Datagrams one UDP batch moves.
pub(crate) const BATCH_PKT: usize = 64;
/// Frame size the L4 proxy forwards per round trip, in bytes.
pub(crate) const PROXY_CHUNK: usize = 4096;
/// Loopback address every scene binds to.
pub(crate) const LOOPBACK: (&str, u16) = ("127.0.0.1", 0);

/// Socket path of the unix domain scenes, unique per process and runtime tag.
#[cfg(unix)]
pub(crate) fn uds_path(tag: &str) -> PathBuf {
  temp_dir().join(format!("hio_bench_uds_{}_{tag}.sock", process::id()))
}

/// Registers only the `std::net` baseline network scenes.
pub(crate) fn std_net_reg(reg: &mut Registry) {
  reg.set_meta(META_STD);
  std_net::reg(reg);
  reg.set_meta(RowMeta::default());
}

/// Registers every network scene of the available runtimes.
pub fn reg(reg: &mut Registry) {
  reg.set_meta(META_STD);
  std_net::reg(reg);
  #[cfg(feature = "bench-tokio")]
  {
    reg.set_meta(META_TOKIO_CT);
    tokio_net::reg(reg);
  }
  #[cfg(feature = "bench-smol")]
  {
    reg.set_meta(META_SMOL);
    smol_net::reg(reg);
  }
  // The `hio` net seats select `io_uring` or `epoll` inside the runtime, so
  // they stay available on any Linux kernel.
  reg.set_available(true);
  hio_net::reg(reg);
  // `compio` and `monoio` require `io_uring`; older kernels register them as
  // unavailable so the registry still builds.
  reg.uring_group(|reg| {
    #[cfg(feature = "bench-compio")]
    {
      reg.set_meta(META_COMPIO);
      compio_net::reg(reg);
    }
    #[cfg(all(target_os = "linux", feature = "bench-monoio"))]
    {
      reg.set_meta(META_MONOIO);
      monoio_net::reg(reg);
    }
  });
  reg.set_meta(RowMeta::default());
}
