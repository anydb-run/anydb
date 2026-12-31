//! Meta tags shared by the scenario modules.
//!
//! A tag names the library version, the Cargo feature that compiled it, the
//! runtime worker count and the reactor below it. Modules stamp the matching
//! tag with [`crate::Registry::set_meta`] right before registering a group, so
//! every row carries the conditions the comparison depends on.

use crate::{RowMeta, rt::hio_reactor};

/// `hio_net` network rows running on `thread` worker threads.
pub(crate) fn hio_net_meta(thread: u64) -> RowMeta {
  RowMeta::new("hio_net 0.1", "bench", thread, hio_reactor(), false)
}
/// `hio_tls` rows over the `hio` runtime.
#[cfg(feature = "bench-tls")]
pub(crate) fn hio_tls_meta() -> RowMeta {
  RowMeta::new("hio_tls 0.1", "bench-tls", 1, hio_reactor(), false)
}
/// `hio_req` HTTP client rows over the `hio` runtime.
#[cfg(feature = "bench-req")]
pub(crate) fn hio_req_meta() -> RowMeta {
  RowMeta::new("hio_req 0.1", "bench-req", 1, hio_reactor(), false)
}
/// `hio_dns` resolver rows over the `hio` runtime.
#[cfg(feature = "bench-dns")]
pub(crate) fn hio_dns_meta() -> RowMeta {
  RowMeta::new("hio_dns 0.1", "bench-dns", 1, hio_reactor(), false)
}
/// `hio_dns` wire-codec rows measured without a runtime.
#[cfg(feature = "bench-dns")]
pub(crate) const META_HIO_DNS_CODEC: RowMeta =
  RowMeta::new("hio_dns 0.1", "bench-dns", 0, "none", false);
/// `hio_exec` blocking-offload rows over the `hio` runtime.
#[cfg(feature = "bench-tokio")]
pub(crate) fn hio_blocking_meta() -> RowMeta {
  RowMeta::new("hio 0.1", "default", 1, hio_reactor(), false)
}

/// `hio_queue` raw ring rows.
pub(crate) const META_HIO_QUEUE: RowMeta =
  RowMeta::new("hio_queue 0.1", "default", 0, "none", false);
/// `hio_slab` slot table rows.
pub(crate) const META_HIO_SLAB: RowMeta = RowMeta::new("hio_slab 0.1", "default", 0, "none", false);
/// `hio_buf` allocation rows.
pub(crate) const META_HIO_BUF: RowMeta = RowMeta::new("hio_buf 0.1", "default", 0, "none", false);
/// `hio_sync` rows on the `hio_exec` scheduler.
#[cfg(feature = "bench-hiosync")]
pub(crate) const META_HIO_SYNC: RowMeta =
  RowMeta::new("hio_sync 0.1", "bench-hiosync", 1, "hio_exec", false);

/// Reactor the operating system provides to `tokio`, `smol` and `hio`.
#[cfg(any(
  not(target_os = "linux"),
  feature = "bench-tokio",
  feature = "bench-smol",
  feature = "bench-compio",
  feature = "bench-hyper",
  feature = "bench-tls",
  feature = "bench-dns"
))]
#[inline]
pub(crate) const fn os_reactor() -> &'static str {
  if cfg!(target_os = "linux") {
    "epoll"
  } else if cfg!(target_os = "macos") {
    "kqueue"
  } else {
    "iocp"
  }
}

/// `hio` userspace scheduler without an operating system driver.
pub(crate) const META_HIO_EXEC: RowMeta = RowMeta::new("hio 0.1", "default", 1, "hio_exec", false);
/// `tokio` current-thread runtime.
#[cfg(feature = "bench-tokio")]
pub(crate) const META_TOKIO_CT: RowMeta =
  RowMeta::new("tokio 1.54", "bench-tokio", 1, os_reactor(), false);
/// `tokio` multi-thread runtime with four workers.
#[cfg(feature = "bench-tokio")]
pub(crate) const META_TOKIO_MT: RowMeta =
  RowMeta::new("tokio 1.54", "bench-tokio", 4, os_reactor(), false);
/// `smol` current-thread executor.
#[cfg(feature = "bench-smol")]
pub(crate) const META_SMOL: RowMeta =
  RowMeta::new("smol 2.0", "bench-smol", 1, os_reactor(), false);
/// `compio` single-thread runtime.
///
/// Its Linux driver is `io_uring`; the other platforms keep their native
/// reactor, which is what the runtime actually builds there.
#[cfg(feature = "bench-compio")]
pub(crate) const META_COMPIO: RowMeta = RowMeta::new(
  "compio 0.19",
  "bench-compio",
  1,
  if cfg!(target_os = "linux") {
    "io_uring"
  } else {
    os_reactor()
  },
  false,
);
/// `monoio` single-thread runtime on `io_uring`.
#[cfg(all(target_os = "linux", feature = "bench-monoio"))]
pub(crate) const META_MONOIO: RowMeta =
  RowMeta::new("monoio 0.2", "bench-monoio", 1, "io_uring", false);

/// Blocking standard library thread without a runtime.
pub(crate) const META_STD: RowMeta = RowMeta::new("std", "std", 0, "thread", false);

/// `hio_chan` async endpoints on the `hio_exec` scheduler.
#[cfg(feature = "bench-hiochan")]
pub(crate) const META_HIO_CHAN: RowMeta =
  RowMeta::new("hio_chan 0.1", "bench-hiochan/rt", 1, "hio_exec", false);
/// `hio_chan` async endpoints driven by the tokio current-thread runtime.
#[cfg(all(feature = "bench-hiochan", feature = "bench-tokio"))]
pub(crate) const META_HIO_CHAN_RT: RowMeta =
  RowMeta::new("hio_chan 0.1", "bench-hiochan/rt", 1, "none", false);
/// `tokio::sync` endpoints on the current-thread runtime.
#[cfg(feature = "bench-tokio")]
pub(crate) const META_TOKIO_CHAN: RowMeta =
  RowMeta::new("tokio 1.54", "bench-tokio", 1, "none", false);
/// `async-channel` endpoints on the current-thread runtime.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
pub(crate) const META_ASYNC_CHANNEL: RowMeta =
  RowMeta::new("async-channel 2.5", "bench-chan", 1, "none", false);
/// `kanal` async endpoints on the current-thread runtime.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
pub(crate) const META_KANAL: RowMeta = RowMeta::new("kanal 0.1", "bench-chan", 1, "none", false);
/// `async-channel` rt rows: four independent channels drained by a fair poll.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
pub(crate) const META_ASYNC_CHANNEL_RT: RowMeta =
  RowMeta::new("async-channel 2.5", "bench-chan/rt-poll", 1, "none", false);
/// `kanal` rt rows: four independent channels drained by a fair poll.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
pub(crate) const META_KANAL_RT: RowMeta =
  RowMeta::new("kanal 0.1", "bench-chan/rt-poll", 1, "none", false);
/// `crossfire` async endpoints on the current-thread runtime.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
pub(crate) const META_CROSSFIRE_CHAN: RowMeta =
  RowMeta::new("crossfire 3.1", "bench-chan", 1, "none", false);
/// `flume` async endpoints on the current-thread runtime.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
pub(crate) const META_FLUME_CHAN: RowMeta =
  RowMeta::new("flume 0.12", "bench-chan", 1, "none", false);

/// Blocking channel rows below the standard library.
pub(crate) const META_STD_CHAN: RowMeta = RowMeta::new("std", "std", 0, "none", false);
/// Blocking `crossbeam-channel` rows.
#[cfg(feature = "bench-chan")]
pub(crate) const META_CROSSBEAM: RowMeta =
  RowMeta::new("crossbeam-channel 0.5", "bench-chan", 0, "none", false);
/// Blocking `flume` rows.
#[cfg(feature = "bench-chan")]
pub(crate) const META_FLUME_BLOCK: RowMeta =
  RowMeta::new("flume 0.12", "bench-chan", 0, "none", false);
/// Blocking `kanal` rows.
#[cfg(feature = "bench-chan")]
pub(crate) const META_KANAL_BLOCK: RowMeta =
  RowMeta::new("kanal 0.1", "bench-chan", 0, "none", false);
/// Blocking `crossfire` rows.
#[cfg(feature = "bench-chan")]
pub(crate) const META_CROSSFIRE_BLOCK: RowMeta =
  RowMeta::new("crossfire 3.1", "bench-chan", 0, "none", false);
/// Blocking `hio_chan` rows.
#[cfg(feature = "bench-hiochan")]
pub(crate) const META_HIO_CHAN_BLOCK: RowMeta =
  RowMeta::new("hio_chan 0.1", "bench-hiochan", 0, "none", false);

/// Asynchronous `reqwest` high level client on the tokio current-thread runtime.
#[cfg(feature = "bench-req")]
pub(crate) const META_REQWEST: RowMeta =
  RowMeta::new("reqwest 0.13", "bench-req", 1, os_reactor(), false);
/// `hyper` low level client on the tokio current-thread runtime.
#[cfg(feature = "bench-hyper")]
pub(crate) const META_HYPER_CT: RowMeta =
  RowMeta::new("hyper 1.13", "bench-hyper", 1, os_reactor(), false);
/// `hyper` low level client on the tokio multi-thread runtime.
#[cfg(feature = "bench-hyper")]
pub(crate) const META_HYPER_MT: RowMeta =
  RowMeta::new("hyper 1.13", "bench-hyper", 4, os_reactor(), false);

/// `tokio-rustls` handshake and stream seats.
#[cfg(feature = "bench-tls")]
pub(crate) const META_TOKIO_TLS: RowMeta =
  RowMeta::new("tokio-rustls 0.26", "bench-tls", 1, os_reactor(), false);
