//! Scenario registration of every measured domain.

use crate::{Registry, rt};

/// Blocking offload pairing `hio_exec` with `tokio`.
#[cfg(feature = "bench-tokio")]
pub(crate) mod blocking;
pub(crate) mod buf;
/// Self-signed certificate material shared by the TLS and request scenes.
#[cfg(any(feature = "bench-tls", feature = "bench-req"))]
pub(crate) mod cert;
pub(crate) mod chan;
/// DNS scenes pairing `hio_dns` with a minimal `tokio` UDP baseline.
#[cfg(feature = "bench-dns")]
pub(crate) mod dns;
/// DNS wire codec scenes pairing `hio_dns` with `hickory-proto`.
#[cfg(feature = "bench-dns")]
pub(crate) mod dns_codec;
pub(crate) mod fs;
pub(crate) mod mesh;
pub(crate) mod mock;
pub(crate) mod net;
/// Raw bounded queues pairing `hio_queue` with `crossbeam-queue`.
pub(crate) mod queue;
/// HTTP keep-alive scenes pairing `hio::req` with `reqwest`.
#[cfg(feature = "bench-req")]
pub(crate) mod req;
/// Bounded shutdown of the loopback server threads.
pub(crate) mod server;
/// Process signal delivery pairing `hio_signal` with `tokio::signal`.
#[cfg(all(unix, feature = "bench-signal"))]
pub(crate) mod signal;
pub(crate) mod slab;
pub(crate) mod spawn_timer;
/// Synchronization scenes pairing `hio_sync` or `tokio::sync` with their own runtime.
#[cfg(any(feature = "bench-hiosync", feature = "bench-tokio"))]
pub(crate) mod sync;
/// TLS scenes pairing `hio_tls` with `tokio-rustls`.
#[cfg(feature = "bench-tls")]
pub(crate) mod tls;

/// Builds the full case registry in a fixed order.
pub fn reg(reg: &mut Registry) {
  #[cfg(feature = "bench-tokio")]
  blocking::reg(reg);
  buf::reg(reg);
  slab::reg(reg);
  queue::reg(reg);
  rt::reg(reg);
  mesh::reg(reg);
  #[cfg(any(feature = "bench-hiosync", feature = "bench-tokio"))]
  sync::reg(reg);
  chan::reg(reg);
  net::reg(reg);
  #[cfg(feature = "bench-req")]
  req::reg(reg);
  #[cfg(feature = "bench-tls")]
  tls::reg(reg);
  #[cfg(feature = "bench-dns")]
  dns::reg(reg);
  #[cfg(feature = "bench-dns")]
  dns_codec::reg(reg);
  #[cfg(all(unix, feature = "bench-signal"))]
  signal::reg(reg);
  fs::reg(reg);
  mock::reg(reg);
}
