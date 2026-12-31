//! Message channel scenarios of the blocking and async flavours.
//!
//! `hio_chan` plugs into the shared [`crate::base::SyncCase`] harness through
//! the same traits as every competitor library, so all implementations share
//! identical topology, message flow and checksum validation.
//!
//! The blocking scenes of the standard library always build; every competitor
//! brings its own scenes behind its `bench-` feature, and the scenes driving a
//! library on the tokio current-thread runtime additionally need `bench-tokio`.

use crate::Registry;

/// Async comparison scenes: one async channel library on the tokio runtime.
#[cfg(all(
  feature = "bench-tokio",
  any(feature = "bench-chan", feature = "bench-hiochan")
))]
pub(crate) mod async_cmp;
pub(crate) mod block;
/// Oneshot round trips, all driven by the tokio current-thread runtime.
#[cfg(feature = "bench-tokio")]
pub(crate) mod oneshot;
pub(crate) mod pool;
/// `rt` matrix: the `hio_chan` async endpoints on `hio_exec` against the tokio
/// current-thread runtime and the async channel libraries.
#[cfg(any(feature = "bench-tokio", feature = "bench-hiochan"))]
pub(crate) mod rt;
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
pub(crate) mod sel_mux;
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
pub(crate) mod wg;

/// Registers every channel scene in a fixed order.
pub(crate) fn reg(reg: &mut Registry) {
  block::reg(reg);
  #[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
  sel_mux::reg(reg);
  #[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
  wg::reg(reg);
  #[cfg(feature = "bench-tokio")]
  oneshot::reg(reg);
  #[cfg(any(feature = "bench-tokio", feature = "bench-hiochan"))]
  rt::reg(reg);
  #[cfg(all(
    feature = "bench-tokio",
    any(feature = "bench-chan", feature = "bench-hiochan")
  ))]
  async_cmp::reg(reg);
}
