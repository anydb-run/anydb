//! Completion-ring driver, platform and topology for bare-metal targets.
//!
//! The driver owns a lazily grown slot table, one staging queue and one
//! submission queue per device class. A caller polls an operation future, the
//! future allocates a slot and stages a descriptor, [`BareDriver::flush_submit`]
//! moves staged descriptors to the drainable submission queue, the board
//! programs the device, and the interrupt hook posts a [`BareDoneItem`] into
//! one of the two completion rings.
//!
//! Slot addresses never move: `PagedSlab` allocates one page at a time and never
//! reallocates a live page, so a descriptor written into the device ring keeps a
//! valid result buffer until the completion is harvested. Capacity grows lazily
//! up to the configured `sq_cap`; nothing is reserved at start-up.

mod core;
mod event;
mod inner;
mod item;
mod platform;
#[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
mod slot;
mod topo;
mod wake;

pub use core::{BareDriver, slot_leak_cnt};

#[cfg(any(feature = "watch", feature = "signal"))]
pub(crate) use inner::BareInner;
#[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
pub(crate) use item::BareReq;
#[cfg(feature = "fs")]
pub(crate) use item::{BARE_OUT_ALIGN, BARE_OUT_BYTE};
pub use item::{BareQueue, BareSubmitItem};
pub use platform::BarePlatform;
pub use topo::BareTopo;
pub use wake::BareWake;
