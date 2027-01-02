#![cfg_attr(not(feature = "std"), no_std)]
//! Low-memory slot and intrusive linked node base for hio.
//!
//! The crate compiles under `#![no_std]` with `alloc`; the optional `std`
//! feature only forwards to `hio_trait/std` and changes no layout or signature.

extern crate alloc;

mod bit_iter;
mod broadcast_watch;
mod defer;
mod gen_slab;
#[cfg(feature = "idle")]
mod idle;
mod key;
mod list;
mod paged;
mod paged_gen;
mod ready_key;
mod signal;
mod slab;
mod slot;
pub mod wait;
mod waker;
mod weak_hook;

pub use broadcast_watch::{BroadcastWatchTable, DirtyPoll, GenPoll};
pub use defer::{DeferOwner, DeferQueue};
pub use gen_slab::GenSlab;
/// Contract crate re-export used by [`impl_idle_poll_driver`] expansions.
#[cfg(feature = "idle")]
#[doc(hidden)]
pub use hio_trait as __trait;
#[cfg(feature = "idle")]
pub use idle::PollIdleSet;
pub use key::GenKey;
pub use list::{DrainGuard, IntrusiveList, LinkNode, LinkTarget};
pub use paged::{Page, PagedSlab, SLOT_PER_PAGE};
pub use paged_gen::{PAGE_SLOT_CNT, PagedGenSlab, SlabKey};
pub use ready_key::{GEN_MAX, READY_PER_SEG, ReadyKey};
pub use signal::{SignalPoll, SignalTable};
pub use slab::Slab;
pub use slot::{CompleteAction, IN_FLIGHT_GEN_MAX, InFlightSlot, SlotCtx, SlotKey, SlotState};
pub use waker::WakerSlot;
pub use weak_hook::{IDLE_CAP, WeakHookList};
