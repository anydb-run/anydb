//! Cached socket readiness and the generation-checked slot table.

mod bit;
mod sock;
mod table;
mod waker;

pub use bit::{
  RD_ASSUMED, RD_EOF, RD_ERR, RD_READY, READ_KERNEL_MASK, READ_MASK, READ_SPEC, ReadyEvent,
  WR_READY,
};
pub use sock::SockReady;
pub use table::SockReadyTable;
