//! PD 9 client, single-core TSO micro-batcher, GC barriers and GC helper.
//!
//! [`PdClient`] owns member discovery, keyspace/store/region lookups and the
//! persistent TSO stream; [`TsoBatcher`] coalesces every concurrent timestamp
//! request of one core into one RPC; [`GcCoordinator`] drives safe-point
//! advancement and range destruction.

mod client;
mod gc;
mod tso;

pub use self::{
  client::PdClient,
  gc::{
    DestroyRangePair, GcBarrier, GcBound, GcCoordinator, GcDestroyTask, GcPd, GcState,
    TxnSafePointAdvance,
  },
  tso::{TsoAlloc, TsoBatcher, TsoSource},
};
