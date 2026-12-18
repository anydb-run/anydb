//! PD 9 client, single-core TSO micro-batcher, GC barriers and GC helper.
//!
//! [`PdClient`] owns member discovery, keyspace/store/region lookups and the
//! persistent TSO stream; [`TsoBatcher`] coalesces every concurrent timestamp
//! request of one core into one RPC; [`GcCoordinator`] drives safe-point
//! advancement and range destruction.

mod client;
mod client_util;
mod gc;
mod lock_resolve;
mod lock_state;
mod resource_group;
#[cfg(test)]
mod resource_group_test;
mod tso;
mod tso_stream;

pub use self::{
  client::PdClient,
  gc::{
    DestroyRangePair, GcBarrier, GcBound, GcCoordinator, GcDestroyTask, GcDestroyVerifiedReq, GcPd,
    GcSafePointAdvance, GcState, TxnSafePointAdvance,
  },
  lock_state::{
    ConfirmedEnd, DEFAULT_LOCK_BATCH_BYTE_LIMIT, DEFAULT_LOCK_REGION_CONCURRENCY,
    DEFAULT_LOCK_RESOLVE_CONCURRENCY, DEFAULT_SCAN_LOCK_LIMIT, GcAdvanceReq, GcLeaseGuard,
    GcLeaseStamp, GcLockCfg, GcLockMetric, GcLockProgress, GcLockProof, GcLockStore, GcResolveReq,
    GcTxnResolveReport, NoGcLockStore, NoLeaseGuard,
  },
  tso::{TsoAlloc, TsoBatcher, TsoCfg, TsoSource},
};
