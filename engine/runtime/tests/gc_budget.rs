//! Catalog GC entries forward the caller's timeout budget.
//!
//! The runtime used to stamp `TimeoutBudget::empty()` into every GC pass, so a
//! caller that owned a deadline could not bound the storage calls. Both public
//! entries now take the budget explicitly; these tests pin that contract.

use core::{cell::RefCell, future::Future};

use anydb_base::TimeoutBudget;
use anydb_ddl::{GcAdvance, GcQueue, GcRun};
use anydb_kv::{GcCoordinator, GcPd, KvClient, PdClient, TiKvClient};
use anydb_runtime::{
  CoreClusterRuntime,
  runtime::{CdcFeedSpi, GrpcFeed, advance_gc_with_pd},
};
use hio_sync::AbortToken;

/// Type-checks the free entry against an explicit caller budget.
fn gc_entry_future<'a, P: GcPd, B: KvClient>(
  slot: &'a RefCell<GcQueue>,
  gc: &'a GcCoordinator,
  pd: &'a P,
  backend: &'a B,
  run: GcRun<'a>,
) -> impl Future<Output = anydb_runtime::Result<usize>> + 'a {
  advance_gc_with_pd(slot, gc, pd, backend, run)
}

/// Type-checks the runtime method against an explicit caller budget.
fn runtime_entry_future<'a, B: KvClient, G: GcPd, S: CdcFeedSpi>(
  runtime: &'a CoreClusterRuntime<B, G, S>,
  policy: GcAdvance,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
) -> impl Future<Output = anydb_runtime::Result<usize>> + 'a {
  runtime.advance_gc(policy, budget, abort)
}

#[test]
fn gc_entries_accept_an_explicit_caller_budget() {
  let _free = gc_entry_future::<PdClient, TiKvClient>;
  let _method = runtime_entry_future::<TiKvClient, PdClient, GrpcFeed>;
}

#[test]
fn gc_pipeline_never_invents_an_empty_budget() {
  let src = include_str!("../src/runtime/gc.rs");
  assert!(
    !src.contains("TimeoutBudget::empty()"),
    "a GC pass must never substitute an empty budget"
  );
  // The runtime method names the caller's budget, and the three pass-through
  // helpers forward the run that carries it without rebuilding one.
  assert!(src.contains("budget: TimeoutBudget"));
  assert_eq!(src.matches("run: GcRun<'_>").count(), 3);
  assert_eq!(
    src.matches("GcRun {").count(),
    1,
    "only the runtime boundary constructs a run"
  );
}
