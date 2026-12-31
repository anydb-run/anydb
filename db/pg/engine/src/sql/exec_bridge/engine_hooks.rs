//! Engine hooks a query-scoped provider needs for distributed waits.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_pg_sysview::{
  AdvisoryCall, AdvisoryOp, AdvisoryReply, Error as SysviewError, SequenceRefill, SequenceState,
};

/// Engine handles a query-scoped provider needs for distributed waits.
///
/// The associated types keep the lease-store and sequence runtimes static:
/// they are named through the projection, so no callback is boxed or erased.
pub(crate) trait EngineHooks {
  /// Lease-store callback of one session.
  type Advisory: AdvisoryCall + 'static;
  /// Sequence reservation callback of one session.
  type Refill: SequenceRefill + 'static;

  /// Builds the lease-store callback of one session.
  fn advisory_call(
    &self,
    org: OrgId,
    db: DatabaseId,
    session: u64,
    budget: TimeoutBudget,
  ) -> Self::Advisory;

  /// Builds the sequence reservation callback of one session.
  fn sequence_refill(
    &self,
    sequence: &Rc<RefCell<SequenceState>>,
    budget: TimeoutBudget,
  ) -> Self::Refill;
}

/// Unavailable lease-store hook used by standalone routine hosts.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct UnavailableAdvisory;

impl AdvisoryCall for UnavailableAdvisory {
  async fn call(&self, _op: AdvisoryOp) -> anydb_pg_sysview::Result<AdvisoryReply> {
    Err(SysviewError::InvalidArgument {
      function: String::from("pg_advisory_lock"),
      reason: "distributed advisory host is not attached",
    })
  }
}

/// Unavailable sequence reservation hook used by standalone routine hosts.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct UnavailableRefill;

impl SequenceRefill for UnavailableRefill {
  async fn refill(&self) -> anydb_pg_sysview::Result<()> {
    Err(SysviewError::NotFound(String::from("sequence refill host")))
  }
}
