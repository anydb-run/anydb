//! Mock `DestroyHost` double supporting step logging, fault injection, and retry recovery.

use anydb_spi_proto::{DestroyHost, ProtoErr, ProtoResult};
use anydb_spi_type::{DatabaseId, DeadlineMs, TenantId};

/// Phase recorded by [`MockDestroyHost`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DestroyOp {
  /// First-phase namespace freeze returning a reclaim token.
  Prepare,
  /// Second-phase idempotent reclaim for a previously issued token.
  Finish {
    /// Reclaim token supplied by the caller.
    reclaim_token: u64,
  },
}

/// One recorded invocation on [`MockDestroyHost`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DestroyStep {
  /// Invoked phase.
  pub op: DestroyOp,
  /// Tenant identifier supplied by the caller.
  pub tenant_id: TenantId,
  /// Database identifier supplied by the caller.
  pub db_id: DatabaseId,
  /// Deadline supplied by the caller.
  pub deadline_ms: DeadlineMs,
}

/// Deterministic in-memory [`DestroyHost`] with fault and retry injection.
#[derive(Debug, Default)]
pub struct MockDestroyHost {
  next_token: u64,
  fail_prepare_cnt: u32,
  fail_finish_cnt: u32,
  step_li: Vec<DestroyStep>,
}

impl MockDestroyHost {
  /// Creates a new host issuing reclaim tokens starting at `1`.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      next_token: 1,
      fail_prepare_cnt: 0,
      fail_finish_cnt: 0,
      step_li: Vec::new(),
    }
  }

  /// Injects `cnt` transient failures into subsequent `prepare_destroy` calls.
  pub const fn set_fail_prepare_cnt(&mut self, cnt: u32) {
    self.fail_prepare_cnt = cnt;
  }

  /// Injects `cnt` transient failures into subsequent `finish_destroy` calls.
  pub const fn set_fail_finish_cnt(&mut self, cnt: u32) {
    self.fail_finish_cnt = cnt;
  }

  /// Returns the ordered sequence of recorded destroy steps.
  #[inline]
  #[must_use]
  pub fn step_li(&self) -> &[DestroyStep] {
    &self.step_li
  }

  /// Clears all recorded destroy steps.
  #[inline]
  pub fn clear_step_li(&mut self) {
    self.step_li.clear();
  }
}

impl DestroyHost for MockDestroyHost {
  async fn prepare_destroy(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    deadline_ms: DeadlineMs,
  ) -> ProtoResult<u64> {
    self.step_li.push(DestroyStep {
      op: DestroyOp::Prepare,
      tenant_id,
      db_id,
      deadline_ms,
    });
    if deadline_ms.get() == 0 {
      return Err(ProtoErr::DeadlineExceeded { deadline_ms });
    }
    if self.fail_prepare_cnt > 0 {
      self.fail_prepare_cnt -= 1;
      return Err(ProtoErr::DestroyFailed("injected prepare failure".into()));
    }
    let token = self.next_token;
    self.next_token = self.next_token.saturating_add(1);
    Ok(token)
  }

  async fn finish_destroy(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    reclaim_token: u64,
    deadline_ms: DeadlineMs,
  ) -> ProtoResult<()> {
    self.step_li.push(DestroyStep {
      op: DestroyOp::Finish { reclaim_token },
      tenant_id,
      db_id,
      deadline_ms,
    });
    if deadline_ms.get() == 0 {
      return Err(ProtoErr::DeadlineExceeded { deadline_ms });
    }
    if self.fail_finish_cnt > 0 {
      self.fail_finish_cnt -= 1;
      return Err(ProtoErr::DestroyFailed("injected finish failure".into()));
    }
    Ok(())
  }
}
