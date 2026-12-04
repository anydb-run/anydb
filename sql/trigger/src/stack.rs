//! Trigger recursion guard backed by the session's `max_stack_depth`.

use core::cell::Cell;

use crate::error::{EngineError, Error, HostFailure};

/// Default nesting depth for the trigger guard.
///
/// PostgreSQL's `max_stack_depth` is a C-stack budget in bytes; the executor
/// maps it to a trigger nesting count and passes that count to
/// [`StackGuard::new`].
pub const DEFAULT_MAX_STACK_DEPTH: u32 = 2048;

/// Counts nested trigger invocations for one session.
///
/// The guard is owned by the session and shared by every nested
/// [`TriggerRunner`](crate::TriggerRunner) call, so a trigger that writes to
/// another table and fires more triggers eventually hits the limit instead of
/// exhausting the native stack.
#[derive(Debug)]
pub struct StackGuard {
  max_stack_depth: u32,
  depth: Cell<u32>,
}

impl StackGuard {
  /// Builds a guard with an explicit limit.
  pub const fn new(limit: u32) -> Self {
    Self {
      max_stack_depth: limit,
      depth: Cell::new(0),
    }
  }

  /// Configured `max_stack_depth`.
  pub const fn max_stack_depth(&self) -> u32 {
    self.max_stack_depth
  }

  /// Current nesting depth.
  pub fn depth(&self) -> u32 {
    self.depth.get()
  }

  /// Enters one nested invocation.
  ///
  /// Returns SQLSTATE `54001` when the depth would exceed the limit.
  pub fn enter<E: HostFailure>(&self) -> Result<StackToken<'_>, Error<E>> {
    let depth = self.depth.get();
    if depth >= self.max_stack_depth {
      return Err(EngineError::StackDepthExceeded.into());
    }
    self.depth.set(depth + 1);
    Ok(StackToken { guard: self })
  }
}

impl Default for StackGuard {
  fn default() -> Self {
    Self::new(DEFAULT_MAX_STACK_DEPTH)
  }
}

/// A held nesting level; dropping it releases the level.
#[derive(Debug)]
pub struct StackToken<'a> {
  guard: &'a StackGuard,
}

impl Drop for StackToken<'_> {
  fn drop(&mut self) {
    let depth = self.guard.depth.get();
    self.guard.depth.set(depth.saturating_sub(1));
  }
}
