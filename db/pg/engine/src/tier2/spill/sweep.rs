//! Bounded per-core registry of orphan spill directory sweep state.

use std::{
  path::{Path, PathBuf},
  time::{Duration, Instant},
};

use hio_exec::now_instant;
use ihash::HashMap;

use super::CORE_SPILL_QUOTA;

/// Maximum number of spill directories tracked by the per-core sweep registry.
const MAX_SWEPT_DIR_CNT: usize = 64;
/// Initial delay before retrying a failed or cancelled orphan sweep.
const SWEEP_RETRY_BASE: Duration = Duration::from_millis(50);
/// Upper bound of the orphan sweep retry backoff.
const SWEEP_RETRY_MAX: Duration = Duration::from_secs(5);

/// Per-directory orphan sweep state tracked on one core.
#[derive(Debug, Clone, Copy)]
enum DirSweepState {
  /// A sweep task owns the directory and must finish or roll back.
  InFlight {
    /// Token identifying the owning sweep task.
    token: u64,
    /// Number of failed attempts before this in-flight sweep.
    failures: u32,
  },
  /// The last sweep processed every orphan successfully.
  Done,
  /// The last sweep failed, was cancelled, or could not be scheduled.
  Retry {
    /// Earliest instant allowed for the next attempt.
    retry_at: Instant,
    /// Number of failed attempts so far.
    failures: u32,
  },
}

/// Returns the retry delay after `failures` consecutive sweep failures.
fn sweep_retry_delay(failures: u32) -> Duration {
  let shift = failures.saturating_sub(1).min(16);
  SWEEP_RETRY_BASE
    .saturating_mul(1_u32 << shift)
    .min(SWEEP_RETRY_MAX)
}

/// Bounded directory registry distinguishing in-flight, done, and retrying sweeps.
pub(super) struct SweepRegistry {
  dir_map: HashMap<PathBuf, DirSweepState>,
  token: u64,
}

impl SweepRegistry {
  /// Creates an empty sweep registry.
  pub(super) fn new() -> Self {
    Self {
      dir_map: HashMap::default(),
      token: 0,
    }
  }

  /// Evicts one tracked directory when the registry is at capacity.
  fn evict_dir(&mut self) {
    let victim = self
      .dir_map
      .iter()
      .find(|(_, state)| matches!(state, DirSweepState::Done))
      .or_else(|| {
        self
          .dir_map
          .iter()
          .find(|(_, state)| matches!(state, DirSweepState::Retry { .. }))
      })
      .or_else(|| self.dir_map.iter().next())
      .map(|(dir, _)| dir.clone());
    if let Some(dir) = victim {
      self.dir_map.remove(&dir);
    }
  }

  /// Claims the in-flight slot for `dir`, returning the owning token.
  pub(super) fn begin(&mut self, dir: &Path, now: Instant) -> Option<u64> {
    let failures = match self.dir_map.get(dir) {
      Some(DirSweepState::Done | DirSweepState::InFlight { .. }) => return None,
      Some(DirSweepState::Retry { retry_at, failures }) => {
        if now < *retry_at {
          return None;
        }
        *failures
      }
      None => 0,
    };
    if !self.dir_map.contains_key(dir) && self.dir_map.len() >= MAX_SWEPT_DIR_CNT {
      self.evict_dir();
    }
    self.token = self.token.wrapping_add(1).max(1);
    let token = self.token;
    self.dir_map.insert(
      dir.to_path_buf(),
      DirSweepState::InFlight { token, failures },
    );
    Some(token)
  }

  /// Marks `dir` done when `token` still owns the in-flight slot.
  pub(super) fn finish(&mut self, dir: &Path, token: u64) {
    if let Some(state) = self.dir_map.get_mut(dir)
      && matches!(*state, DirSweepState::InFlight { token: cur, .. } if cur == token)
    {
      *state = DirSweepState::Done;
    }
  }

  /// Rolls back the in-flight slot owned by `token` into retry backoff.
  pub(super) fn abort(&mut self, dir: &Path, token: u64, now: Instant) {
    let Some(state) = self.dir_map.get_mut(dir) else {
      return;
    };
    let DirSweepState::InFlight {
      token: cur,
      failures,
    } = *state
    else {
      return;
    };
    if cur != token {
      return;
    }
    let failures = failures.saturating_add(1);
    let retry_at = now + sweep_retry_delay(failures);
    *state = DirSweepState::Retry { retry_at, failures };
  }
}

/// Rolls back the in-flight sweep state if the task fails, panics, or is cancelled.
pub(super) struct SweepTaskGuard {
  pub(super) dir: PathBuf,
  token: u64,
  done: bool,
}

impl SweepTaskGuard {
  /// Creates a guard owning the in-flight slot identified by `token`.
  pub(super) fn new(dir: PathBuf, token: u64) -> Self {
    Self {
      dir,
      token,
      done: false,
    }
  }

  /// Marks the sweep done for the owning token.
  pub(super) fn finish(mut self) {
    self.done = true;
    CORE_SPILL_QUOTA.with(|cell| {
      cell
        .borrow_mut()
        .sweep_registry
        .finish(&self.dir, self.token);
    });
  }
}

impl Drop for SweepTaskGuard {
  fn drop(&mut self) {
    if self.done {
      return;
    }
    let now = now_instant();
    CORE_SPILL_QUOTA.with(|cell| {
      cell
        .borrow_mut()
        .sweep_registry
        .abort(&self.dir, self.token, now);
    });
  }
}
