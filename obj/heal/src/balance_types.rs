//! Configuration, statistics, checkpoint, and topology lifecycle types for [`crate::PoolRebalancer`].

use core::future::Future;
use std::collections::{BTreeSet, VecDeque};

use anydb_spi_obj::ListCursor;

use crate::error::HealResult;

/// Budget limits applied per rebalance pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebalanceCfg {
  /// Maximum objects migrated per pass.
  pub max_obj_per_pass: usize,
  /// Maximum bytes migrated per pass.
  pub max_byte_per_pass: u64,
}

impl Default for RebalanceCfg {
  fn default() -> Self {
    Self {
      max_obj_per_pass: 32,
      max_byte_per_pass: 64 * 1024 * 1024,
    }
  }
}

/// Summary counters returned by [`crate::PoolRebalancer`] passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RebalanceStats {
  /// Newly committed object migrations whose pinned source generation was deleted.
  pub migrated: usize,
  /// Objects skipped due to destination conflict or concurrent source change.
  pub skipped: usize,
  /// Objects skipped because destination already held different content.
  pub conflicts: usize,
  /// Objects skipped because source changed concurrently after being pinned.
  pub version_conflicts: usize,
  /// Previously switch-committed source generations cleaned up during recovery.
  pub cleaned_up: usize,
  /// Total payload bytes newly migrated during this pass.
  pub bytes_moved: u64,
}

const DEFAULT_SEEN_GENERATION_CAP: usize = 16_384;

/// Bounded FIFO-evicting `(key, version)` deduplication window for resumable rebalance passes.
#[derive(Debug, Clone)]
pub struct SeenGenerations {
  cap: usize,
  set: BTreeSet<(Box<str>, u64)>,
  order: VecDeque<(Box<str>, u64)>,
}

impl Default for SeenGenerations {
  fn default() -> Self {
    Self::with_capacity(DEFAULT_SEEN_GENERATION_CAP)
  }
}

impl SeenGenerations {
  /// Creates a bounded generation window retaining at most `cap` recent entries (`cap == 0` disables retention).
  #[must_use]
  pub fn with_capacity(cap: usize) -> Self {
    Self {
      cap,
      set: BTreeSet::new(),
      order: VecDeque::new(),
    }
  }

  /// Number of generation keys currently retained in the bounded window.
  #[must_use]
  pub fn len(&self) -> usize {
    self.set.len()
  }

  /// Whether the window is empty.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.set.is_empty()
  }

  /// Returns whether `pair` is present in the recent generation window.
  #[must_use]
  pub fn contains(&self, pair: &(Box<str>, u64)) -> bool {
    self.set.contains(pair)
  }

  /// Records `(key, version)`, evicting the oldest entry if capacity is reached.
  pub fn insert(&mut self, pair: (Box<str>, u64)) -> bool {
    if self.cap == 0 || self.set.contains(&pair) {
      return false;
    }
    while self.set.len() >= self.cap {
      let Some(evicted) = self.order.pop_front() else {
        break;
      };
      self.set.remove(&evicted);
    }
    self.order.push_back(pair.clone());
    self.set.insert(pair)
  }
}

/// Resumable pagination cursor and generation deduplication state across rebalance batches.
#[derive(Debug, Clone, Default)]
pub struct RebalanceCheckpoint {
  /// Next pagination cursor (`None` = start from prefix beginning).
  pub next_cursor: Option<ListCursor>,
  /// Bounded window of `(key, version)` pairs recently migrated or reconciled.
  pub seen_generations: SeenGenerations,
  /// Cumulative migration counters across resumed passes.
  pub total: RebalanceStats,
  /// Number of batches executed so far.
  pub batch_cnt: usize,
  /// `true` once the entire prefix listing has been drained without truncation.
  pub completed: bool,
  /// Optional stream chunk size (`0` uses bounded pass budget up to 1 MiB).
  pub stream_chunk_byte: usize,
}

/// Summary produced after draining and decommissioning a pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DecommissionReport {
  /// Total batches executed until the source pool reached zero live objects.
  pub batches: usize,
  /// Cumulative migration statistics across all batches.
  pub stats: RebalanceStats,
  /// Remaining live objects verified on source before topology removal (must be `0`).
  pub remaining_objects: usize,
}

/// Topology lifecycle hook invoked during online pool decommissioning (`O08`).
pub trait PoolTopologyDrain {
  /// Transitions the retiring pool into read-only `Draining` state before migration starts.
  fn enter_draining(&self) -> impl Future<Output = HealResult<()>>;

  /// Transitions the drained pool into `Decommissioned` and detaches it from cluster routing.
  fn complete_decommission(&self) -> impl Future<Output = HealResult<()>>;
}
