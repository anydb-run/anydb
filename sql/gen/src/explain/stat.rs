//! Runtime statistics, CBO estimates and whole-plan summary hooks.

use anydb_plan::{
  PlanId,
  opt::{JoinKindPlan, PlanCost},
};
use ihash::HashMap;

/// Actual execution counters for one node.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct NodeStat {
  /// Actual startup time in milliseconds.
  pub startup_ms: f64,
  /// Actual total time in milliseconds.
  pub total_ms: f64,
  /// Actual rows returned.
  pub row_cnt: u64,
  /// Actual loops.
  pub loop_cnt: u64,
  /// Shared buffer hits.
  pub shared_hit: u64,
  /// Shared buffer reads.
  pub shared_read: u64,
  /// Local buffer hits.
  pub local_hit: u64,
  /// Temporary block reads.
  pub temp_read: u64,
  /// Memory used in kilobytes.
  pub memory_kb: u64,
  /// Peak memory allocated in kilobytes.
  pub memory_alloc_kb: u64,
}

/// Statistics and optimizer facts source.
///
/// The optional hooks default to `None`; renderers fall back to the root node
/// timing and render zero memory rather than inventing values.
pub trait ExplainStat {
  /// Returns the counters recorded for `id`.
  fn node(&self, id: PlanId) -> NodeStat;

  /// CBO estimate of `id`, forwarded from `anydb_plan`'s optimizer.
  ///
  /// Returning `None` keeps the cost columns out of the output instead of
  /// inventing a structural estimate.
  fn cost(&self, _id: PlanId) -> Option<PlanCost> {
    None
  }

  /// Physical join algorithm the optimizer chose for `id`.
  ///
  /// A logical `Join` node carries only its join kind, so the renderers take
  /// the physical `Hash Join` / `Merge Join` / `Nested Loop` label here.
  fn join_kind(&self, _id: PlanId) -> Option<JoinKindPlan> {
    None
  }

  /// Measured planning time in milliseconds.
  fn planning_ms(&self) -> Option<f64> {
    None
  }

  /// Measured execution time in milliseconds.
  fn execution_ms(&self) -> Option<f64> {
    None
  }

  /// Planning memory as `(used, allocated)` in kilobytes.
  fn planning_memory_kb(&self) -> (u64, u64) {
    (0, 0)
  }

  /// Serialization `(bytes, milliseconds)` when the caller measured it.
  fn serialization(&self) -> Option<(u64, f64)> {
    None
  }
}

impl ExplainStat for () {
  fn node(&self, _id: PlanId) -> NodeStat {
    NodeStat::default()
  }
}

/// Statistics table for tests and single-shot callers.
#[derive(Debug, Clone, Default)]
pub struct RuntimeExplain {
  node_li: HashMap<PlanId, NodeStat>,
  cost_li: HashMap<PlanId, PlanCost>,
  join_kind_li: HashMap<PlanId, JoinKindPlan>,
  planning_ms: Option<f64>,
  execution_ms: Option<f64>,
  planning_memory_kb: (u64, u64),
  serialization: Option<(u64, f64)>,
}

impl RuntimeExplain {
  /// Registers counters for one node.
  #[must_use]
  pub fn with_node(mut self, id: PlanId, stat: NodeStat) -> Self {
    self.node_li.insert(id, stat);
    self
  }

  /// Registers the CBO estimate of one node.
  #[must_use]
  pub fn with_cost(mut self, id: PlanId, cost: PlanCost) -> Self {
    self.cost_li.insert(id, cost);
    self
  }

  /// Registers the physical join algorithm of one node.
  #[must_use]
  pub fn with_join_kind(mut self, id: PlanId, kind: JoinKindPlan) -> Self {
    self.join_kind_li.insert(id, kind);
    self
  }

  /// Records the measured planning time.
  #[must_use]
  pub fn with_planning_ms(mut self, ms: f64) -> Self {
    self.planning_ms = Some(ms);
    self
  }

  /// Records the measured execution time.
  #[must_use]
  pub fn with_execution_ms(mut self, ms: f64) -> Self {
    self.execution_ms = Some(ms);
    self
  }

  /// Records measured planning memory in kilobytes.
  #[must_use]
  pub fn with_planning_memory_kb(mut self, used: u64, allocated: u64) -> Self {
    self.planning_memory_kb = (used, allocated);
    self
  }

  /// Records serialization bytes and time.
  #[must_use]
  pub fn with_serialization(mut self, byte: u64, ms: f64) -> Self {
    self.serialization = Some((byte, ms));
    self
  }
}

impl ExplainStat for RuntimeExplain {
  fn node(&self, id: PlanId) -> NodeStat {
    self.node_li.get(&id).copied().unwrap_or_default()
  }
  fn cost(&self, id: PlanId) -> Option<PlanCost> {
    self.cost_li.get(&id).copied()
  }
  fn join_kind(&self, id: PlanId) -> Option<JoinKindPlan> {
    self.join_kind_li.get(&id).copied()
  }
  fn planning_ms(&self) -> Option<f64> {
    self.planning_ms
  }
  fn execution_ms(&self) -> Option<f64> {
    self.execution_ms
  }
  fn planning_memory_kb(&self) -> (u64, u64) {
    self.planning_memory_kb
  }
  fn serialization(&self) -> Option<(u64, f64)> {
    self.serialization
  }
}
