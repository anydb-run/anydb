//! Physical plan cost model types.

/// Estimated cost of one physical plan node.
///
/// `self_cost` excludes children; `total_cost` includes them.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PlanCost {
  /// Estimated output rows.
  pub row_cnt: f64,
  /// Cost of this node alone.
  pub self_cost: f64,
  /// Cost of this node and every descendant.
  pub total_cost: f64,
  /// CPU component.
  pub cpu_cost: f64,
  /// I/O component.
  pub io_cost: f64,
  /// Network component.
  pub net_cost: f64,
  /// Average output row width in bytes.
  pub width: f64,
}
