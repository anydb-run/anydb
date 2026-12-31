//! HNSW approximate nearest-neighbor scan side metadata.

use anydb_base::{ColId, IndexId};
use anydb_expr::ExprId;
use anydb_index::VectorMetric;

/// Top-K HNSW ANN plan attached to a rewritten scan node.
#[derive(Debug, Clone, PartialEq)]
pub struct HnswAnnPlan {
  /// Chosen HNSW index.
  pub index_id: IndexId,
  /// Indexed vector column.
  pub vector_col: ColId,
  /// Zero-based vector column slot in the scan output.
  pub vector_slot: u32,
  /// Row-independent query vector expression.
  pub query_expr: ExprId,
  /// Metric that the index and distance operator agree on.
  pub metric: VectorMetric,
  /// Row limit requested by the query.
  pub limit: u64,
  /// Row offset requested by the query.
  pub offset: u64,
}
