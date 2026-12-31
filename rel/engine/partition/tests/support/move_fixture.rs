//! Partition-tree and row builders used by the cross-partition move tests.

use anydb_base::ColId;
use anydb_partition::{
  BoundValue, PartBound, PartValue, Partition, PartitionMeta, PartitionScheme, PartitionStrategy,
  Result, SchemeCfg, ValueKind,
};

/// Builds one range partition.
pub fn range_part(name: &str, table_id: u64, phys: i64, lower: i64, upper: i64) -> Partition {
  Partition::new(
    PartitionMeta::new(name, table_id, phys),
    PartBound::Range {
      lower: vec![BoundValue::Value(PartValue::Int(lower))],
      upper: vec![BoundValue::Value(PartValue::Int(upper))],
    },
  )
}

/// Builds a one-column range scheme.
pub fn range_scheme(part_li: Vec<Partition>) -> Result<PartitionScheme> {
  PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    part_li,
  )
}
