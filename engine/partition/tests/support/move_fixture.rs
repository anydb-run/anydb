//! Partition-tree and row builders used by the cross-partition move tests.

use anydb_base::ColId;
use anydb_partition::{
  BoundValue, IndexKey, IndexScope, PartBound, PartValue, Partition, PartitionMeta,
  PartitionScheme, PartitionStrategy, Result, RowImage, SchemeCfg, ValueKind,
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

/// One `(index id, key, value)` triple of a row image.
pub type IndexTriple<'a> = (i64, &'a [u8], &'a [u8]);

/// One row image with one index entry.
pub fn row_image(key: &[u8], value: &[u8], index_li: &[IndexTriple<'_>]) -> RowImage {
  RowImage {
    key: key.to_vec(),
    value: value.to_vec(),
    index_li: index_li
      .iter()
      .map(|(index_id, key, value)| IndexKey {
        index_id: *index_id,
        scope: IndexScope::Leaf,
        key: key.to_vec(),
        value: value.to_vec(),
        has_null: false,
      })
      .collect(),
  }
}
