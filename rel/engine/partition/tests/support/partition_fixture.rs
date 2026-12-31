//! Partition-tree builders used by the routing and pruning tests.

use anydb_base::{ColId, TierPolicy};
use anydb_partition::{
  BoundValue, PartBound, PartValue, Partition, PartitionMeta, PartitionScheme, PartitionStrategy,
  Result, SchemeCfg, ValueKind,
};

use crate::support::MemHost;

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

/// Builds one list partition.
pub fn list_part(name: &str, table_id: u64, phys: i64, value_li: &[i64]) -> Partition {
  Partition::new(
    PartitionMeta::new(name, table_id, phys),
    PartBound::List {
      value_li: value_li
        .iter()
        .map(|value| vec![PartValue::Int(*value)])
        .collect(),
    },
  )
}

/// Builds one hash partition.
pub fn hash_part(name: &str, table_id: u64, phys: i64, modulus: u32, remainder: u32) -> Partition {
  Partition::new(
    PartitionMeta::new(name, table_id, phys),
    PartBound::Hash { modulus, remainder },
  )
}

/// Builds one default partition.
pub fn default_part(name: &str, table_id: u64, phys: i64) -> Partition {
  Partition::new(PartitionMeta::new(name, table_id, phys), PartBound::Default)
}

/// Builds a one-column range scheme.
pub fn range_scheme(part_li: Vec<Partition>, default: bool) -> Result<PartitionScheme> {
  let mut part_li = part_li;
  if default {
    part_li.push(default_part("d", 99, 9_999));
  }
  PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    part_li,
  )
}

/// Builds a one-column list scheme.
pub fn list_scheme(part_li: Vec<Partition>, default: bool) -> Result<PartitionScheme> {
  let mut part_li = part_li;
  if default {
    part_li.push(default_part("d", 99, 9_999));
  }
  PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::List)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    part_li,
  )
}

/// Builds a one-column hash scheme.
pub fn hash_scheme(part_li: Vec<Partition>, modulus: u32) -> Result<PartitionScheme> {
  PartitionScheme::new(
    SchemeCfg::new(
      "root",
      1,
      1,
      vec![ColId::new(1)],
      PartitionStrategy::Hash { modulus },
    )
    .with_key_kind_li(vec![ValueKind::Int; 1]),
    part_li,
  )
}

/// Builds a full `0..modulus` hash directory for `kind_li`.
pub fn full_hash_dir(
  kind_li: Vec<ValueKind>,
  modulus: u32,
) -> Result<anydb_partition::PartitionDirectory> {
  let col_li = (1..=kind_li.len())
    .map(|idx| ColId::new(idx as u32))
    .collect();
  let part_li = (0..modulus)
    .map(|rem| {
      hash_part(
        &format!("h{rem}"),
        21 + u64::from(rem),
        201 + i64::from(rem),
        modulus,
        rem,
      )
    })
    .collect();
  let cfg = SchemeCfg::new(
    "hash_tbl",
    1,
    1,
    col_li,
    PartitionStrategy::Hash { modulus },
  )
  .with_key_kind_li(kind_li);
  Ok(anydb_partition::PartitionDirectory::new(
    PartitionScheme::new(cfg, part_li)?,
  ))
}

/// Builds a hot-only tier policy.
pub fn hot() -> TierPolicy {
  TierPolicy::HOT_ONLY
}

/// Inserts default-partition keys for one physical table.
pub fn set_matching(host: &mut MemHost, phys: i64, key_li: Vec<Vec<PartValue>>) {
  let entry = host.table_li.entry(phys).or_default();
  entry.matching_li = key_li;
}
