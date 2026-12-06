//! Incrementally maintained routing indexes of one partition level.

use core::cmp::Ordering;

use ihash::HashMap;

use crate::{
  error::{Error, Result},
  scheme::{
    PartBound, Partition, PartitionState, PartitionStrategy, observe_bound, observe_value_li,
  },
  value::{BoundValue, PartValue, ValueKind, cmp_bound_li},
};

/// Precomputed routing indexes of one level.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct SchemeIndex {
  /// Explicit range partitions sorted by lower bound.
  pub range_order: Vec<usize>,
  /// Canonical list tuple to partition position.
  pub list_map: HashMap<Box<[PartValue]>, usize>,
  /// Hash remainder to partition position.
  pub hash_slot: HashMap<u32, usize>,
  /// Position of the default partition.
  pub default_idx: Option<usize>,
  /// Readable-or-pending partitions, excluding detached entries.
  pub attached_order: Vec<usize>,
}

/// Inserts one range partition in lower-bound order and rejects overlap.
pub(crate) fn insert_range(
  index: &mut SchemeIndex,
  part_li: &[Partition],
  idx: usize,
) -> Result<()> {
  let PartBound::Range { lower, upper } = &part_li[idx].bound else {
    return Err(Error::InvalidBound("range scheme requires range bounds"));
  };
  let position = index.range_order.partition_point(|&other| {
    let PartBound::Range { lower: other, .. } = &part_li[other].bound else {
      return false;
    };
    cmp_bound_li(other, lower) != Ordering::Greater
  });
  if position > 0 {
    let previous = index.range_order[position - 1];
    if let PartBound::Range {
      upper: prev_upper, ..
    } = &part_li[previous].bound
      && cmp_bound_li(prev_upper, lower) == Ordering::Greater
    {
      return Err(Error::PartitionOverlap {
        existing: part_li[previous].meta.name.clone(),
        incoming: part_li[idx].meta.name.clone(),
      });
    }
  }
  if let Some(&next) = index.range_order.get(position)
    && let PartBound::Range {
      lower: next_lower, ..
    } = &part_li[next].bound
    && cmp_bound_li(upper, next_lower) == Ordering::Greater
  {
    return Err(Error::PartitionOverlap {
      existing: part_li[next].meta.name.clone(),
      incoming: part_li[idx].meta.name.clone(),
    });
  }
  index.range_order.insert(position, idx);
  Ok(())
}

/// Inserts every list tuple of one partition and rejects overlap.
pub(crate) fn insert_list(
  index: &mut SchemeIndex,
  part_li: &[Partition],
  idx: usize,
) -> Result<()> {
  let PartBound::List { value_li } = &part_li[idx].bound else {
    return Err(Error::InvalidBound("list scheme requires list bounds"));
  };
  if value_li.is_empty() {
    return Err(Error::InvalidBound(
      "list partition requires at least one value",
    ));
  }
  for tuple in value_li {
    let key: Box<[PartValue]> = tuple.clone().into_boxed_slice();
    if let Some(previous) = index.list_map.insert(key, idx) {
      return Err(Error::PartitionOverlap {
        existing: part_li[previous].meta.name.clone(),
        incoming: part_li[idx].meta.name.clone(),
      });
    }
  }
  Ok(())
}

/// Inserts the hash slot of one partition and rejects overlap.
pub(crate) fn insert_hash(
  index: &mut SchemeIndex,
  part_li: &[Partition],
  idx: usize,
  modulus: u32,
) -> Result<()> {
  let PartBound::Hash {
    modulus: declared,
    remainder,
  } = &part_li[idx].bound
  else {
    return Err(Error::InvalidBound("hash scheme requires hash bounds"));
  };
  if *declared != modulus {
    return Err(Error::HashModulusMismatch {
      expected: modulus,
      actual: *declared,
    });
  }
  if *remainder >= modulus {
    return Err(Error::HashRemainderOutOfRange {
      modulus,
      remainder: *remainder,
    });
  }
  if let Some(previous) = index.hash_slot.insert(*remainder, idx) {
    return Err(Error::PartitionOverlap {
      existing: part_li[previous].meta.name.clone(),
      incoming: part_li[idx].meta.name.clone(),
    });
  }
  Ok(())
}

/// Registers the default partition position.
pub(crate) fn set_default(
  index: &mut SchemeIndex,
  part_li: &[Partition],
  idx: usize,
) -> Result<()> {
  if let Some(previous) = index.default_idx.replace(idx) {
    return Err(Error::DuplicateDefault(part_li[previous].meta.name.clone()));
  }
  Ok(())
}

/// Builds the index of a brand new partition list.
pub(crate) fn rebuild(
  part_li: &[Partition],
  strategy: PartitionStrategy,
  kind_li: &mut [Option<ValueKind>],
) -> Result<SchemeIndex> {
  let mut index = SchemeIndex::default();
  for (idx, part) in part_li.iter().enumerate() {
    if matches!(part.meta.state, PartitionState::Detached) {
      continue;
    }
    index.attached_order.push(idx);
    match strategy {
      PartitionStrategy::Range => match &part.bound {
        PartBound::Range { lower, upper } => {
          observe_bound(lower, kind_li)?;
          observe_bound(upper, kind_li)?;
          insert_range(&mut index, part_li, idx)?;
        }
        PartBound::Default => set_default(&mut index, part_li, idx)?,
        _ => return Err(Error::InvalidBound("range scheme requires range bounds")),
      },
      PartitionStrategy::List => match &part.bound {
        PartBound::List { value_li } => {
          for tuple in value_li {
            observe_value_li(tuple, kind_li)?;
          }
          insert_list(&mut index, part_li, idx)?;
        }
        PartBound::Default => set_default(&mut index, part_li, idx)?,
        _ => return Err(Error::InvalidBound("list scheme requires list bounds")),
      },
      PartitionStrategy::Hash { modulus } => match &part.bound {
        PartBound::Hash { .. } => insert_hash(&mut index, part_li, idx, modulus)?,
        _ => return Err(Error::InvalidBound("hash scheme requires hash bounds")),
      },
    }
  }
  Ok(index)
}

/// Collects the leaf physical tables below one partition that must be dropped.
pub(crate) fn collect_leaf_phys_ref(part: &Partition, phys_li: &mut Vec<i64>) {
  match &part.sub {
    Some(sub) => {
      for child in &sub.part_li {
        if matches!(child.meta.state, PartitionState::Detached) {
          continue;
        }
        collect_leaf_phys_ref(child, phys_li);
      }
    }
    None => phys_li.push(part.meta.phys_table_id),
  }
}

/// Whether a partition range intersects a query interval with explicit bounds.
pub(crate) fn range_intersects(
  part_lower: &[BoundValue],
  part_upper: &[BoundValue],
  query_lower: &[BoundValue],
  query_upper: &[BoundValue],
  upper_inclusive: bool,
) -> bool {
  let upper_ok = if upper_inclusive {
    cmp_bound_li(part_lower, query_upper) != Ordering::Greater
  } else {
    cmp_bound_li(part_lower, query_upper) == Ordering::Less
  };
  // Partition uppers are exclusive, so a query lower endpoint (inclusive or
  // not) never matches a partition that ends exactly at it.
  let lower_ok = cmp_bound_li(query_lower, part_upper) == Ordering::Less;
  upper_ok && lower_ok
}

/// Whether `covered_until` already reached the query end.
pub(crate) fn covered_query(
  covered_until: &[BoundValue],
  query_upper: &[BoundValue],
  upper_inclusive: bool,
) -> bool {
  if upper_inclusive {
    cmp_bound_li(covered_until, query_upper) == Ordering::Greater
  } else {
    cmp_bound_li(covered_until, query_upper) != Ordering::Less
  }
}
