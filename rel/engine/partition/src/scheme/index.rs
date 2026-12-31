//! Incrementally maintained routing indexes of one partition level.

use core::cmp::Ordering;

use ihash::{HashMap, HashMapExt};

use crate::{
  error::{Error, Result},
  scheme::{
    PartBound, Partition, PartitionState, PartitionStrategy, observe_bound, observe_value_li,
  },
  value::{PartValue, ValueKind, cmp_bound_li},
};

/// Canonical list tuple to partition position.
pub(crate) type ListMap = HashMap<Box<[PartValue]>, usize>;

/// Precomputed routing indexes of one level.
///
/// The variant matches the declared strategy, so a range level never allocates
/// a list or hash map it can never consult.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SchemeIndex {
  /// Explicit range partitions sorted by lower bound.
  Range {
    /// Positions sorted by their inclusive lower bound.
    order: Vec<usize>,
    /// Position of the default partition.
    default_idx: Option<usize>,
    /// Readable-or-pending partitions, excluding detached entries.
    attached_order: Vec<usize>,
  },
  /// Canonical list tuple to partition position.
  List {
    /// Canonical tuple to partition position.
    map: ListMap,
    /// Position of the default partition.
    default_idx: Option<usize>,
    /// Readable-or-pending partitions, excluding detached entries.
    attached_order: Vec<usize>,
  },
  /// Hash remainder to partition position.
  Hash {
    /// Sparse remainder map; a large modulus only allocates its live slots.
    map: HashMap<u32, usize>,
    /// Number of hash buckets declared by the level.
    modulus: u32,
    /// Readable-or-pending partitions, excluding detached entries.
    attached_order: Vec<usize>,
  },
}

impl SchemeIndex {
  /// Positions of explicit range partitions in lower-bound order.
  pub(crate) fn range_order(&self) -> &[usize] {
    match self {
      Self::Range { order, .. } => order,
      Self::List { .. } | Self::Hash { .. } => &[],
    }
  }

  /// Canonical list tuple map, present only for a list level.
  pub(crate) fn list_map(&self) -> Option<&ListMap> {
    match self {
      Self::List { map, .. } => Some(map),
      Self::Range { .. } | Self::Hash { .. } => None,
    }
  }

  /// Partition position captured by one hash remainder.
  pub(crate) fn hash_slot(&self, remainder: u32) -> Option<usize> {
    match self {
      Self::Hash { map, .. } => map.get(&remainder).copied(),
      Self::Range { .. } | Self::List { .. } => None,
    }
  }

  /// Position of the default partition, absent for a hash level.
  pub(crate) fn default_idx(&self) -> Option<usize> {
    match self {
      Self::Range { default_idx, .. } | Self::List { default_idx, .. } => *default_idx,
      Self::Hash { .. } => None,
    }
  }

  /// Readable-or-pending partitions, excluding detached entries.
  pub(crate) fn attached_order(&self) -> &[usize] {
    match self {
      Self::Range { attached_order, .. }
      | Self::List { attached_order, .. }
      | Self::Hash { attached_order, .. } => attached_order,
    }
  }

  /// Mutable attached list used while rebuilding the level.
  fn attached_order_mut(&mut self) -> &mut Vec<usize> {
    match self {
      Self::Range { attached_order, .. }
      | Self::List { attached_order, .. }
      | Self::Hash { attached_order, .. } => attached_order,
    }
  }

  /// Appends one just-indexed attached partition.
  pub(crate) fn push_attached(&mut self, idx: usize) {
    self.attached_order_mut().push(idx);
  }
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
  let SchemeIndex::Range { order, .. } = index else {
    return Err(Error::InvalidBound(
      "range scheme requires a range routing index",
    ));
  };
  let position = order.partition_point(|&other| {
    let PartBound::Range { lower: other, .. } = &part_li[other].bound else {
      return false;
    };
    cmp_bound_li(other, lower) != Ordering::Greater
  });
  if position > 0 {
    let previous = order[position - 1];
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
  if let Some(&next) = order.get(position)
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
  order.insert(position, idx);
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
  let SchemeIndex::List { map, .. } = index else {
    return Err(Error::InvalidBound(
      "list scheme requires a list routing index",
    ));
  };
  for tuple in value_li {
    let key: Box<[PartValue]> = tuple.clone().into_boxed_slice();
    if let Some(previous) = map.insert(key, idx) {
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
  let SchemeIndex::Hash { map, .. } = index else {
    return Err(Error::InvalidBound(
      "hash scheme requires a hash routing index",
    ));
  };
  if let Some(previous) = map.insert(*remainder, idx) {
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
  let slot = match index {
    SchemeIndex::Range { default_idx, .. } | SchemeIndex::List { default_idx, .. } => default_idx,
    SchemeIndex::Hash { .. } => {
      return Err(Error::InvalidBound("hash scheme has no default partition"));
    }
  };
  if let Some(previous) = slot.replace(idx) {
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
  let mut index = match strategy {
    PartitionStrategy::Range => SchemeIndex::Range {
      order: Vec::new(),
      default_idx: None,
      attached_order: Vec::with_capacity(part_li.len()),
    },
    PartitionStrategy::List => SchemeIndex::List {
      map: HashMap::with_capacity(part_li.len()),
      default_idx: None,
      attached_order: Vec::with_capacity(part_li.len()),
    },
    PartitionStrategy::Hash { modulus } => SchemeIndex::Hash {
      map: HashMap::with_capacity(part_li.len()),
      modulus,
      attached_order: Vec::with_capacity(part_li.len()),
    },
  };
  for (idx, part) in part_li.iter().enumerate() {
    if matches!(part.meta.state, PartitionState::Detached) {
      continue;
    }
    index.attached_order_mut().push(idx);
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
///
/// A detached partition is a live standalone table, so neither it nor its
/// sub-tree owns ranges that a drop may destroy.
pub(crate) fn collect_leaf_phys_ref(part: &Partition, phys_li: &mut Vec<i64>) {
  if matches!(part.meta.state, PartitionState::Detached) {
    return;
  }
  match &part.sub {
    Some(sub) => {
      for child in &sub.part_li {
        collect_leaf_phys_ref(child, phys_li);
      }
    }
    None => phys_li.push(part.meta.phys_table_id),
  }
}
