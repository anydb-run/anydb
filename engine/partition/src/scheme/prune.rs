//! Route selection and multi-level partition pruning.
//!
//! Point routing resolves one key tuple to a child index; range pruning walks
//! the ordered bounds once and folds the default-gap decision into the same
//! pass. List pruning compares every captured tuple against the query interval
//! with explicit endpoint inclusivity, and a `NULL` tuple never matches a
//! concrete comparison.

use core::{cmp::Ordering, num::NonZeroU32};

use crate::{
  error::{Error, Result},
  scheme::{PartBound, PartPred, PartitionScheme, PartitionStrategy, PrunedPart},
  value::{
    BoundValue, NullRoute, PartValue, cmp_bound_key, cmp_bound_key_route, cmp_bound_li, contains,
    contains_route, hash_remainder,
  },
};

impl PartitionScheme {
  /// Routes one key tuple to a child index, including the default partition.
  ///
  /// Any `NULL` component of a range key is routed by the scheme's
  /// [`NullRoute`]; the default route sends it to the default partition, so a
  /// key such as `[Int(5), Null]` can never match a range upper bound of
  /// `MAXVALUE`.
  pub(super) fn select_point_idx(&self, key: &[PartValue]) -> Result<Option<usize>> {
    match self.strategy {
      PartitionStrategy::Range => {
        if key.iter().any(|value| matches!(value, PartValue::Null)) {
          return Ok(self.select_null_idx(key));
        }
        let cnt = self.index.range_order.partition_point(|&idx| {
          match self.part_li.get(idx).map(|part| &part.bound) {
            Some(PartBound::Range { lower, .. }) => cmp_bound_key(lower, key) != Ordering::Greater,
            _ => false,
          }
        });
        if cnt > 0 {
          let idx = self.index.range_order[cnt - 1];
          if let Some(part) = self.part_li.get(idx)
            && let PartBound::Range { lower, upper } = &part.bound
            && part.meta.state.is_readable()
            && contains(lower, upper, key)
          {
            return Ok(Some(idx));
          }
        }
        Ok(self.readable_default())
      }
      PartitionStrategy::List => {
        if let Some(&idx) = self.index.list_map.get(key)
          && self
            .part_li
            .get(idx)
            .is_some_and(|part| part.meta.state.is_readable())
        {
          return Ok(Some(idx));
        }
        Ok(self.readable_default())
      }
      PartitionStrategy::Hash { modulus } => {
        let modulus =
          NonZeroU32::new(modulus).ok_or(Error::InvalidBound("hash modulus must be positive"))?;
        let remainder = hash_remainder(key, modulus);
        if let Some(&idx) = self.index.hash_slot.get(&remainder)
          && self
            .part_li
            .get(idx)
            .is_some_and(|part| part.meta.state.is_readable())
        {
          return Ok(Some(idx));
        }
        Ok(None)
      }
    }
  }

  /// Index of the default partition when it is still readable.
  fn readable_default(&self) -> Option<usize> {
    self.index.default_idx.filter(|&idx| {
      self
        .part_li
        .get(idx)
        .is_some_and(|part| part.meta.state.is_readable())
    })
  }

  /// Routes a key tuple that contains `NULL` under the scheme's null policy.
  fn select_null_idx(&self, key: &[PartValue]) -> Option<usize> {
    let route = match self.null_route {
      NullRoute::Default => return self.readable_default(),
      route @ (NullRoute::Lowest | NullRoute::Highest) => route,
    };
    let cnt = self.index.range_order.partition_point(|&idx| {
      match self.part_li.get(idx).map(|part| &part.bound) {
        Some(PartBound::Range { lower, .. }) => {
          cmp_bound_key_route(lower, key, route) != Ordering::Greater
        }
        _ => false,
      }
    });
    if cnt > 0 {
      let idx = self.index.range_order[cnt - 1];
      if let Some(part) = self.part_li.get(idx)
        && let PartBound::Range { lower, upper } = &part.bound
        && part.meta.state.is_readable()
        && contains_route(lower, upper, key, route)
      {
        return Some(idx);
      }
    }
    self.readable_default()
  }

  /// Child indexes intersecting one query range.
  ///
  /// The default-gap decision is folded into the same walk, so the range
  /// binary search and coverage scan run exactly once. A gap is only reported
  /// when the readable partitions do not cover the whole query.
  fn select_range_li(
    &self,
    query_lower: &[BoundValue],
    query_upper: &[BoundValue],
    lower_inclusive: bool,
    upper_inclusive: bool,
  ) -> Vec<usize> {
    let mut out = Vec::new();
    match self.strategy {
      PartitionStrategy::Range => {
        // Partition uppers are exclusive, so a partition ending at or before
        // the query lower endpoint can never intersect it. The query lower
        // endpoint inclusivity never changes which explicit ranges match; it
        // only matters for exact list tuples below.
        let start = self.index.range_order.partition_point(|&idx| {
          match self.part_li.get(idx).map(|part| &part.bound) {
            Some(PartBound::Range { upper, .. }) => {
              cmp_bound_li(upper, query_lower) != Ordering::Greater
            }
            _ => false,
          }
        });
        let mut covered_until = query_lower.to_vec();
        let mut default_hit = false;
        let mut complete = false;
        for &idx in &self.index.range_order[start..] {
          let Some(part) = self.part_li.get(idx) else {
            default_hit = true;
            continue;
          };
          let PartBound::Range { lower, upper } = &part.bound else {
            default_hit = true;
            continue;
          };
          if starts_after_query(lower, query_upper, upper_inclusive) {
            break;
          }
          if !part.meta.state.is_readable() {
            default_hit = true;
            continue;
          }
          if cmp_bound_li(&covered_until, lower) == Ordering::Less {
            default_hit = true;
          }
          if range_intersects(
            lower,
            upper,
            query_lower,
            query_upper,
            lower_inclusive,
            upper_inclusive,
          ) {
            out.push(idx);
          }
          if cmp_bound_li(&covered_until, upper) == Ordering::Less {
            covered_until = upper.clone();
          }
          if covered_query(&covered_until, query_upper, upper_inclusive) {
            complete = true;
            break;
          }
        }
        if !complete {
          default_hit = true;
        }
        if default_hit && let Some(idx) = self.readable_default() {
          out.push(idx);
        }
      }
      PartitionStrategy::List => {
        for &idx in &self.index.attached_order {
          let Some(part) = self.part_li.get(idx) else {
            continue;
          };
          if !part.meta.state.is_readable() {
            continue;
          }
          if let PartBound::List { value_li } = &part.bound
            && value_li.iter().any(|tuple| {
              interval_contains(
                query_lower,
                query_upper,
                lower_inclusive,
                upper_inclusive,
                tuple,
              )
            })
          {
            out.push(idx);
          }
        }
        if let Some(idx) = self.readable_default() {
          out.push(idx);
        }
      }
      PartitionStrategy::Hash { .. } => {
        out.extend(
          self
            .part_li
            .iter()
            .enumerate()
            .filter_map(|(idx, part)| part.meta.state.is_readable().then_some(idx)),
        );
      }
    }
    out
  }

  /// Every readable child in scan order.
  fn select_all_li(&self) -> Vec<usize> {
    let mut out = Vec::with_capacity(self.part_li.len());
    match self.strategy {
      PartitionStrategy::Range => {
        out.extend(self.index.range_order.iter().copied().filter(|&idx| {
          self
            .part_li
            .get(idx)
            .is_some_and(|part| part.meta.state.is_readable())
        }));
        if let Some(idx) = self.readable_default() {
          out.push(idx);
        }
      }
      PartitionStrategy::List | PartitionStrategy::Hash { .. } => {
        out.extend(self.index.attached_order.iter().copied().filter(|&idx| {
          self
            .part_li
            .get(idx)
            .is_some_and(|part| part.meta.state.is_readable())
        }));
      }
    }
    out
  }

  /// Recursively prunes one level and every readable leaf below it.
  pub(crate) fn prune_level(
    &self,
    pred_li: &[PartPred],
    level: usize,
    prefix: &mut Vec<usize>,
    out: &mut Vec<PrunedPart>,
  ) -> Result<()> {
    let idx_li = match pred_li.get(level) {
      None | Some(PartPred::All) => self.select_all_li(),
      Some(PartPred::Point(key)) => {
        self.check_key(key)?;
        self.select_point_idx(key)?.into_iter().collect()
      }
      Some(PartPred::PointList(key_li)) => {
        let mut out_li = Vec::with_capacity(key_li.len());
        for key in key_li {
          self.check_key(key)?;
          if let Some(idx) = self.select_point_idx(key)?
            && !out_li.contains(&idx)
          {
            out_li.push(idx);
          }
        }
        out_li
      }
      Some(PartPred::Range {
        lower,
        upper,
        lower_inclusive,
        upper_inclusive,
      }) => {
        self.check_bound(lower)?;
        self.check_bound(upper)?;
        match cmp_bound_li(lower, upper) {
          Ordering::Less => self.select_range_li(lower, upper, *lower_inclusive, *upper_inclusive),
          Ordering::Equal if *lower_inclusive && *upper_inclusive => {
            self.select_range_li(lower, upper, true, true)
          }
          _ => Vec::new(),
        }
      }
    };
    for idx in idx_li {
      let Some(part) = self.part_li.get(idx) else {
        continue;
      };
      prefix.push(idx);
      match &part.sub {
        Some(sub) => sub.prune_level(pred_li, level + 1, prefix, out)?,
        None => out.push(PrunedPart {
          path: prefix.clone(),
          table_id: part.meta.table_id,
          phys_table_id: part.meta.phys_table_id,
          name: part.meta.name.clone(),
          state: part.meta.state,
        }),
      }
      prefix.pop();
    }
    Ok(())
  }
}

/// Whether a partition starts after the query upper endpoint.
fn starts_after_query(
  part_lower: &[BoundValue],
  query_upper: &[BoundValue],
  upper_inclusive: bool,
) -> bool {
  if upper_inclusive {
    cmp_bound_li(part_lower, query_upper) == Ordering::Greater
  } else {
    cmp_bound_li(part_lower, query_upper) != Ordering::Less
  }
}

/// Whether a partition range intersects a query interval with explicit bounds.
///
/// The partition upper endpoint is exclusive, so the query lower endpoint
/// inclusivity never changes the result: a partition ending exactly at the
/// query lower endpoint contains no matching key either way.
pub(crate) fn range_intersects(
  part_lower: &[BoundValue],
  part_upper: &[BoundValue],
  query_lower: &[BoundValue],
  query_upper: &[BoundValue],
  _lower_inclusive: bool,
  upper_inclusive: bool,
) -> bool {
  let lower_ok = cmp_bound_li(query_lower, part_upper) == Ordering::Less;
  let upper_ok = if upper_inclusive {
    cmp_bound_li(part_lower, query_upper) != Ordering::Greater
  } else {
    cmp_bound_li(part_lower, query_upper) == Ordering::Less
  };
  lower_ok && upper_ok
}

/// Whether `covered_until` already reached the query end.
///
/// Equality covers an inclusive query end when the upper bound contains
/// `MAXVALUE`, because no concrete tuple can equal or pass that sentinel.
pub(crate) fn covered_query(
  covered_until: &[BoundValue],
  query_upper: &[BoundValue],
  upper_inclusive: bool,
) -> bool {
  match cmp_bound_li(covered_until, query_upper) {
    Ordering::Greater => true,
    Ordering::Equal => {
      !upper_inclusive
        || query_upper
          .iter()
          .any(|value| matches!(value, BoundValue::Max))
    }
    Ordering::Less => false,
  }
}

/// Whether one captured tuple lies in the query interval with its endpoints.
///
/// SQL `NULL` never satisfies a comparison against a concrete bound, so a
/// tuple with a `NULL` component is rejected as soon as the bound on that
/// component is a concrete value.
fn interval_contains(
  query_lower: &[BoundValue],
  query_upper: &[BoundValue],
  lower_inclusive: bool,
  upper_inclusive: bool,
  key: &[PartValue],
) -> bool {
  lower_endpoint_ok(query_lower, key, lower_inclusive)
    && upper_endpoint_ok(query_upper, key, upper_inclusive)
}

/// Whether `key` is at or after `bound`.
fn lower_endpoint_ok(bound: &[BoundValue], key: &[PartValue], inclusive: bool) -> bool {
  for (bound, key) in bound.iter().zip(key) {
    match compare_optional(bound, key) {
      None => return false,
      Some(Ordering::Less) => return true,
      Some(Ordering::Greater) => return false,
      Some(Ordering::Equal) => {}
    }
  }
  match bound.len().cmp(&key.len()) {
    Ordering::Less => true,
    Ordering::Equal => inclusive,
    Ordering::Greater => false,
  }
}

/// Whether `key` is at or before `bound`.
fn upper_endpoint_ok(bound: &[BoundValue], key: &[PartValue], inclusive: bool) -> bool {
  for (bound, key) in bound.iter().zip(key) {
    match compare_optional(bound, key) {
      None => return false,
      Some(Ordering::Greater) => return true,
      Some(Ordering::Less) => return false,
      Some(Ordering::Equal) => {}
    }
  }
  match bound.len().cmp(&key.len()) {
    Ordering::Greater => true,
    Ordering::Equal => inclusive,
    Ordering::Less => false,
  }
}

/// Ordering of one bound component against one key component.
///
/// `None` means the comparison is unknown because exactly one side is `NULL`.
fn compare_optional(bound: &BoundValue, key: &PartValue) -> Option<Ordering> {
  match (bound, key) {
    (BoundValue::Min, _) => Some(Ordering::Less),
    (BoundValue::Max, _) => Some(Ordering::Greater),
    (BoundValue::Value(value), PartValue::Null) => match value {
      PartValue::Null => Some(Ordering::Equal),
      _ => None,
    },
    (BoundValue::Value(value), key) => match value {
      PartValue::Null => None,
      _ => Some(value.cmp(key)),
    },
  }
}
