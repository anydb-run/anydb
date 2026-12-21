//! Multi-range splitting and paging remainder calculation.
//!
//! Mirrors TiDB's `KeyRanges.Split` and `copIteratorWorker.calculateRemain`
//! (`ref/competitor/tidb/pkg/store/copr/{key_ranges.go,coprocessor.go}`):
//! each half-open range `[start, end)` treats an empty `end` as `+inf`.

use anydb_base::{KeyBound, KeyRange as CoreKeyRange, next_key};
use anydb_kv_proto::coprocessor::KeyRange;

/// Ordered, non-empty list of half-open coprocessor key ranges `[start, end)`.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct KeyRanges {
  range_li: Vec<KeyRange>,
}

impl KeyRanges {
  /// Builds a sorted, merged range list dropping empty intervals.
  pub(crate) fn new(range_li: Vec<KeyRange>) -> Self {
    let core_li = range_li
      .into_iter()
      .map(|range| {
        let end = if range.end.is_empty() {
          KeyBound::Unbounded
        } else {
          KeyBound::Excluded(range.end)
        };
        CoreKeyRange::with_bound(KeyBound::Included(range.start), end)
      });
    let range_li = CoreKeyRange::merge_li(core_li.collect())
      .into_iter()
      .map(|range| KeyRange {
        start: match range.begin {
          KeyBound::Unbounded => Vec::new(),
          KeyBound::Included(key) => key,
          KeyBound::Excluded(key) => next_key(&key),
        },
        end: match range.end {
          KeyBound::Unbounded => Vec::new(),
          KeyBound::Excluded(key) => key,
          KeyBound::Included(key) => next_key(&key),
        },
      })
      .collect();
    Self { range_li }
  }

  /// Builds a single-range list when `[start, end)` is non-empty.
  pub(crate) fn single(start: Vec<u8>, end: Vec<u8>) -> Self {
    if !end.is_empty() && start >= end {
      return Self::default();
    }
    Self {
      range_li: vec![KeyRange { start, end }],
    }
  }

  /// Whether no remaining key range exists.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.range_li.is_empty()
  }

  /// First sub-range in ascending order.
  #[inline]
  pub(crate) fn first(&self) -> Option<&KeyRange> {
    self.range_li.first()
  }

  /// Last sub-range in ascending order.
  #[inline]
  pub(crate) fn last(&self) -> Option<&KeyRange> {
    self.range_li.last()
  }

  /// Clips every sub-range to the region half-open interval `[region_start, region_end)`.
  ///
  /// An empty `region_end` represents `+inf`.
  pub(crate) fn clip(&self, region_start: &[u8], region_end: &[u8]) -> Self {
    let mut out = Vec::with_capacity(self.range_li.len());
    for range in &self.range_li {
      let start = if range.start.as_slice() < region_start {
        region_start.to_vec()
      } else {
        range.start.clone()
      };
      let end = match (range.end.is_empty(), region_end.is_empty()) {
        (true, true) => Vec::new(),
        (true, false) => region_end.to_vec(),
        (false, true) => range.end.clone(),
        (false, false) => {
          if range.end.as_slice() <= region_end {
            range.end.clone()
          } else {
            region_end.to_vec()
          }
        }
      };
      if end.is_empty() || start < end {
        out.push(KeyRange { start, end });
      }
    }
    Self { range_li: out }
  }

  /// Splits this range list into `(left, right)` around `key`.
  ///
  /// Matches TiDB `KeyRanges.Split`: finds the first range whose exclusive end
  /// is strictly greater than `key` (or unbounded). If `key` falls strictly
  /// inside that range (`start < key < end`), the range splits into
  /// `[start, key)` on the left and `[key, end)` on the right.
  pub(crate) fn split(&self, key: &[u8]) -> (Self, Self) {
    let pos = self
      .range_li
      .partition_point(|range| !range.end.is_empty() && range.end.as_slice() <= key);
    if let Some(pivot) = self.range_li.get(pos)
      && pivot.start.as_slice() < key
    {
      let mut left = self.range_li[..pos].to_vec();
      left.push(KeyRange {
        start: pivot.start.clone(),
        end: key.to_vec(),
      });
      let mut right = Vec::with_capacity(self.range_li.len().saturating_sub(pos));
      right.push(KeyRange {
        start: key.to_vec(),
        end: pivot.end.clone(),
      });
      if let Some(tail) = self.range_li.get(pos.saturating_add(1)..) {
        right.extend_from_slice(tail);
      }
      return (Self { range_li: left }, Self { range_li: right });
    }
    (
      Self {
        range_li: self.range_li[..pos].to_vec(),
      },
      Self {
        range_li: self.range_li[pos..].to_vec(),
      },
    )
  }

  /// Computes the remaining sub-ranges after one paging response covering `split`.
  ///
  /// Mirrors TiDB `copIteratorWorker.calculateRemain`:
  /// - Forward (`desc == false`): all keys `< split.end` are consumed, so keep
  ///   the right half after `split.end`.
  /// - Reverse (`desc == true`): all keys `>= split.start` are consumed, so keep
  ///   the left half before `split.start`.
  pub(crate) fn calculate_remain(&self, split: Option<&KeyRange>, desc: bool) -> Self {
    let Some(split) = split else {
      return self.clone();
    };
    if desc {
      let (left, _) = self.split(&split.start);
      left
    } else if split.end.is_empty() {
      // Covering through `+inf` exhausts every remaining sub-range.
      Self::default()
    } else {
      let (_, right) = self.split(&split.end);
      right
    }
  }

  /// Drops the front (forward) or back (reverse) sub-range once completed.
  pub(crate) fn pop_active(&mut self, desc: bool) -> Option<KeyRange> {
    if desc {
      self.range_li.pop()
    } else if self.range_li.is_empty() {
      None
    } else {
      Some(self.range_li.remove(0))
    }
  }
}
