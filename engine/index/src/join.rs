//! Secondary-index equality probes and the ordered nested-loop join.
//!
//! The inner side stays sorted by encoded index key, so one outer equality key
//! costs two `partition_point` searches (`O(log M)`) and yields a contiguous
//! slice of matches. A `NULL` probe returns no row, and an empty probe is
//! rejected, so a lookup can never degrade into a full index scan.

use anydb_base::{Datum, OwnedDatum};
use smallvec::SmallVec;

use crate::{
  error::{Error, Result},
  key::{Handle, IndexEntry, IndexKeyBuf},
  spec::IndexSpec,
};

/// Inline capacity of one outer equality probe.
const PROBE_INLINE: usize = 8;

/// One ordered inner row of an index nested-loop join.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexJoinRow {
  /// Encoded index key, including the handle tail of a non-unique entry.
  pub key: Vec<u8>,
  /// Primary-key handle of the base row.
  pub handle: Handle,
}

impl IndexJoinRow {
  /// Builds one join row from its encoded key and handle.
  #[inline]
  pub fn new(key: Vec<u8>, handle: Handle) -> Self {
    Self { key, handle }
  }

  /// Materializes one encoded index entry as an ordered join row.
  ///
  /// The entry is consumed so its key moves into the row instead of being
  /// cloned.
  pub fn from_entry(spec: &IndexSpec, entry: IndexEntry) -> Result<Self> {
    let decoded = spec.decode(&entry)?;
    Ok(Self {
      key: entry.key,
      handle: decoded.handle,
    })
  }
}

/// Inner side of an index nested-loop join.
///
/// Construction sorts the inner rows once (`O(M log M)`); every probe then
/// costs `O(log M)` and every emitted match is `O(1)`. A join of `N` outer keys
/// therefore costs `O(M log M + N log M + matches)` and never scans the whole
/// index.
#[derive(Debug, Clone)]
pub struct IndexNestedLoopJoin<'a> {
  spec: &'a IndexSpec,
  row_li: Vec<IndexJoinRow>,
}

impl<'a> IndexNestedLoopJoin<'a> {
  /// Builds the ordered inner side of `spec`.
  ///
  /// Every row must belong to the index prefix; a foreign key is corruption,
  /// not a reason to fall back to a scan.
  pub fn new(spec: &'a IndexSpec, mut row_li: Vec<IndexJoinRow>) -> Result<Self> {
    let prefix = spec.prefix()?;
    for row in &row_li {
      if !row.key.starts_with(&prefix) {
        return Err(Error::CorruptEntry("join row is outside the index prefix"));
      }
    }
    row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    Ok(Self { spec, row_li })
  }

  /// Inner rows matching one equality probe.
  ///
  /// The slice is empty when a probe value is `NULL`, which SQL equality never
  /// matches. The result is a view into the sorted inner side, so a lookup
  /// allocates nothing on the heap.
  pub fn probe(&self, value_li: &[Datum<'_>]) -> Result<&[IndexJoinRow]> {
    let mut prefix = IndexKeyBuf::new();
    self.probe_into(value_li, &mut prefix)
  }

  /// Probes with a caller-owned key buffer, so a join reuses one buffer.
  fn probe_into<'s>(
    &'s self,
    value_li: &[Datum<'_>],
    prefix: &mut IndexKeyBuf,
  ) -> Result<&'s [IndexJoinRow]> {
    if !self.spec.equality_prefix_into(value_li, prefix)? {
      return Ok(&[]);
    }
    let begin = self
      .row_li
      .partition_point(|row| row.key.as_slice() < prefix.as_slice());
    let tail = &self.row_li[begin..];
    let end = tail.partition_point(|row| row.key.starts_with(prefix.as_slice()));
    Ok(&tail[..end])
  }

  /// Handles matching one equality probe.
  pub fn handle_li(&self, value_li: &[Datum<'_>]) -> Result<Vec<&Handle>> {
    Ok(
      self
        .probe(value_li)?
        .iter()
        .map(|row| &row.handle)
        .collect(),
    )
  }

  /// Joins every outer probe key against the ordered inner side.
  ///
  /// The result keeps outer order and pairs each outer row index with every
  /// matching handle.
  pub fn join(&self, outer_li: &[Vec<OwnedDatum>]) -> Result<Vec<(usize, &Handle)>> {
    let mut out = Vec::new();
    let mut probe_li: SmallVec<[Datum<'_>; PROBE_INLINE]> = SmallVec::new();
    let mut prefix = IndexKeyBuf::new();
    for (outer_index, outer) in outer_li.iter().enumerate() {
      probe_li.clear();
      probe_li.extend(outer.iter().map(OwnedDatum::as_datum));
      for row in self.probe_into(&probe_li, &mut prefix)? {
        out.push((outer_index, &row.handle));
      }
    }
    Ok(out)
  }
}
