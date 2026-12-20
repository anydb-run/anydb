// Sort key encoding, ordering and retained-row handles.

use crate::eq_key::{EqKeyBuf, append_eq_key_owned, encode_eq_key_row};

/// Appends one injective encoding of `value` through the shared segment writer.
#[inline]
fn append_canonical_key(value: &OwnedDatum, out: &mut impl EqKeyBuf) -> Result<()> {
  append_eq_key_owned(value, out)
}

/// Encodes selected key columns into `out` (cleared first), reusing caller capacity.
pub(crate) fn encode_row_key_into(
  row: &[OwnedDatum],
  key_col_li: &[usize],
  out: &mut Vec<u8>,
) -> Result<()> {
  encode_eq_key_row(row, key_col_li, out)
}

/// Encodes selected key columns into an inline small byte buffer without heap allocation for <= 32B keys.
pub(crate) fn encode_row_key_into_small(
  row: &[OwnedDatum],
  key_col_li: &[usize],
  out: &mut SmallVec<[u8; 32]>,
) -> Result<()> {
  encode_eq_key_row(row, key_col_li, out)
}

/// Encodes selected key columns into an exact hash key.
pub fn row_key(row: &[OwnedDatum], key_col_li: &[usize]) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(key_col_li.len() * 16);
  encode_row_key_into(row, key_col_li, &mut out)?;
  Ok(out)
}

/// One sort key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKeySpec {
  /// Column slot.
  pub col: usize,
  /// Direction.
  pub dir: SortDir,
  /// Null placement.
  pub null_order: NullOrder,
}

impl SortKeySpec {
  /// Resolves a server-default null placement from the dialect policy.
  #[must_use]
  pub fn resolved<D: SqlDialect>(mut self) -> Self {
    if self.null_order == NullOrder::Default {
      self.null_order = default_null_order::<D>(self.dir);
    }
    self
  }

  /// Builds an ascending `NULLS LAST` key.
  pub const fn asc(col: usize) -> Self {
    Self {
      col,
      dir: SortDir::Asc,
      null_order: NullOrder::Last,
    }
  }

  /// Builds a descending `NULLS LAST` key.
  pub const fn desc(col: usize) -> Self {
    Self {
      col,
      dir: SortDir::Desc,
      null_order: NullOrder::Last,
    }
  }
}

/// Server-default null placement for one direction.
pub const fn default_null_order<D: SqlDialect>(dir: SortDir) -> NullOrder {
  let order = match dir {
    SortDir::Desc => D::DESC_DEFAULT_NULL,
    SortDir::Asc | SortDir::Default => D::ASC_DEFAULT_NULL,
  };
  match order {
    DefaultNullOrder::First => NullOrder::First,
    DefaultNullOrder::Last => NullOrder::Last,
  }
}

/// Compares two rows under `key_li`.
///
/// PostgreSQL places `NULL` last for ascending order and first for descending
/// order unless `NULLS FIRST`/`NULLS LAST` overrides it.
pub fn cmp_row(left: &[OwnedDatum], right: &[OwnedDatum], key_li: &[SortKeySpec]) -> Ordering {
  for key in key_li {
    let left_value = left.get(key.col).unwrap_or(&OwnedDatum::Null);
    let right_value = right.get(key.col).unwrap_or(&OwnedDatum::Null);
    let order = cmp_key_value(left_value, right_value, key);
    if order != Ordering::Equal {
      return order;
    }
  }
  Ordering::Equal
}

/// Compares two compact key rows whose values are already in key order.
pub(crate) fn cmp_key_row(
  left: &[OwnedDatum],
  right: &[OwnedDatum],
  key_li: &[SortKeySpec],
) -> Ordering {
  for ((left_value, right_value), key) in left.iter().zip(right).zip(key_li) {
    let order = cmp_key_value(left_value, right_value, key);
    if order != Ordering::Equal {
      return order;
    }
  }
  Ordering::Equal
}

/// Compares one key column under its direction and null placement.
fn cmp_key_value(left: &OwnedDatum, right: &OwnedDatum, key: &SortKeySpec) -> Ordering {
  match (left.is_null(), right.is_null()) {
    (true, true) => Ordering::Equal,
    (true, false) => match key.null_order {
      NullOrder::First => Ordering::Less,
      NullOrder::Last => Ordering::Greater,
      NullOrder::Default => match key.dir {
        SortDir::Desc => Ordering::Less,
        SortDir::Asc | SortDir::Default => Ordering::Greater,
      },
    },
    (false, true) => match key.null_order {
      NullOrder::First => Ordering::Greater,
      NullOrder::Last => Ordering::Less,
      NullOrder::Default => match key.dir {
        SortDir::Desc => Ordering::Greater,
        SortDir::Asc | SortDir::Default => Ordering::Less,
      },
    },
    (false, false) => {
      let order = cmp_datum(left, right);
      if key.dir == SortDir::Desc {
        order.reverse()
      } else {
        order
      }
    }
  }
}

/// One min-heap element: the current row of one spilled run reader.
struct HeapItem {
  row: DataRow,
  cursor: usize,
  key_li: Rc<[SortKeySpec]>,
}

impl Ord for HeapItem {
  fn cmp(&self, other: &Self) -> Ordering {
    cmp_row(&other.row, &self.row, &self.key_li).then_with(|| other.cursor.cmp(&self.cursor))
  }
}

impl PartialOrd for HeapItem {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Eq for HeapItem {}

impl PartialEq for HeapItem {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

/// One selected row of a retained column batch.
#[derive(Debug, Clone, Copy)]
struct RowHandle {
  chunk: u32,
  row: u32,
}

/// One row retained in memory together with its extracted sort key.
struct SortEntry {
  handle: RowHandle,
  /// Order-preserving prefix of the leading key, when its type supports one.
  prefix: u64,
  key: DataRow,
}

/// One row retained by a bounded top-N heap; the greatest row is evicted.
struct TopItem {
  handle: RowHandle,
  prefix: u64,
  key: DataRow,
  key_li: Rc<[SortKeySpec]>,
  byte: usize,
}

impl Ord for TopItem {
  fn cmp(&self, other: &Self) -> Ordering {
    cmp_sort_row(
      &self.key,
      &other.key,
      &self.key_li,
      self.prefix,
      other.prefix,
    )
  }
}

impl PartialOrd for TopItem {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Eq for TopItem {}

impl PartialEq for TopItem {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}
