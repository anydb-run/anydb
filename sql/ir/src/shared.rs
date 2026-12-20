//! Enumerations shared by the PostgreSQL AST, the shared IR and the planner.
//!
//! The dialect front ends re-export these exact types instead of declaring a
//! private copy, so an AST node can flow into a plan node without a
//! conversion table.

/// Join flavour shared by every dialect front end.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JoinKind {
  /// `INNER JOIN`.
  Inner,
  /// `LEFT [OUTER] JOIN`.
  Left,
  /// `RIGHT [OUTER] JOIN`.
  Right,
  /// `FULL [OUTER] JOIN`.
  Full,
  /// `CROSS JOIN`.
  Cross,
  /// `SEMI JOIN` (`EXISTS` / `IN` decorrelation; emits left rows with a match).
  Semi,
  /// `ANTI SEMI JOIN` (`NOT EXISTS` decorrelation; emits left rows with no match).
  AntiSemi,
  /// `LEFT OUTER SEMI JOIN` (emits every left row plus a match boolean flag).
  LeftOuterSemi,
  /// `ANTI LEFT OUTER SEMI JOIN` (emits every left row plus a non-match boolean flag).
  AntiLeftOuterSemi,
}

impl JoinKind {
  /// Whether this join is any semi or anti-semi flavour.
  #[inline]
  pub const fn is_semi(self) -> bool {
    matches!(
      self,
      Self::Semi | Self::AntiSemi | Self::LeftOuterSemi | Self::AntiLeftOuterSemi
    )
  }

  /// Whether this join preserves every left row and appends one boolean match column.
  #[inline]
  pub const fn is_outer_semi(self) -> bool {
    matches!(self, Self::LeftOuterSemi | Self::AntiLeftOuterSemi)
  }

  /// Whether this join outputs only left-side columns.
  #[inline]
  pub const fn emits_left_only(self) -> bool {
    matches!(self, Self::Semi | Self::AntiSemi)
  }
}

/// Sort direction for an `ORDER BY` item or an index column.
///
/// `Default` retains the dialect default so a front end can defer the
/// decision to [`crate::OrderByItem`] consumers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum SortDir {
  /// Server default.
  #[default]
  Default,
  /// `ASC`.
  Asc,
  /// `DESC`.
  Desc,
}

/// Null placement for an `ORDER BY` item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum NullOrder {
  /// Server default, resolved from `SqlDialect::ASC_DEFAULT_NULL` or
  /// `SqlDialect::DESC_DEFAULT_NULL`.
  #[default]
  Default,
  /// `NULLS FIRST`.
  First,
  /// `NULLS LAST`.
  Last,
}

/// Window frame unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum FrameUnit {
  /// `ROWS`.
  Rows,
  /// `RANGE`.
  #[default]
  Range,
  /// `GROUPS`.
  Groups,
}

/// Window frame exclusion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum FrameExclusion {
  /// No exclusion.
  #[default]
  NoOthers,
  /// `EXCLUDE CURRENT ROW`.
  CurrentRow,
  /// `EXCLUDE GROUP`.
  Group,
  /// `EXCLUDE TIES`.
  Ties,
}

/// Whether a `MERGE` arm matches a target row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MergeMatch {
  /// `WHEN MATCHED`.
  Matched,
  /// `WHEN NOT MATCHED [BY TARGET]`.
  NotMatchedByTarget,
  /// `WHEN NOT MATCHED BY SOURCE`.
  NotMatchedBySource,
}

/// Set operator that combines two queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SetOpKind {
  /// `UNION`.
  Union,
  /// `INTERSECT`.
  Intersect,
  /// `EXCEPT`.
  Except,
}

/// Command a row-security policy applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PolicyCommand {
  /// `ALL`.
  All,
  /// `SELECT`.
  Select,
  /// `INSERT`.
  Insert,
  /// `UPDATE`.
  Update,
  /// `DELETE`.
  Delete,
}
