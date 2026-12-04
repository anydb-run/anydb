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
  /// Server default, resolved from `SqlDialect::ASC_DEFAULT_NULLS` or
  /// `SqlDialect::DESC_DEFAULT_NULLS`.
  #[default]
  Default,
  /// `NULLS FIRST`.
  First,
  /// `NULLS LAST`.
  Last,
}

/// Row-locking strength.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LockStrength {
  /// `FOR UPDATE`.
  Update,
  /// `FOR NO KEY UPDATE`.
  NoKeyUpdate,
  /// `FOR SHARE`.
  Share,
  /// `FOR KEY SHARE`.
  KeyShare,
}

/// Row-locking wait policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum LockWait {
  /// Block until the lock is available.
  #[default]
  Block,
  /// `NOWAIT`.
  NoWait,
  /// `SKIP LOCKED`.
  SkipLocked,
}

/// Window frame unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FrameUnit {
  /// `ROWS`.
  Rows,
  /// `RANGE`.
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
