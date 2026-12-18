use super::*;

/// One window frame bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameBound {
  /// `UNBOUNDED PRECEDING`.
  UnboundedPreceding,
  /// `n PRECEDING`.
  Preceding(i64),
  /// `CURRENT ROW`.
  CurrentRow,
  /// `n FOLLOWING`.
  Following(i64),
  /// `UNBOUNDED FOLLOWING`.
  UnboundedFollowing,
}

/// One resolved window frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameSpec {
  /// `ROWS`, `RANGE` or `GROUPS`.
  pub unit: FrameUnit,
  /// Start bound.
  pub start: FrameBound,
  /// End bound, `None` means `CURRENT ROW`.
  pub end: Option<FrameBound>,
  /// Frame exclusion.
  pub exclusion: FrameExclusion,
}

impl FrameSpec {
  /// Default frame: unbounded preceding through the current peer group.
  pub const fn default_with_order() -> Self {
    Self {
      unit: FrameUnit::Range,
      start: FrameBound::UnboundedPreceding,
      end: Some(FrameBound::CurrentRow),
      exclusion: FrameExclusion::NoOthers,
    }
  }

  /// Whole-partition frame used when the window has no ordering.
  pub const fn whole_partition() -> Self {
    Self {
      unit: FrameUnit::Rows,
      start: FrameBound::UnboundedPreceding,
      end: Some(FrameBound::UnboundedFollowing),
      exclusion: FrameExclusion::NoOthers,
    }
  }

  /// Whether this frame is a `RANGE` frame with an offset bound.
  pub const fn has_range_offset(self) -> bool {
    if !matches!(self.unit, FrameUnit::Range) {
      return false;
    }
    let end = match self.end {
      Some(end) => end,
      None => FrameBound::CurrentRow,
    };
    matches!(
      self.start,
      FrameBound::Preceding(_) | FrameBound::Following(_)
    ) || matches!(end, FrameBound::Preceding(_) | FrameBound::Following(_))
  }
}

/// Window function identity with executor arguments.
#[derive(Debug, Clone)]
pub enum WindowFuncSpec {
  /// `row_number()`.
  RowNumber,
  /// `rank()`.
  Rank,
  /// `dense_rank()`.
  DenseRank,
  /// `percent_rank()`.
  PercentRank,
  /// `cume_dist()`.
  CumeDist,
  /// `ntile(n)`.
  Ntile(u32),
  /// `lag(expr, offset, default)`.
  Lag {
    /// Argument column.
    arg: usize,
    /// Row offset, at least one.
    offset: i64,
    /// Value produced past the partition edge.
    default: Option<OwnedDatum>,
  },
  /// `lead(expr, offset, default)`.
  Lead {
    /// Argument column.
    arg: usize,
    /// Row offset, at least one.
    offset: i64,
    /// Value produced past the partition edge.
    default: Option<OwnedDatum>,
  },
  /// `first_value(expr)`.
  FirstValue(ScalarExpr),
  /// `last_value(expr)`.
  LastValue(ScalarExpr),
  /// `nth_value(expr, n)`.
  NthValue {
    /// Argument expression.
    arg: ScalarExpr,
    /// One-based row offset evaluated on the current row.
    offset: ScalarExpr,
  },
  /// Aggregate over the frame reading one column slot.
  Aggregate(AggFunc, usize),
  /// Aggregate over the frame evaluating an expression or `COUNT(*)` (`None`).
  AggregateExpr(AggFunc, Option<ScalarExpr>),
  /// Two-argument aggregate over the frame (`jsonb_object_agg(k, v)` or `string_agg(v, sep)`).
  AggregatePairExpr(AggFunc, ScalarExpr, ScalarExpr),
}

/// One window item.
#[derive(Debug, Clone)]
pub struct WindowSpec {
  /// `PARTITION BY` columns.
  pub partition_col_li: Vec<usize>,
  /// `ORDER BY` keys.
  pub order_key_li: Vec<SortKeySpec>,
  /// Window function.
  pub func: WindowFuncSpec,
  /// `FILTER (WHERE ...)` predicate of a window aggregate.
  pub filter: Option<Predicate>,
  /// Explicit frame, or `None` for the default.
  pub frame: Option<FrameSpec>,
}
