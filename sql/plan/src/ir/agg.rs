//! Aggregate and window invocation metadata.

use core::ops::Range;

use anydb_expr::ExprId;
use anydb_sql_ir::SortDir;

/// Aggregate function identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFunc {
  /// `count`.
  Count,
  /// `sum`.
  Sum,
  /// `avg`.
  Avg,
  /// `min`.
  Min,
  /// `max`.
  Max,
  /// `bool_and`.
  BoolAnd,
  /// `bool_or`.
  BoolOr,
  /// `bit_and`.
  BitAnd,
  /// `bit_or`.
  BitOr,
  /// `bit_xor`.
  BitXor,
  /// `every`.
  Every,
  /// `string_agg`.
  StringAgg,
  /// `array_agg`.
  ArrayAgg,
  /// `var_pop`.
  VarPop,
  /// `var_samp`.
  VarSamp,
  /// `jsonb_agg`.
  JsonbAgg,
  /// `jsonb_object_agg`.
  JsonbObjectAgg,
  /// `json_agg`.
  JsonAgg,
  /// `json_object_agg`.
  JsonObjectAgg,
  /// `percentile_cont` ordered-set aggregate.
  PercentileCont,
  /// `percentile_disc` ordered-set aggregate.
  PercentileDisc,
}

impl AggFunc {
  /// Resolves an aggregate name, ignoring ASCII case without allocating.
  pub fn from_name(name: &str) -> Option<Self> {
    const NAME_LI: [(&str, AggFunc); 21] = [
      ("count", AggFunc::Count),
      ("sum", AggFunc::Sum),
      ("avg", AggFunc::Avg),
      ("min", AggFunc::Min),
      ("max", AggFunc::Max),
      ("bool_and", AggFunc::BoolAnd),
      ("bool_or", AggFunc::BoolOr),
      ("bit_and", AggFunc::BitAnd),
      ("bit_or", AggFunc::BitOr),
      ("bit_xor", AggFunc::BitXor),
      ("every", AggFunc::Every),
      ("string_agg", AggFunc::StringAgg),
      ("array_agg", AggFunc::ArrayAgg),
      ("var_pop", AggFunc::VarPop),
      ("var_samp", AggFunc::VarSamp),
      ("jsonb_agg", AggFunc::JsonbAgg),
      ("jsonb_object_agg", AggFunc::JsonbObjectAgg),
      ("json_agg", AggFunc::JsonAgg),
      ("json_object_agg", AggFunc::JsonObjectAgg),
      ("percentile_cont", AggFunc::PercentileCont),
      ("percentile_disc", AggFunc::PercentileDisc),
    ];
    if let Some((_, func)) = NAME_LI
      .iter()
      .find(|(candidate, _)| candidate.eq_ignore_ascii_case(name))
    {
      return Some(*func);
    }
    name
      .eq_ignore_ascii_case("variance")
      .then_some(Self::VarSamp)
  }

  /// Canonical `pg_catalog` name.
  pub const fn name(self) -> &'static str {
    match self {
      Self::Count => "count",
      Self::Sum => "sum",
      Self::Avg => "avg",
      Self::Min => "min",
      Self::Max => "max",
      Self::BoolAnd => "bool_and",
      Self::BoolOr => "bool_or",
      Self::BitAnd => "bit_and",
      Self::BitOr => "bit_or",
      Self::BitXor => "bit_xor",
      Self::Every => "every",
      Self::StringAgg => "string_agg",
      Self::ArrayAgg => "array_agg",
      Self::VarPop => "var_pop",
      Self::VarSamp => "var_samp",
      Self::JsonbAgg => "jsonb_agg",
      Self::JsonbObjectAgg => "jsonb_object_agg",
      Self::JsonAgg => "json_agg",
      Self::JsonObjectAgg => "json_object_agg",
      Self::PercentileCont => "percentile_cont",
      Self::PercentileDisc => "percentile_disc",
    }
  }
}

/// One aggregate invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggItem {
  /// Aggregate identity.
  pub func: AggFunc,
  /// Argument expression, `None` for `count(*)`.
  pub arg: Option<ExprId>,
  /// Separator of `string_agg` or value argument of `jsonb_object_agg`.
  pub delim: Option<ExprId>,
  /// Whether `DISTINCT` was present.
  pub distinct: bool,
  /// `FILTER (WHERE ...)` predicate.
  pub filter: Option<ExprId>,
  /// Index into [`PlanRef::sort_key_li`] for the aggregate-local `ORDER BY`.
  ///
  /// An empty range means the aggregate has no local ordering.
  pub order_li: Range<u32>,
  /// Direction of the `WITHIN GROUP (ORDER BY ...)` key of an ordered-set
  /// aggregate, which sorts the collected values itself.
  pub within_group_dir: Option<SortDir>,
}

/// One window function invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowItem {
  /// Window function identity.
  pub func: WindowFunc,
  /// Argument expression, `None` for ranking functions.
  pub arg: Option<ExprId>,
  /// Optional offset expression for `LAG` / `LEAD` / `NTH_VALUE`.
  pub offset: Option<ExprId>,
  /// Optional fallback default expression for `LAG` / `LEAD`.
  pub default: Option<ExprId>,
  /// `FILTER (WHERE ...)` predicate of a window aggregate.
  pub filter: Option<ExprId>,
  /// Index into [`PlanRef::expr_ref_li`].
  pub partition_li: Range<u32>,
  /// Index into [`PlanRef::sort_key_li`].
  pub order_li: Range<u32>,
  /// Explicit frame, or `None` for the default frame.
  pub frame: Option<WindowFrame>,
}

/// Window function identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFunc {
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
  Ntile,
  /// `lag(expr [, offset])`.
  Lag,
  /// `lead(expr [, offset])`.
  Lead,
  /// `first_value(expr)`.
  FirstValue,
  /// `last_value(expr)`.
  LastValue,
  /// `nth_value(expr, n)`.
  NthValue,
  /// An aggregate evaluated over the window frame.
  Aggregate(AggFunc),
}

/// One window frame bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameBoundKind {
  /// `UNBOUNDED PRECEDING`.
  UnboundedPreceding,
  /// `n PRECEDING`.
  Preceding(Option<ExprId>),
  /// `CURRENT ROW`.
  CurrentRow,
  /// `n FOLLOWING`.
  Following(Option<ExprId>),
  /// `UNBOUNDED FOLLOWING`.
  UnboundedFollowing,
}

/// One resolved window frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowFrame {
  /// `ROWS`, `RANGE` or `GROUPS`.
  pub unit: anydb_sql_ir::FrameUnit,
  /// Frame start.
  pub start: FrameBoundKind,
  /// Frame end.
  pub end: Option<FrameBoundKind>,
  /// Frame exclusion.
  pub exclusion: anydb_sql_ir::FrameExclusion,
}
