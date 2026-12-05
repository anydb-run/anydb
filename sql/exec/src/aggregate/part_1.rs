/// Columns carrying one pushed-down partial aggregate state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartialStateCol {
  /// `COUNT` column.
  pub count: usize,
  /// `SUM` column.
  pub sum: usize,
  /// Running `VARIANCE` column, required by `var_pop`/`var_samp`.
  pub variance: Option<usize>,
}

/// One aggregate-local `ORDER BY` key.
#[derive(Clone, Debug)]
pub struct AggOrderKey {
  /// Key expression evaluated against each input row.
  pub expr: ScalarExpr,
  /// Sort direction.
  pub dir: SortDir,
  /// Null placement, already resolved from the dialect default.
  pub null_order: NullOrder,
}

/// One aggregate invocation.
#[derive(Clone, Debug)]
pub struct AggSpec {
  /// Aggregate identity.
  pub func: AggFunc,
  /// Argument column, `None` for `count(*)`.
  pub arg: Option<ScalarExpr>,
  /// Separator of `string_agg` or value expression of `jsonb_object_agg`.
  pub delim: Option<ScalarExpr>,
  /// Aggregate-local `ORDER BY` keys, applied to order-sensitive aggregates.
  pub order_li: Vec<AggOrderKey>,
  /// Whether `DISTINCT` was present.
  pub distinct: bool,
  /// `FILTER (WHERE ...)`.
  pub filter: Option<Predicate>,
  /// Pushed-down partial state, when TiKV already aggregated the input.
  pub partial: Option<PartialStateCol>,
}

impl AggSpec {
  /// Builds a simple aggregate.
  pub const fn new(func: AggFunc, arg: Option<ScalarExpr>) -> Self {
    Self {
      func,
      arg,
      delim: None,
      order_li: Vec::new(),
      distinct: false,
      filter: None,
      partial: None,
    }
  }

  /// Builds a `count(*)` aggregate.
  pub const fn count_star() -> Self {
    Self::new(AggFunc::Count, None)
  }

  /// Merges a pushed-down partial state instead of raw input values.
  pub const fn with_partial_state(mut self, partial: PartialStateCol) -> Self {
    self.partial = Some(partial);
    self
  }
}

/// Partial `avg` state pushed down by TiKV.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PartialAvg {
  /// Input row count.
  pub count: u64,
  /// Sum of the inputs.
  pub sum: f64,
}

impl PartialAvg {
  /// Final SQL value: `NULL` for an empty input.
  pub fn finalize(self) -> Option<f64> {
    if self.count == 0 {
      None
    } else {
      Some(self.sum / self.count as f64)
    }
  }

  /// Merges another partial state.
  pub fn merge(&mut self, other: Self) {
    self.count = self.count.saturating_add(other.count);
    self.sum += other.sum;
  }
}

/// Partial variance state following the sum/sum-of-squares formulation.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PartialVar {
  /// Input row count.
  pub count: u64,
  /// Sum of the inputs.
  pub sum: f64,
  /// Sum of squared inputs.
  pub sum_sq: f64,
}

impl PartialVar {
  /// `VAR_SAMP`, returning `NULL` when fewer than two rows contributed.
  pub fn var_samp(self) -> Option<f64> {
    if self.count <= 1 {
      return None;
    }
    let n = self.count as f64;
    let numerator = self.sum_sq - self.sum * self.sum / n;
    Some((numerator / (n - 1.0)).max(0.0))
  }

  /// `VAR_POP`, returning `NULL` for an empty input.
  pub fn var_pop(self) -> Option<f64> {
    if self.count == 0 {
      return None;
    }
    let n = self.count as f64;
    let numerator = self.sum_sq - self.sum * self.sum / n;
    Some((numerator / n).max(0.0))
  }

  /// Rebuilds the state from a pushed-down `(count, sum, variance)` triple.
  ///
  /// `variance` is the running `var_samp` for `VarSamp` and `var_pop` for
  /// `VarPop`, so the second moment is recovered exactly.
  pub fn from_variance(count: u64, sum: f64, variance: f64, sample: bool) -> Self {
    if count == 0 {
      return Self::default();
    }
    let n = count as f64;
    let correction = sum * sum / n;
    let sum_sq = if sample && count > 1 {
      variance * (n - 1.0) + correction
    } else {
      variance * n + correction
    };
    Self { count, sum, sum_sq }
  }

  /// Merges another partial state.
  pub fn merge(&mut self, other: Self) {
    self.count = self.count.saturating_add(other.count);
    self.sum += other.sum;
    self.sum_sq += other.sum_sq;
  }
}

/// Widest input a running `SUM` has seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SumMode {
  /// Only integer inputs so far; the exact total fits in `i128`.
  Int,
  /// A `numeric` input was seen; the total is kept in decimal.
  Numeric,
  /// A floating input was seen; the total is kept in `f64`.
  Float,
}

/// One accumulated datum together with its aggregate-local sort key.
type OrderedDatum = (OwnedDatum, Vec<OwnedDatum>);
/// One accumulated text item together with its aggregate-local sort key.
type OrderedText = (String, Vec<OwnedDatum>);
/// One accumulated `jsonb_object_agg` pair together with its sort key.
type OrderedPair = ((String, OwnedDatum), Vec<OwnedDatum>);

#[derive(Debug, Clone)]
pub(crate) enum AggState {
  Count(u64),
  Sum {
    /// Exact signed total of the integer inputs.
    int: i128,
    /// Lazy decimal total allocated only when a `numeric` or overflowing input appears.
    dec: Option<BigDecimal>,
    /// Floating total.
    float: f64,
    /// Widest input so far.
    mode: SumMode,
    cnt: u64,
  },
  Min(Option<OwnedDatum>),
  Max(Option<OwnedDatum>),
  BoolAnd {
    true_cnt: u64,
    false_cnt: u64,
  },
  BoolOr {
    true_cnt: u64,
    false_cnt: u64,
  },
  BitAnd(Option<i128>),
  BitOr(Option<i128>),
  StringAgg {
    item_li: VecDeque<OrderedText>,
    delim: Option<String>,
  },
  ArrayAgg {
    item_li: VecDeque<OrderedDatum>,
  },
  JsonbAgg {
    item_li: VecDeque<OrderedDatum>,
  },
  JsonbObjectAgg {
    pair_li: VecDeque<OrderedPair>,
  },
  Avg {
    /// Exact signed integer sum (for exact `AVG(bigint)` without `f64` 53-bit truncation).
    int: i128,
    /// Lazy decimal total for `numeric`/overflowing inputs.
    dec: Option<BigDecimal>,
    /// Floating total for `float4`/`float8` or merged partial states.
    float: f64,
    /// Widest input so far.
    mode: SumMode,
    cnt: u64,
  },
  Var(PartialVar),
}
