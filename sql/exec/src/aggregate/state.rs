/// One accumulated datum together with its aggregate-local sort key.
type OrderedDatum = (OwnedDatum, Vec<OwnedDatum>);
/// One accumulated text item with its aggregate-local sort key and delimiter.
///
/// `string_agg` evaluates its delimiter per input row, so the separator before
/// an item belongs to that item instead of a single aggregate-wide value.
type OrderedText = (String, Vec<OwnedDatum>, Option<String>);
/// One accumulated `jsonb_object_agg` pair together with its sort key.
type OrderedPair = ((String, OwnedDatum), Vec<OwnedDatum>);

#[derive(Debug, Clone)]
pub(crate) enum AggState {
  Count(u64),
  Sum {
    /// Exact signed total of the integer inputs.
    int: i128,
    /// Lazy decimal total allocated only when a `numeric` or overflowing input appears.
    dec: Option<SumDecimal>,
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
  BitXor(Option<i128>),
  StringAgg {
    item_li: VecDeque<OrderedText>,
    heap_bytes: usize,
  },
  ArrayAgg {
    item_li: VecDeque<OrderedDatum>,
    heap_bytes: usize,
  },
  JsonbAgg {
    item_li: VecDeque<OrderedDatum>,
    heap_bytes: usize,
  },
  JsonbObjectAgg {
    pair_li: VecDeque<OrderedPair>,
    heap_bytes: usize,
  },
  Avg {
    /// Exact signed integer sum (for exact `AVG(bigint)` without `f64` 53-bit truncation).
    int: i128,
    /// Lazy decimal total for `numeric`/overflowing inputs.
    dec: Option<SumDecimal>,
    /// Floating total for `float4`/`float8` inputs.
    float: f64,
    /// Widest input so far.
    mode: SumMode,
    cnt: u64,
  },
  Var(PartialVar),
  Percentile {
    /// Direct-argument fraction in `[0, 1]`, or `None` when it is SQL `NULL`.
    fraction: Option<f64>,
    /// Non-null ordered values collected from the input.
    item_li: Vec<OwnedDatum>,
    heap_bytes: usize,
  },
}
impl AggState {
  /// Merges a commutative partial state produced by another core.
  pub(crate) fn merge_from(&mut self, other: Self) -> Result<()> {
    match (self, other) {
      (Self::Count(total), Self::Count(other)) => {
        *total = total.saturating_add(other);
        Ok(())
      }
      (
        Self::Sum {
          int,
          dec,
          float,
          mode,
          cnt,
        },
        other,
      )
      | (
        Self::Avg {
          int,
          dec,
          float,
          mode,
          cnt,
        },
        other,
      ) => merge_sum_parts(int, dec, float, mode, cnt, other),
      (Self::Min(current), Self::Min(other)) => {
        if let Some(other) = other
          && current
            .as_ref()
            .is_none_or(|current| cmp_datum(&other, current) == Ordering::Less)
        {
          *current = Some(other);
        }
        Ok(())
      }
      (Self::Max(current), Self::Max(other)) => {
        if let Some(other) = other
          && current
            .as_ref()
            .is_none_or(|current| cmp_datum(&other, current) == Ordering::Greater)
        {
          *current = Some(other);
        }
        Ok(())
      }
      (
        Self::BoolAnd {
          true_cnt,
          false_cnt,
        },
        Self::BoolAnd {
          true_cnt: other_true,
          false_cnt: other_false,
        },
      ) => {
        *true_cnt = true_cnt.saturating_add(other_true);
        *false_cnt = false_cnt.saturating_add(other_false);
        Ok(())
      }
      (
        Self::BoolOr {
          true_cnt,
          false_cnt,
        },
        Self::BoolOr {
          true_cnt: other_true,
          false_cnt: other_false,
        },
      ) => {
        *true_cnt = true_cnt.saturating_add(other_true);
        *false_cnt = false_cnt.saturating_add(other_false);
        Ok(())
      }
      (Self::BitAnd(current), Self::BitAnd(other)) => {
        *current = match (*current, other) {
          (Some(left), Some(right)) => Some(left & right),
          (left, right) => left.or(right),
        };
        Ok(())
      }
      (Self::BitOr(current), Self::BitOr(other)) => {
        *current = match (*current, other) {
          (Some(left), Some(right)) => Some(left | right),
          (left, right) => left.or(right),
        };
        Ok(())
      }
      (Self::BitXor(current), Self::BitXor(other)) => {
        *current = match (*current, other) {
          (Some(left), Some(right)) => Some(left ^ right),
          (left, right) => left.or(right),
        };
        Ok(())
      }
      (Self::Var(partial), Self::Var(other)) => {
        partial.merge(other);
        Ok(())
      }
      _ => Err(Error::Invalid("non-mergeable aggregate state")),
    }
  }

  pub(crate) fn new(func: AggFunc) -> Self {
    match func {
      AggFunc::Count => Self::Count(0),
      AggFunc::Sum => Self::Sum {
        int: 0,
        dec: None,
        float: 0.0,
        mode: SumMode::Int,
        cnt: 0,
      },
      AggFunc::Avg => Self::Avg {
        int: 0,
        dec: None,
        float: 0.0,
        mode: SumMode::Int,
        cnt: 0,
      },
      AggFunc::VarPop | AggFunc::VarSamp => Self::Var(PartialVar::default()),
      AggFunc::Min => Self::Min(None),
      AggFunc::Max => Self::Max(None),
      AggFunc::BoolAnd | AggFunc::Every => Self::BoolAnd {
        true_cnt: 0,
        false_cnt: 0,
      },
      AggFunc::BoolOr => Self::BoolOr {
        true_cnt: 0,
        false_cnt: 0,
      },
      AggFunc::BitAnd => Self::BitAnd(None),
      AggFunc::BitOr => Self::BitOr(None),
      AggFunc::BitXor => Self::BitXor(None),
      AggFunc::StringAgg => Self::StringAgg {
        item_li: VecDeque::new(),
        heap_bytes: 0,
      },
      AggFunc::ArrayAgg => Self::ArrayAgg {
        item_li: VecDeque::new(),
        heap_bytes: 0,
      },
      AggFunc::JsonbAgg | AggFunc::JsonAgg => Self::JsonbAgg {
        item_li: VecDeque::new(),
        heap_bytes: 0,
      },
      AggFunc::JsonbObjectAgg | AggFunc::JsonObjectAgg => Self::JsonbObjectAgg {
        pair_li: VecDeque::new(),
        heap_bytes: 0,
      },
      AggFunc::PercentileCont | AggFunc::PercentileDisc => Self::Percentile {
        fraction: None,
        item_li: Vec::new(),
        heap_bytes: 0,
      },
    }
  }

  /// Whether one contribution can be withdrawn from the running state.
  ///
  /// A sliding window uses this to keep one aggregate instance per frame
  /// boundary; `min`/`max` need a monotonic deque instead.
  pub(crate) const fn is_removable(&self) -> bool {
    match self {
      // Floating subtraction suffers catastrophic cancellation and `Inf - Inf`
      // permanently poisons the state, so sliding frames rescan those modes.
      Self::Sum {
        mode: SumMode::Float,
        ..
      }
      | Self::Avg {
        mode: SumMode::Float,
        ..
      }
      | Self::Var(_) => false,
      Self::Avg { .. }
      | Self::Count(_)
      | Self::Sum { .. }
      | Self::BoolAnd { .. }
      | Self::BoolOr { .. }
      | Self::StringAgg { .. }
      | Self::ArrayAgg { .. }
      | Self::JsonbAgg { .. } => true,
      _ => false,
    }
  }

  pub(crate) fn feed(&mut self, value: Option<&OwnedDatum>) -> Result<()> {
    self.feed_ordered(value, &[])
  }

  /// Counts one borrowed non-null contribution.
  pub(crate) fn feed_count_borrowed(&mut self, is_null: bool) {
    if !is_null && let Self::Count(count) = self {
      *count = count.saturating_add(1);
    }
  }

  /// Feeds one contribution together with the aggregate-local sort key.
  pub(crate) fn feed_ordered(
    &mut self,
    value: Option<&OwnedDatum>,
    key_li: &[OwnedDatum],
  ) -> Result<()> {
    match self {
      Self::Count(count) => {
        // `None` is `count(*)`; `Some(Null)` is `count(col)` over a `NULL`.
        if value.is_none_or(|value| !value.is_null()) {
          *count = count.saturating_add(1);
        }
      }
      Self::Sum {
        int,
        dec,
        float,
        mode,
        cnt,
      }
      | Self::Avg {
        int,
        dec,
        float,
        mode,
        cnt,
      } => {
        if let Some(value) = non_null(value) {
          sum_feed(int, dec, float, mode, value)?;
          *cnt = cnt.saturating_add(1);
        }
      }
      Self::Var(partial) => {
        if let Some(value) = non_null(value) {
          partial.push(to_f64(value)?);
        }
      }
      Self::Min(current) => {
        if let Some(value) = non_null(value)
          && current
            .as_ref()
            .is_none_or(|current| cmp_datum(value, current) == Ordering::Less)
        {
          *current = Some(value.clone());
        }
      }
      Self::Max(current) => {
        if let Some(value) = non_null(value)
          && current
            .as_ref()
            .is_none_or(|current| cmp_datum(value, current) == Ordering::Greater)
        {
          *current = Some(value.clone());
        }
      }
      Self::BoolAnd {
        true_cnt,
        false_cnt,
      } => {
        if let Some(value) = non_null(value)
          && let Some(flag) = as_bool(value)
        {
          if flag {
            *true_cnt = true_cnt.saturating_add(1);
          } else {
            *false_cnt = false_cnt.saturating_add(1);
          }
        }
      }
      Self::BoolOr {
        true_cnt,
        false_cnt,
      } => {
        if let Some(value) = non_null(value)
          && let Some(flag) = as_bool(value)
        {
          if flag {
            *true_cnt = true_cnt.saturating_add(1);
          } else {
            *false_cnt = false_cnt.saturating_add(1);
          }
        }
      }
      Self::BitAnd(current) => {
        if let Some(value) = non_null(value) {
          let raw = int_of(value).ok_or(Error::Invalid("bit_and expects an integer argument"))?;
          *current = Some(current.map_or(raw, |current| current & raw));
        }
      }
      Self::BitOr(current) => {
        if let Some(value) = non_null(value) {
          let raw = int_of(value).ok_or(Error::Invalid("bit_or expects an integer argument"))?;
          *current = Some(current.map_or(raw, |current| current | raw));
        }
      }
      Self::BitXor(current) => {
        if let Some(value) = non_null(value) {
          let raw = int_of(value).ok_or(Error::Invalid("bit_xor expects an integer argument"))?;
          *current = Some(current.map_or(raw, |current| current ^ raw));
        }
      }
      Self::StringAgg { .. } => {
        return Err(Error::Invalid("string_agg requires a delimiter argument"));
      }
      Self::ArrayAgg {
        item_li,
        heap_bytes,
      } => {
        // `array_agg` keeps SQL `NULL` elements.
        if let Some(value) = value {
          let item = (value.clone(), key_li.to_vec());
          *heap_bytes = heap_bytes.saturating_add(ordered_datum_byte(&item));
          item_li.push_back(item);
        }
      }
      Self::JsonbAgg {
        item_li,
        heap_bytes,
      } => {
        // `jsonb_agg` renders SQL `NULL` as JSON `null`.
        if let Some(value) = value {
          let item = (value.clone(), key_li.to_vec());
          *heap_bytes = heap_bytes.saturating_add(ordered_datum_byte(&item));
          item_li.push_back(item);
        }
      }
      Self::JsonbObjectAgg { .. } | Self::Percentile { .. } => {}
    }
    Ok(())
  }

  /// Feeds one ordered-set percentile input and its direct fraction argument.
  ///
  /// A `NULL` fraction selects a `NULL` result instead of failing the type
  /// conversion; a non-null fraction must be within `[0, 1]` and not `NaN`.
  pub(crate) fn feed_percentile(
    &mut self,
    value: Option<&OwnedDatum>,
    fraction: Option<f64>,
  ) -> Result<()> {
    if let Some(fraction) = fraction
      && !(0.0..=1.0).contains(&fraction)
    {
      return Err(Error::Invalid("percentile value is not between 0 and 1"));
    }
    if let Self::Percentile {
      fraction: current,
      item_li,
      heap_bytes,
    } = self
    {
      *current = fraction;
      if let Some(value) = non_null(value) {
        *heap_bytes = heap_bytes.saturating_add(percentile_item_byte(value));
        item_li.push(value.clone());
      }
    }
    Ok(())
  }

  /// Whether a percentile group holds neither a recorded fraction nor a
  /// collected value, which happens when `FILTER` removed every input row.
  pub(crate) fn percentile_sample_absent(&self) -> bool {
    matches!(
      self,
      Self::Percentile {
        fraction: None,
        item_li,
        ..
      } if item_li.is_empty()
    )
  }

  /// Records the direct fraction of an empty ordered-set percentile group.
  ///
  /// The fraction is a group-level constant, so an input with no rows still
  /// validates it instead of silently returning `NULL`.
  pub(crate) fn set_percentile_fraction(&mut self, fraction: Option<f64>) -> Result<()> {
    if let Some(fraction) = fraction
      && !(0.0..=1.0).contains(&fraction)
    {
      return Err(Error::Invalid("percentile value is not between 0 and 1"));
    }
    if let Self::Percentile {
      fraction: current, ..
    } = self
    {
      *current = fraction;
    }
    Ok(())
  }

  /// Feeds one `string_agg` item with the delimiter evaluated on its row.
  ///
  /// A `None` delimiter appends no separator, matching PostgreSQL's handling
  /// of a per-row `NULL` separator.
  pub(crate) fn feed_string(
    &mut self,
    value: Option<&OwnedDatum>,
    key_li: &[OwnedDatum],
    delim: Option<String>,
  ) {
    if let Self::StringAgg {
      item_li,
      heap_bytes,
    } = self
      && let Some(value) = non_null(value)
    {
      let item = (datum_text(value), key_li.to_vec(), delim);
      *heap_bytes = heap_bytes.saturating_add(ordered_text_byte(&item));
      item_li.push_back(item);
    }
  }

  /// Feeds one `(key, value)` pair into `jsonb_object_agg`.
  pub(crate) fn feed_pair(&mut self, key: String, value: OwnedDatum) {
    self.feed_pair_ordered(key, value, &[]);
  }

  /// Feeds one `(key, value)` pair together with the aggregate-local sort key.
  pub(crate) fn feed_pair_ordered(
    &mut self,
    key: String,
    value: OwnedDatum,
    key_li: &[OwnedDatum],
  ) {
    if let Self::JsonbObjectAgg {
      pair_li,
      heap_bytes,
    } = self
    {
      let pair = ((key, value), key_li.to_vec());
      *heap_bytes = heap_bytes.saturating_add(ordered_pair_byte(&pair));
      pair_li.push_back(pair);
    }
  }

  /// Withdraws one previously fed contribution from a sliding frame.
  pub(crate) fn unfeed(&mut self, value: Option<&OwnedDatum>) -> Result<()> {
    match self {
      Self::Count(count) => {
        if value.is_none_or(|value| !value.is_null()) {
          *count = count.saturating_sub(1);
        }
      }
      Self::Sum {
        int,
        dec,
        float,
        mode,
        cnt,
      }
      | Self::Avg {
        int,
        dec,
        float,
        mode,
        cnt,
      } => {
        if let Some(value) = non_null(value) {
          if *mode == SumMode::Float {
            *float -= to_f64(value)?;
          } else if *mode == SumMode::Numeric {
            let cur = dec
              .take()
              .map_or_else(|| BigDecimal::from(*int), |d| d.to_big_decimal());
            *dec = Some(SumDecimal::from_big(cur - numeric_of(value)?));
          } else if let Some(raw) = int_of(value) {
            // Mirroring `sum_feed`, an integer underflow switches the total
            // to the exact decimal domain instead of saturating.
            match int.checked_sub(raw) {
              Some(total) => *int = total,
              None => {
                *dec = Some(SumDecimal::from_big(
                  BigDecimal::from(*int) - BigDecimal::from(raw),
                ));
                *mode = SumMode::Numeric;
              }
            }
          } else {
            *dec = Some(SumDecimal::from_big(
              BigDecimal::from(*int) - numeric_of(value)?,
            ));
            *mode = SumMode::Numeric;
          }
          *cnt = cnt.saturating_sub(1);
        }
      }
      Self::Var(partial) => {
        if let Some(value) = non_null(value) {
          partial.withdraw(to_f64(value)?);
        }
      }
      Self::BoolAnd {
        true_cnt,
        false_cnt,
      }
      | Self::BoolOr {
        true_cnt,
        false_cnt,
      } => {
        if let Some(value) = non_null(value)
          && let Some(flag) = as_bool(value)
        {
          if flag {
            *true_cnt = true_cnt.saturating_sub(1);
          } else {
            *false_cnt = false_cnt.saturating_sub(1);
          }
        }
      }
      // Bitwise aggregates cannot withdraw one contribution; a sliding frame
      // rescans them instead of calling this path.
      Self::BitAnd(_) | Self::BitOr(_) | Self::BitXor(_) => {}
      Self::StringAgg {
        item_li,
        heap_bytes,
      } => {
        if non_null(value).is_some()
          && let Some(removed) = item_li.pop_front()
        {
          *heap_bytes = heap_bytes.saturating_sub(ordered_text_byte(&removed));
        }
      }
      Self::ArrayAgg {
        item_li,
        heap_bytes,
      } => {
        if value.is_some()
          && let Some(removed) = item_li.pop_front()
        {
          *heap_bytes = heap_bytes.saturating_sub(ordered_datum_byte(&removed));
        }
      }
      Self::JsonbAgg {
        item_li,
        heap_bytes,
      } => {
        if value.is_some()
          && let Some(removed) = item_li.pop_front()
        {
          *heap_bytes = heap_bytes.saturating_sub(ordered_datum_byte(&removed));
        }
      }
      Self::JsonbObjectAgg {
        pair_li,
        heap_bytes,
      } => {
        if non_null(value).is_some()
          && let Some(removed) = pair_li.pop_front()
        {
          *heap_bytes = heap_bytes.saturating_sub(ordered_pair_byte(&removed));
        }
      }
      Self::Min(_) | Self::Max(_) | Self::Percentile { .. } => {}
    }
    Ok(())
  }

  /// Merges one pushed-down partial `sum` value.
  pub(crate) fn merge_partial_sum(&mut self, value: &OwnedDatum) -> Result<()> {
    if let Self::Sum {
      int,
      dec,
      float,
      mode,
      cnt,
    } = self
      && !value.is_null()
    {
      sum_feed(int, dec, float, mode, value)?;
      *cnt = cnt.saturating_add(1);
    }
    Ok(())
  }

  /// Merges one pushed-down partial `min`/`max` value.
  pub(crate) fn merge_partial_extreme(&mut self, value: &OwnedDatum, min: bool) {
    if value.is_null() {
      return;
    }
    let current = match self {
      Self::Min(current) | Self::Max(current) => current,
      _ => return,
    };
    let replace = current.as_ref().is_none_or(|current| {
      let order = cmp_datum(value, current);
      if min {
        order == Ordering::Less
      } else {
        order == Ordering::Greater
      }
    });
    if replace {
      *current = Some(value.clone());
    }
  }

  /// Merges one pushed-down partial `bit_and`/`bit_or` value.
  pub(crate) fn merge_partial_bit(&mut self, value: &OwnedDatum, func: AggFunc) -> Result<()> {
    if value.is_null() {
      return Ok(());
    }
    let raw = int_of(value).ok_or(Error::Invalid("bit aggregate expects an integer argument"))?;
    match (func, self) {
      (AggFunc::BitAnd, Self::BitAnd(current)) => {
        *current = Some(current.map_or(raw, |current| current & raw));
      }
      (AggFunc::BitOr, Self::BitOr(current)) => {
        *current = Some(current.map_or(raw, |current| current | raw));
      }
      (AggFunc::BitXor, Self::BitXor(current)) => {
        *current = Some(current.map_or(raw, |current| current ^ raw));
      }
      _ => {}
    }
    Ok(())
  }

  /// Merges one pushed-down partial `avg` state.
  ///
  /// The partial sum keeps the exact integer or decimal value instead of
  /// being widened through `f64`, so `avg` over `numeric` and `bigint` stays
  /// exact after the merge.
  pub(crate) fn merge_partial_avg(&mut self, count: u64, sum: &OwnedDatum) -> Result<()> {
    if count == 0 {
      return Ok(());
    }
    if let Self::Avg {
      int,
      dec,
      float,
      mode,
      cnt,
    } = self
    {
      if !sum.is_null() {
        sum_feed(int, dec, float, mode, sum)?;
      }
      *cnt = cnt.saturating_add(count);
    }
    Ok(())
  }

  /// Merges one pushed-down partial `var_pop`/`var_samp` state.
  pub(crate) fn merge_var(&mut self, other: PartialVar) {
    if let Self::Var(partial) = self {
      partial.merge(other);
    }
  }
}
