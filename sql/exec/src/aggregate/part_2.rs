impl AggState {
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
      AggFunc::StringAgg => Self::StringAgg {
        item_li: VecDeque::new(),
        delim: None,
      },
      AggFunc::ArrayAgg => Self::ArrayAgg {
        item_li: VecDeque::new(),
      },
      AggFunc::JsonbAgg => Self::JsonbAgg {
        item_li: VecDeque::new(),
      },
      AggFunc::JsonbObjectAgg => Self::JsonbObjectAgg {
        pair_li: VecDeque::new(),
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
          let number = to_f64(value)?;
          partial.sum += number;
          partial.sum_sq += number * number;
          partial.count = partial.count.saturating_add(1);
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
      Self::StringAgg { item_li, .. } => {
        if let Some(value) = non_null(value) {
          item_li.push_back((datum_text(value), key_li.to_vec()));
        }
      }
      Self::ArrayAgg { item_li } => {
        // `array_agg` keeps SQL `NULL` elements.
        if let Some(value) = value {
          item_li.push_back((value.clone(), key_li.to_vec()));
        }
      }
      Self::JsonbAgg { item_li } => {
        // `jsonb_agg` renders SQL `NULL` as JSON `null`.
        if let Some(value) = value {
          item_li.push_back((value.clone(), key_li.to_vec()));
        }
      }
      Self::JsonbObjectAgg { .. } => {}
    }
    Ok(())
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
    if let Self::JsonbObjectAgg { pair_li } = self {
      pair_li.push_back(((key, value), key_li.to_vec()));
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
            let cur = dec.take().unwrap_or_else(|| BigDecimal::from(*int));
            *dec = Some(cur - numeric_of(value)?);
          } else if let Some(raw) = int_of(value) {
            // Mirroring `sum_feed`, an integer underflow switches the total
            // to the exact decimal domain instead of saturating.
            match int.checked_sub(raw) {
              Some(total) => *int = total,
              None => {
                *dec = Some(BigDecimal::from(*int) - BigDecimal::from(raw));
                *mode = SumMode::Numeric;
              }
            }
          } else {
            *dec = Some(BigDecimal::from(*int) - numeric_of(value)?);
            *mode = SumMode::Numeric;
          }
          *cnt = cnt.saturating_sub(1);
        }
      }
      Self::Var(partial) => {
        if let Some(value) = non_null(value) {
          let number = to_f64(value)?;
          partial.sum -= number;
          partial.sum_sq -= number * number;
          partial.count = partial.count.saturating_sub(1);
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
      Self::BitAnd(_) | Self::BitOr(_) => {}
      Self::StringAgg { item_li, .. } => {
        if non_null(value).is_some() {
          item_li.pop_front();
        }
      }
      Self::ArrayAgg { item_li } => {
        if value.is_some() {
          item_li.pop_front();
        }
      }
      Self::JsonbAgg { item_li } => {
        if value.is_some() {
          item_li.pop_front();
        }
      }
      Self::JsonbObjectAgg { pair_li } => {
        if non_null(value).is_some() {
          pair_li.pop_front();
        }
      }
      Self::Min(_) | Self::Max(_) => {}
    }
    Ok(())
  }

  /// Merges one pushed-down partial `avg` state.
  pub(crate) fn merge_avg(&mut self, other: PartialAvg) {
    if other.count == 0 {
      return;
    }
    if let Self::Avg {
      int,
      dec,
      float,
      mode,
      cnt,
    } = self
    {
      if *mode != SumMode::Float {
        *float = sum_f64(*int, dec.as_ref(), *float, *mode);
        *mode = SumMode::Float;
      }
      *float += other.sum;
      *cnt = cnt.saturating_add(other.count);
    }
  }

  /// Merges one pushed-down partial `var_pop`/`var_samp` state.
  pub(crate) fn merge_var(&mut self, other: PartialVar) {
    if let Self::Var(partial) = self {
      partial.merge(other);
    }
  }

  /// Finalizes an aggregate against its declared output type.
  ///
  /// `SUM` keeps an exact integer or decimal total and only narrows to the
  /// declared column type, so `int8` sums never lose precision through `f64`.
  pub(crate) fn finalize_typed(
    &self,
    func: AggFunc,
    ty: SqlType,
    order_li: &[AggOrderKey],
  ) -> Result<OwnedDatum> {
    if matches!(func, AggFunc::BitAnd | AggFunc::BitOr) {
      let value = match self {
        Self::BitAnd(value) | Self::BitOr(value) => *value,
        _ => None,
      };
      return Ok(value.map_or(OwnedDatum::Null, |value| bit_datum(value, ty)));
    }
    if func == AggFunc::Sum
      && let Self::Sum {
        int,
        dec,
        float,
        mode,
        cnt,
      } = self
    {
      if *cnt == 0 {
        return Ok(OwnedDatum::Null);
      }
      return Ok(match mode {
        SumMode::Float => match ty {
          SqlType::Float4 => OwnedDatum::Float4(*float as f32),
          _ => OwnedDatum::Float8(*float),
        },
        SumMode::Numeric => {
          let total = dec.as_ref();
          match ty {
            SqlType::Float4 => OwnedDatum::Float4(
              total
                .and_then(|d| d.to_string().parse().ok())
                .unwrap_or(0.0),
            ),
            SqlType::Float8 => OwnedDatum::Float8(
              total
                .and_then(|d| d.to_string().parse().ok())
                .unwrap_or(0.0),
            ),
            _ => OwnedDatum::Numeric(
              total.map_or_else(|| SqlDecimal::from(0), |d| SqlDecimal::finite(d.clone())),
            ),
          }
        }
        SumMode::Int => match ty {
          // PostgreSQL widens every integer `SUM` below `int8` to `int8`.
          SqlType::Int2
          | SqlType::Int4
          | SqlType::Int8
          | SqlType::Uint1
          | SqlType::Uint2
          | SqlType::Uint4 => OwnedDatum::Int8(
            i64::try_from(*int).map_err(|_| Error::Invalid("bigint out of range"))?,
          ),
          SqlType::Float4 => OwnedDatum::Float4(*int as f32),
          SqlType::Float8 => OwnedDatum::Float8(*int as f64),
          // `sum(int8)`, `sum(uint8)`, `sum(int128)` and `sum(uint128)`
          // return `numeric`, which holds the exact total.
          _ => OwnedDatum::Numeric(SqlDecimal::from(*int)),
        },
      });
    }
    if func == AggFunc::ArrayAgg
      && ty == SqlType::AnyArray
      && let Self::ArrayAgg { item_li } = self
    {
      if item_li.is_empty() {
        return Ok(OwnedDatum::Null);
      }
      let ordered_item_li = ordered_ref_li(item_li, order_li);
      let slice: Vec<OwnedDatum> = ordered_item_li
        .iter()
        .map(|(value, _)| (*value).clone())
        .collect();
      let elem_ty = slice
        .iter()
        .find_map(OwnedDatum::sql_type)
        .unwrap_or(SqlType::Text);
      return Ok(OwnedDatum::Array(SqlArray::from_owned_slice(
        elem_ty, &slice,
      )?));
    }
    if ty == SqlType::Numeric {
      match (func, self) {
        (
          AggFunc::Avg,
          Self::Avg {
            int,
            dec,
            float,
            mode,
            cnt,
          },
        ) => {
          if *cnt == 0 {
            return Ok(OwnedDatum::Null);
          }
          return Ok(match mode {
            SumMode::Int => {
              let den_i128 = i128::from(*cnt);
              if *int % den_i128 == 0 {
                let exact = BigDecimal::from(*int / den_i128).with_scale(16);
                OwnedDatum::Numeric(SqlDecimal::finite(exact))
              } else {
                let num = SqlDecimal::from(*int);
                let den = SqlDecimal::from(den_i128);
                // PostgreSQL reports `avg(int)` with a scale of 16.
                let exact = num.div_ref(&den).map_or_else(
                  || {
                    let d = BigDecimal::from(*int) / BigDecimal::from(*cnt);
                    SqlDecimal::finite(d.with_scale_round(16, RoundingMode::HalfUp))
                  },
                  |value| value.round(16),
                );
                OwnedDatum::Numeric(exact)
              }
            }
            SumMode::Numeric => {
              let total = dec.clone().unwrap_or_else(|| BigDecimal::from(*int));
              let avg = (total / BigDecimal::from(*cnt)).with_scale_round(16, RoundingMode::HalfUp);
              OwnedDatum::Numeric(SqlDecimal::finite(avg))
            }
            SumMode::Float => numeric_from_f64(*float / (*cnt as f64)),
          });
        }
        (AggFunc::VarPop, Self::Var(partial)) => {
          return Ok(partial.var_pop().map_or(OwnedDatum::Null, numeric_from_f64));
        }
        (AggFunc::VarSamp, Self::Var(partial)) => {
          return Ok(
            partial
              .var_samp()
              .map_or(OwnedDatum::Null, numeric_from_f64),
          );
        }
        _ => {}
      }
    }
    self.finalize(func, order_li)
  }

  pub(crate) fn finalize(&self, func: AggFunc, order_li: &[AggOrderKey]) -> Result<OwnedDatum> {
    Ok(match self {
      Self::Count(count) => OwnedDatum::Int8(i64::try_from(*count).unwrap_or(i64::MAX)),
      Self::Sum {
        int,
        dec,
        float,
        mode,
        cnt,
      } => {
        if *cnt == 0 {
          OwnedDatum::Null
        } else {
          OwnedDatum::Float8(sum_f64(*int, dec.as_ref(), *float, *mode))
        }
      }
      Self::Min(value) | Self::Max(value) => value.clone().unwrap_or(OwnedDatum::Null),
      Self::BoolAnd {
        true_cnt,
        false_cnt,
      } => {
        if true_cnt.saturating_add(*false_cnt) == 0 {
          OwnedDatum::Null
        } else {
          OwnedDatum::Bool(*false_cnt == 0)
        }
      }
      Self::BoolOr {
        true_cnt,
        false_cnt,
      } => {
        if true_cnt.saturating_add(*false_cnt) == 0 {
          OwnedDatum::Null
        } else {
          OwnedDatum::Bool(*true_cnt > 0)
        }
      }
      Self::BitAnd(value) | Self::BitOr(value) => value.map_or(OwnedDatum::Null, |value| {
        OwnedDatum::Int8(i64::try_from(value).unwrap_or(i64::MAX))
      }),
      Self::StringAgg { item_li, delim } => {
        if item_li.is_empty() {
          OwnedDatum::Null
        } else {
          let sep = delim.as_deref().unwrap_or(",");
          let ordered_li = ordered_ref_li(item_li, order_li);
          let mut out = String::new();
          for (index, item) in ordered_li.iter().enumerate() {
            if index != 0 {
              out.push_str(sep);
            }
            out.push_str(item.0.as_str());
          }
          OwnedDatum::Text(out.into())
        }
      }
      Self::ArrayAgg { item_li } => {
        if item_li.is_empty() {
          OwnedDatum::Null
        } else {
          let value_li: Vec<OwnedDatum> = ordered_ref_li(item_li, order_li)
            .iter()
            .map(|item| item.0.clone())
            .collect();
          OwnedDatum::Text(array_text(&value_li).into())
        }
      }
      Self::Avg {
        int,
        dec,
        float,
        mode,
        cnt,
      } => {
        if *cnt == 0 {
          OwnedDatum::Null
        } else {
          OwnedDatum::Float8(sum_f64(*int, dec.as_ref(), *float, *mode) / (*cnt as f64))
        }
      }
      Self::Var(partial) => match func {
        AggFunc::VarPop => partial
          .var_pop()
          .map_or(OwnedDatum::Null, OwnedDatum::Float8),
        _ => partial
          .var_samp()
          .map_or(OwnedDatum::Null, OwnedDatum::Float8),
      },
      Self::JsonbAgg { item_li } => {
        if item_li.is_empty() {
          OwnedDatum::Null
        } else {
          let value_li: Vec<Datum<'_>> = ordered_ref_li(item_li, order_li)
            .iter()
            .map(|item| item.0.as_datum())
            .collect();
          let doc = jsonb_build_array(&value_li)
            .map_err(|_| Error::Invalid("jsonb_agg could not build a JSON array"))?;
          OwnedDatum::Jsonb(doc.into_bytes())
        }
      }
      Self::JsonbObjectAgg { pair_li } => {
        if pair_li.is_empty() {
          OwnedDatum::Null
        } else {
          let value_li: Vec<(&str, Datum<'_>)> = ordered_ref_li(pair_li, order_li)
            .iter()
            .map(|item| (item.0.0.as_str(), item.0.1.as_datum()))
            .collect();
          let doc = jsonb_build_object(&value_li)
            .map_err(|_| Error::Invalid("jsonb_object_agg could not build a JSON object"))?;
          OwnedDatum::Jsonb(doc.into_bytes())
        }
      }
    })
  }
}

/// Returns accumulated items in aggregate-local `ORDER BY` order.
fn ordered_ref_li<'a, T>(
  item_li: &'a VecDeque<(T, Vec<OwnedDatum>)>,
  order_li: &[AggOrderKey],
) -> Vec<&'a (T, Vec<OwnedDatum>)> {
  let mut ref_li: Vec<&(T, Vec<OwnedDatum>)> = item_li.iter().collect();
  if !order_li.is_empty() {
    ref_li.sort_by(|left, right| cmp_order_key_li(&left.1, &right.1, order_li));
  }
  ref_li
}

/// Orders two stored sort keys, honoring direction and null placement.
fn cmp_order_key_li(
  left: &[OwnedDatum],
  right: &[OwnedDatum],
  order_li: &[AggOrderKey],
) -> Ordering {
  for (index, key) in order_li.iter().enumerate() {
    let left_value = left.get(index).unwrap_or(&OwnedDatum::Null);
    let right_value = right.get(index).unwrap_or(&OwnedDatum::Null);
    let order = match (left_value.is_null(), right_value.is_null()) {
      (true, true) => Ordering::Equal,
      (true, false) => null_placement(key),
      (false, true) => null_placement(key).reverse(),
      (false, false) => {
        let order = cmp_datum(left_value, right_value);
        if key.dir == SortDir::Desc {
          order.reverse()
        } else {
          order
        }
      }
    };
    if order != Ordering::Equal {
      return order;
    }
  }
  Ordering::Equal
}

/// Position of a `NULL` relative to a non-null value.
const fn null_placement(key: &AggOrderKey) -> Ordering {
  match key.null_order {
    NullOrder::First => Ordering::Less,
    NullOrder::Last => Ordering::Greater,
    NullOrder::Default => match key.dir {
      SortDir::Desc => Ordering::Less,
      SortDir::Asc | SortDir::Default => Ordering::Greater,
    },
  }
}

fn non_null(value: Option<&OwnedDatum>) -> Option<&OwnedDatum> {
  value.filter(|value| !value.is_null())
}

/// Narrows a bitwise aggregate result back to the argument width.
fn bit_datum(value: i128, ty: SqlType) -> OwnedDatum {
  match ty {
    SqlType::Int1 => OwnedDatum::Int1(value as i8),
    SqlType::Int2 => OwnedDatum::Int2(value as i16),
    SqlType::Int4 => OwnedDatum::Int4(value as i32),
    SqlType::Int8 => OwnedDatum::Int8(value as i64),
    SqlType::Int128 => OwnedDatum::Int128(value),
    SqlType::Uint1 => OwnedDatum::Uint1(value as u8),
    SqlType::Uint2 => OwnedDatum::Uint2(value as u16),
    SqlType::Uint4 => OwnedDatum::Uint4(value as u32),
    SqlType::Uint8 => OwnedDatum::Uint8(value as u64),
    SqlType::Uint128 => OwnedDatum::Uint128(value as u128),
    _ => OwnedDatum::Int8(value as i64),
  }
}

fn numeric_from_f64(value: f64) -> OwnedDatum {
  if !value.is_finite() {
    return OwnedDatum::Float8(value);
  }
  let mut raw = value.to_string();
  if !raw.contains(['.', 'e', 'E']) {
    raw.push_str(".0");
  }
  raw
    .parse::<BigDecimal>()
    .map_or(OwnedDatum::Float8(value), |dec| {
      OwnedDatum::Numeric(SqlDecimal::finite(dec))
    })
}

/// Width of the exact integer value carried by one datum.
fn int_of(value: &OwnedDatum) -> Option<i128> {
  Some(match value {
    OwnedDatum::Int1(value) => i128::from(*value),
    OwnedDatum::Int2(value) => i128::from(*value),
    OwnedDatum::Int4(value) => i128::from(*value),
    OwnedDatum::Int8(value) => i128::from(*value),
    OwnedDatum::Uint1(value) => i128::from(*value),
    OwnedDatum::Uint2(value) => i128::from(*value),
    OwnedDatum::Uint4(value) => i128::from(*value),
    OwnedDatum::Uint8(value) => i128::from(*value),
    OwnedDatum::Int128(value) => *value,
    OwnedDatum::Uint128(value) => i128::try_from(*value).ok()?,
    OwnedDatum::Oid(value) => i128::from(*value),
    _ => return None,
  })
}

/// Exact decimal value of one datum.
fn numeric_of(value: &OwnedDatum) -> Result<BigDecimal> {
  if let Some(raw) = int_of(value) {
    return Ok(BigDecimal::from(raw));
  }
  match value {
    OwnedDatum::Numeric(numeric) => numeric
      .to_big_decimal()
      .ok_or(Error::Invalid("numeric aggregate argument is not finite")),
    OwnedDatum::Int128(value) => Ok(BigDecimal::from(*value)),
    OwnedDatum::Uint128(value) => Ok(BigDecimal::from(*value)),
    OwnedDatum::Float4(value) => value
      .to_string()
      .parse()
      .map_err(|_| Error::Invalid("aggregate argument is not numeric")),
    OwnedDatum::Float8(value) => value
      .to_string()
      .parse()
      .map_err(|_| Error::Invalid("aggregate argument is not numeric")),
    _ => Err(Error::Invalid("aggregate argument is not numeric")),
  }
}
