use anydb_base::write_datum_json;

impl AggState {
  /// Finalizes an aggregate against its declared output type.
  ///
  /// `SUM` keeps an exact integer or decimal total and only narrows to the
  /// declared column type, so `int8` sums never lose precision through `f64`.
  pub(crate) fn finalize_typed<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &self,
    func: AggFunc,
    ty: SqlType,
    order_li: &[AggOrderKey],
    within_group_dir: Option<SortDir>,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<OwnedDatum> {
    if matches!(func, AggFunc::PercentileCont | AggFunc::PercentileDisc)
      && let Self::Percentile { fraction, item_li } = self
    {
      return percentile_value(func, *fraction, item_li, within_group_dir, ctx);
    }
    if matches!(func, AggFunc::BitAnd | AggFunc::BitOr | AggFunc::BitXor) {
      let value = match self {
        Self::BitAnd(value) | Self::BitOr(value) | Self::BitXor(value) => *value,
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
                .and_then(SumDecimal::to_f64)
                .map_or(0.0, |value| value as f32),
            ),
            SqlType::Float8 => {
              OwnedDatum::Float8(total.and_then(SumDecimal::to_f64).unwrap_or(0.0))
            }
            SqlType::Int1
            | SqlType::Int2
            | SqlType::Int4
            | SqlType::Int8
            | SqlType::Uint1
            | SqlType::Uint2
            | SqlType::Uint4 => {
              let raw = total
                .and_then(|d| d.to_big_decimal().to_i128())
                .ok_or(Error::Invalid("bigint out of range"))?;
              OwnedDatum::Int8(
                i64::try_from(raw).map_err(|_| Error::Invalid("bigint out of range"))?,
              )
            }
            _ => OwnedDatum::Numeric(
              total.map_or_else(|| SqlDecimal::from(0), SumDecimal::to_sql_decimal),
            ),
          }
        }
        SumMode::Int => match ty {
          // PostgreSQL widens every integer `SUM` below `int8` to `int8`.
          SqlType::Int1
          | SqlType::Int2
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
      && let Self::ArrayAgg { item_li } = self
    {
      if item_li.is_empty() {
        return Ok(OwnedDatum::Null);
      }
      let ordered_item_li = ordered_ref_li(item_li, order_li, ctx)?;
      let mut slice = Vec::with_capacity(ordered_item_li.len());
      for (index, (value, _)) in ordered_item_li.iter().enumerate() {
        ctx.tick(index)?;
        slice.push((*value).clone());
      }
      // A concrete declared array type supplies its element type even when
      // every value is NULL; `anyarray` falls back to the runtime element.
      let elem_ty = ty
        .array_element()
        .or_else(|| slice.iter().find_map(OwnedDatum::sql_type))
        .unwrap_or(SqlType::Text);
      // A composite element keeps its opaque record payload in a byte-string
      // slot; the wire encoder emits the declared `record[]` element OID.
      let build_ty = if elem_ty == SqlType::Record {
        SqlType::Bytea
      } else {
        elem_ty
      };
      return Ok(OwnedDatum::Array(SqlArray::from_owned_slice(
        build_ty, &slice,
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
              // PostgreSQL reports `avg(int)` with a scale of 16.
              let exact = SumDecimal::from_small(*int, 0)
                .avg_scaled(*cnt, 16)
                .unwrap_or_else(|| {
                  let d = BigDecimal::from(*int) / BigDecimal::from(*cnt);
                  SqlDecimal::finite(d.with_scale_round(16, RoundingMode::HalfUp))
                });
              OwnedDatum::Numeric(exact)
            }
            SumMode::Numeric => {
              let avg = dec
                .as_ref()
                .and_then(|total| total.avg_scaled(*cnt, 16))
                .unwrap_or_else(|| {
                  let total = dec
                    .as_ref()
                    .map_or_else(|| BigDecimal::from(*int), SumDecimal::to_big_decimal);
                  SqlDecimal::finite(
                    (total / BigDecimal::from(*cnt)).with_scale_round(16, RoundingMode::HalfUp),
                  )
                });
              OwnedDatum::Numeric(avg)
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
    self.finalize(func, order_li, ctx)
  }

  pub(crate) fn finalize<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &self,
    func: AggFunc,
    order_li: &[AggOrderKey],
    ctx: &ExecContext<D, P, B>,
  ) -> Result<OwnedDatum> {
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
      Self::BitAnd(value) | Self::BitOr(value) | Self::BitXor(value) => value
        .map_or(OwnedDatum::Null, |value| {
          OwnedDatum::Int8(i64::try_from(value).unwrap_or(i64::MAX))
        }),
      Self::StringAgg { item_li } => {
        if item_li.is_empty() {
          OwnedDatum::Null
        } else {
          let ordered_li = ordered_ref_li(item_li, order_li, ctx)?;
          let mut out = String::new();
          for (index, item) in ordered_li.iter().enumerate() {
            ctx.tick(index)?;
            if index != 0
              && let Some(sep) = &item.2
            {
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
          let ordered = ordered_ref_li(item_li, order_li, ctx)?;
          let mut slice = Vec::with_capacity(ordered.len());
          for (index, item) in ordered.iter().enumerate() {
            ctx.tick(index)?;
            slice.push(item.0.clone());
          }
          let elem_ty = slice
            .iter()
            .find_map(OwnedDatum::sql_type)
            .unwrap_or(SqlType::Text);
          OwnedDatum::Array(SqlArray::from_owned_slice(elem_ty, &slice)?)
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
      Self::Percentile { fraction, item_li } => {
        percentile_value(func, *fraction, item_li, None, ctx)?
      }
      Self::JsonbAgg { item_li } => {
        if item_li.is_empty() {
          OwnedDatum::Null
        } else {
          let ordered_li = ordered_ref_li(item_li, order_li, ctx)?;
          if func == AggFunc::JsonAgg {
            let mut out = String::from("[");
            for (index, item) in ordered_li.iter().enumerate() {
              ctx.tick(index)?;
              if index != 0 {
                out.push(',');
              }
              write_datum_json(item.0.as_datum(), &mut out)
                .map_err(|_| Error::Invalid("json_agg could not build a JSON array"))?;
            }
            out.push(']');
            OwnedDatum::Text(out.into())
          } else {
            let mut value_li: Vec<Datum<'_>> = Vec::with_capacity(ordered_li.len());
            for (index, item) in ordered_li.iter().enumerate() {
              ctx.tick(index)?;
              value_li.push(item.0.as_datum());
            }
            let doc = jsonb_build_array(&value_li)
              .map_err(|_| Error::Invalid("jsonb_agg could not build a JSON array"))?;
            OwnedDatum::Jsonb(doc)
          }
        }
      }
      Self::JsonbObjectAgg { pair_li } => {
        if pair_li.is_empty() {
          OwnedDatum::Null
        } else {
          let ordered_li = ordered_ref_li(pair_li, order_li, ctx)?;
          if func == AggFunc::JsonObjectAgg {
            let mut out = String::from("{");
            for (index, item) in ordered_li.iter().enumerate() {
              ctx.tick(index)?;
              if index != 0 {
                out.push(',');
              }
              write_datum_json(Datum::Text(item.0.0.as_str()), &mut out)
                .map_err(|_| Error::Invalid("json_object_agg could not render a key"))?;
              out.push(':');
              write_datum_json(item.0.1.as_datum(), &mut out)
                .map_err(|_| Error::Invalid("json_object_agg could not render a value"))?;
            }
            out.push('}');
            OwnedDatum::Text(out.into())
          } else {
            let mut value_li: Vec<(&str, Datum<'_>)> = Vec::with_capacity(ordered_li.len());
            for (index, item) in ordered_li.iter().enumerate() {
              ctx.tick(index)?;
              value_li.push((item.0.0.as_str(), item.0.1.as_datum()));
            }
            let doc = jsonb_build_object(&value_li)
              .map_err(|_| Error::Invalid("jsonb_object_agg could not build a JSON object"))?;
            OwnedDatum::Jsonb(doc)
          }
        }
      }
    })
  }
}

/// Computes an ordered-set percentile over the collected non-null values.
///
/// A `NULL` fraction yields `NULL` without a type error. A non-null fraction
/// must lie in `[0, 1]`; that check already ran when the fraction was fed to
/// every input row and when an empty group was initialized.
fn percentile_value<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  func: AggFunc,
  fraction: Option<f64>,
  item_li: &[OwnedDatum],
  dir: Option<SortDir>,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let Some(fraction) = fraction else {
    return Ok(OwnedDatum::Null);
  };
  if item_li.is_empty() {
    return Ok(OwnedDatum::Null);
  }
  let mut value_li: Vec<&OwnedDatum> = item_li.iter().collect();
  // The `WITHIN GROUP` direction orders the collected values; `NULL` inputs
  // are excluded, so a `NULLS` placement never reaches this sort.
  try_sort_by_fallback(
    &mut value_li,
    |left, right| {
      let order = cmp_datum(left, right);
      if dir == Some(SortDir::Desc) {
        order.reverse()
      } else {
        order
      }
    },
    || ctx.checkpoint_sync(),
    Some((0, ctx.work_mem)),
  )?;
  let len = value_li.len();
  if func == AggFunc::PercentileDisc {
    // The first value whose cumulative distribution reaches the fraction.
    let index = ((fraction * len as f64).ceil() as usize)
      .saturating_sub(1)
      .min(len - 1);
    return Ok(value_li[index].clone());
  }
  let rank = fraction * (len as f64 - 1.0);
  let low = rank.floor() as usize;
  let high = rank.ceil() as usize;
  if low == high {
    return Ok(value_li[low].clone());
  }
  let proportion = rank - low as f64;
  if let OwnedDatum::Interval(low_value) = value_li[low]
    && let OwnedDatum::Interval(high_value) = value_li[high]
  {
    return Ok(OwnedDatum::Interval(interval_lerp(
      low_value, high_value, proportion,
    )?));
  }
  let low_value = to_f64(value_li[low])?;
  let high_value = to_f64(value_li[high])?;
  Ok(OwnedDatum::Float8(
    low_value + (high_value - low_value) * proportion,
  ))
}

/// PostgreSQL `interval_lerp`: `low + (high - low) * proportion`.
fn interval_lerp(low: &SqlInterval, high: &SqlInterval, proportion: f64) -> Result<SqlInterval> {
  let diff = SqlInterval {
    month: high
      .month
      .checked_sub(low.month)
      .ok_or(Error::Invalid("interval percentile overflow"))?,
    day: high
      .day
      .checked_sub(low.day)
      .ok_or(Error::Invalid("interval percentile overflow"))?,
    micro: high
      .micro
      .checked_sub(low.micro)
      .ok_or(Error::Invalid("interval percentile overflow"))?,
  };
  let scaled = scale_interval(&diff, proportion)?;
  Ok(SqlInterval {
    month: low
      .month
      .checked_add(scaled.month)
      .ok_or(Error::Invalid("interval percentile overflow"))?,
    day: low
      .day
      .checked_add(scaled.day)
      .ok_or(Error::Invalid("interval percentile overflow"))?,
    micro: low
      .micro
      .checked_add(scaled.micro)
      .ok_or(Error::Invalid("interval percentile overflow"))?,
  })
}

/// Multiplies an interval by a finite factor, cascading fractional units
/// exactly like PostgreSQL `interval_mul`.
fn scale_interval(interval: &SqlInterval, factor: f64) -> Result<SqlInterval> {
  if !factor.is_finite() {
    return Err(Error::Invalid("interval percentile overflow"));
  }
  let month_total = f64::from(interval.month) * factor;
  let month = month_total.trunc();
  let day_product = f64::from(interval.day) * factor;
  let day_base = day_product.trunc();
  let month_day = scale_tsround((month_total - month) * 30.0);
  let mut sec_total =
    scale_tsround((day_product - day_base + month_day - month_day.trunc()) * 86_400.0);
  let mut day = day_base + month_day.trunc();
  if sec_total.abs() >= 86_400.0 {
    let whole = (sec_total / 86_400.0).trunc();
    day += whole;
    sec_total -= whole * 86_400.0;
  }
  let micro = (interval.micro as f64 * factor + sec_total * 1_000_000.0).round_ties_even();
  Ok(SqlInterval {
    month: fit_i32(month)?,
    day: fit_i32(day)?,
    micro: fit_i64(micro)?,
  })
}

/// Rounds to microsecond precision like PostgreSQL `TSROUND`, so a fractional
/// month or day cascade keeps the clock's six decimal places.
fn scale_tsround(value: f64) -> f64 {
  (value * 1_000_000.0).round_ties_even() / 1_000_000.0
}

/// Truncates a finite float to `i32`, reporting out-of-range instead of
/// saturating.
fn fit_i32(value: f64) -> Result<i32> {
  if !value.is_finite() || value < f64::from(i32::MIN) || value > f64::from(i32::MAX) {
    return Err(Error::Invalid("interval percentile"));
  }
  Ok(value as i32)
}

/// Truncates a finite float to `i64`, reporting out-of-range instead of
/// saturating.
fn fit_i64(value: f64) -> Result<i64> {
  if !value.is_finite() || value < i64::MIN as f64 || value >= -(i64::MIN as f64) {
    return Err(Error::Invalid("interval percentile"));
  }
  Ok(value as i64)
}

/// Accumulated item carrying its aggregate-local sort key.
trait OrderedItem {
  fn order_key(&self) -> &Vec<OwnedDatum>;
}

impl<T> OrderedItem for (T, Vec<OwnedDatum>) {
  fn order_key(&self) -> &Vec<OwnedDatum> {
    &self.1
  }
}

impl<T> OrderedItem for (T, Vec<OwnedDatum>, Option<String>) {
  fn order_key(&self) -> &Vec<OwnedDatum> {
    &self.1
  }
}

/// Returns accumulated items in aggregate-local `ORDER BY` order.
fn ordered_ref_li<'a, T: OrderedItem, D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  item_li: &'a VecDeque<T>,
  order_li: &[AggOrderKey],
  ctx: &ExecContext<D, P, B>,
) -> Result<Vec<&'a T>> {
  let mut ref_li = Vec::with_capacity(item_li.len());
  for (index, item) in item_li.iter().enumerate() {
    ctx.tick(index)?;
    ref_li.push(item);
  }
  if !order_li.is_empty() {
    try_sort_by_fallback(
      &mut ref_li,
      |left, right| cmp_order_key_li(left.order_key(), right.order_key(), order_li),
      || ctx.checkpoint_sync(),
      Some((0, ctx.work_mem)),
    )?;
  }
  Ok(ref_li)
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
    SqlType::Int128 => OwnedDatum::Int128(value.into()),
    SqlType::Uint1 => OwnedDatum::Uint1(value as u8),
    SqlType::Uint2 => OwnedDatum::Uint2(value as u16),
    SqlType::Uint4 => OwnedDatum::Uint4(value as u32),
    SqlType::Uint8 => OwnedDatum::Uint8(value as u64),
    SqlType::Uint128 => OwnedDatum::Uint128((value as u128).into()),
    _ => OwnedDatum::Int8(value as i64),
  }
}

fn numeric_from_f64(value: f64) -> OwnedDatum {
  if !value.is_finite() {
    return OwnedDatum::Float8(value);
  }
  let mut buf = ZmijBuffer::new();
  let raw = buf.format_finite(value);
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
    OwnedDatum::Int128(value) => value.get(),
    OwnedDatum::Uint128(value) => i128::try_from(value.get()).ok()?,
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
    OwnedDatum::Int128(value) => Ok(BigDecimal::from(value.get())),
    OwnedDatum::Uint128(value) => Ok(BigDecimal::from(value.get())),
    OwnedDatum::Float4(value) => BigDecimal::try_from(f64::from(*value))
      .map_err(|_| Error::Invalid("aggregate argument is not numeric")),
    OwnedDatum::Float8(value) => {
      BigDecimal::try_from(*value).map_err(|_| Error::Invalid("aggregate argument is not numeric"))
    }
    _ => Err(Error::Invalid("aggregate argument is not numeric")),
  }
}
fn sum_feed(
  int: &mut i128,
  dec: &mut Option<SumDecimal>,
  float: &mut f64,
  mode: &mut SumMode,
  value: &OwnedDatum,
) -> Result<()> {
  match value {
    OwnedDatum::Float4(raw) => {
      if *mode != SumMode::Float {
        *float = sum_f64(*int, dec.as_ref(), *float, *mode);
        *mode = SumMode::Float;
      }
      *float += f64::from(*raw);
    }
    OwnedDatum::Float8(raw) => {
      if *mode != SumMode::Float {
        *float = sum_f64(*int, dec.as_ref(), *float, *mode);
        *mode = SumMode::Float;
      }
      *float += *raw;
    }
    _ => {
      if let Some(raw) = int_of(value) {
        match mode {
          SumMode::Float => *float += raw as f64,
          SumMode::Numeric => match dec.as_mut() {
            Some(d) => d.push_int(raw),
            None => *dec = Some(SumDecimal::from_small(raw, 0)),
          },
          SumMode::Int => match int.checked_add(raw) {
            Some(total) => *int = total,
            None => {
              let mut d = SumDecimal::from_small(*int, 0);
              d.push_int(raw);
              *dec = Some(d);
              *mode = SumMode::Numeric;
            }
          },
        }
        return Ok(());
      }
      if let OwnedDatum::Numeric(SqlDecimal::Small(small)) = value {
        let coef = small.coef();
        let scale = small.scale();
        match mode {
          SumMode::Float => {
            *float += SumDecimal::from_small(coef, scale).to_f64().unwrap_or(0.0);
          }
          SumMode::Numeric => match dec.as_mut() {
            Some(d) => d.push_small(coef, scale),
            None => *dec = Some(SumDecimal::from_small(coef, scale)),
          },
          SumMode::Int => {
            let mut d = SumDecimal::from_small(*int, 0);
            d.push_small(coef, scale);
            *dec = Some(d);
            *mode = SumMode::Numeric;
          }
        }
        return Ok(());
      }
      let exact = numeric_of(value)?;
      match mode {
        SumMode::Float => *float += exact.to_f64().unwrap_or(0.0),
        SumMode::Numeric => match dec.as_mut() {
          Some(d) => d.push_big(exact),
          None => *dec = Some(SumDecimal::from_big(exact)),
        },
        SumMode::Int => {
          let mut d = SumDecimal::from_small(*int, 0);
          d.push_big(exact);
          *dec = Some(d);
          *mode = SumMode::Numeric;
        }
      }
    }
  }
  Ok(())
}

fn sum_f64(int: i128, dec: Option<&SumDecimal>, float: f64, mode: SumMode) -> f64 {
  match mode {
    SumMode::Int => int as f64,
    SumMode::Numeric => dec.and_then(SumDecimal::to_f64).unwrap_or(0.0),
    SumMode::Float => float,
  }
}
