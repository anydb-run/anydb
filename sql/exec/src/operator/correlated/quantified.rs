use super::*;
use super::key::encode_inner_key_into;
use super::plan::{
  DecorrelatedQuantified, DecorrelatedQuantifiedState, DistinctTwoGroup, ExtremeGroup, PatternGroup,
  QuantifiedStrategy,
};

fn quantified_code_to_binary(code: i32) -> Result<(BinaryOp, bool)> {
  Ok(match code {
    0 => (BinaryOp::Eq, false),
    1 => (BinaryOp::Ne, false),
    2 => (BinaryOp::Lt, false),
    3 => (BinaryOp::Le, false),
    4 => (BinaryOp::Gt, false),
    5 => (BinaryOp::Ge, false),
    6 => (BinaryOp::Like, false),
    7 => (BinaryOp::LikeInsensitive, false),
    8 => (BinaryOp::Like, true),
    9 => (BinaryOp::LikeInsensitive, true),
    10 => (BinaryOp::RegexMatch, false),
    11 => (BinaryOp::RegexMatchInsensitive, false),
    12 => (BinaryOp::RegexMatch, true),
    13 => (BinaryOp::RegexMatchInsensitive, true),
    _ => return Err(Error::Invalid("quantified comparison operator")),
  })
}

fn cast_datum_to_elem<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  val: &OwnedDatum,
  elem_ty: SqlType,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  if val.is_null() || elem_ty == SqlType::Unknown {
    return Ok(val.clone());
  }
  let eval_ctx = EvalCtx::new(&[], &[]).with_policy(ctx.policy());
  let casted = cast_datum(val.as_datum(), elem_ty, &eval_ctx).map_err(Error::from)?;
  Ok(OwnedDatum::from(casted))
}

fn eval_quantified_pair<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  left: &OwnedDatum,
  right: &OwnedDatum,
  op: BinaryOp,
  negated: bool,
  elem_ty: SqlType,
  ctx: &ExecContext<D, P, B>,
) -> Result<Option<bool>> {
  if left.is_null() || right.is_null() {
    return Ok(None);
  }
  let eval_ctx_cast = EvalCtx::new(&[], &[]).with_policy(ctx.policy());
  let right_datum = if elem_ty == SqlType::Unknown {
    right.as_datum()
  } else {
    cast_datum(right.as_datum(), elem_ty, &eval_ctx_cast).map_err(Error::from)?
  };
  let col_li = [left.as_datum(), right_datum];
  let nodes = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::new(&nodes, &[]);
  let eval_ctx = EvalCtx::new(&col_li, &[]).with_policy(ctx.policy());
  let outcome = eval_row(&ir, ExprId(2), &eval_ctx).map_err(Error::from)?;
  match outcome {
    Datum::Bool(b) => Ok(Some(if negated { !b } else { b })),
    Datum::Null => Ok(None),
    _ => Err(Error::Invalid("quantified comparison did not return bool")),
  }
}

pub(super) async fn init_decorrelated_quantified<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  q: &mut DecorrelatedQuantified<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  if q.state.is_some() {
    return Ok(());
  }
  let budget = q.work_mem.min(ctx.spill_budget()).max(1);
  let mut used_byte = 0usize;
  let mut strategy = match (q.op_code, q.all) {
    (2..=5, _) => QuantifiedStrategy::Extreme(HashMap::default()),
    (0, true) | (1, false) => QuantifiedStrategy::TwoDistinct(HashMap::default()),
    (0, false) | (1, true) | (6..=13, _) => QuantifiedStrategy::Pattern(HashMap::default()),
    _ => return Err(Error::Invalid("quantified comparison operator")),
  };
  let mut key_buf = Vec::new();
  if let Some(inner) = q.inner.as_mut() {
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      for (row_index, row) in chunk.row_iter().enumerate() {
        ctx.tick(row_index)?;
        if !q.inner_corr_key_li.is_empty()
          && !encode_inner_key_into(&q.inner_corr_key_li, &row, &mut key_buf, ctx).await?
        {
          continue;
        }
        let raw_val = eval_row_async(ctx, |ctx| q.inner_val.eval_in(&row, ctx)).await?;
        let val = cast_datum_to_elem(&raw_val, q.elem_ty, ctx)?;
        match &mut strategy {
          QuantifiedStrategy::Extreme(map) => {
            let group = if let Some(existing) = map.get_mut(key_buf.as_slice()) {
              existing
            } else {
              used_byte = used_byte
                .saturating_add(key_buf.len())
                .saturating_add(size_of::<ExtremeGroup>() + 32);
              if used_byte > budget {
                return Err(Error::WorkMemExceeded);
              }
              map.entry(key_buf.clone()).or_default()
            };
            if val.is_null() {
              group.has_null = true;
            } else {
              if group
                .min
                .as_ref()
                .is_none_or(|cur| cmp_datum(&val, cur) == Ordering::Less)
              {
                used_byte = used_byte.saturating_add(row_work_mem_byte(slice::from_ref(&val)));
                group.min = Some(val.clone());
              }
              if group
                .max
                .as_ref()
                .is_none_or(|cur| cmp_datum(&val, cur) == Ordering::Greater)
              {
                used_byte = used_byte.saturating_add(row_work_mem_byte(slice::from_ref(&val)));
                group.max = Some(val);
              }
              if used_byte > budget {
                return Err(Error::WorkMemExceeded);
              }
            }
          }
          QuantifiedStrategy::TwoDistinct(map) => {
            let group = if let Some(existing) = map.get_mut(key_buf.as_slice()) {
              existing
            } else {
              used_byte = used_byte
                .saturating_add(key_buf.len())
                .saturating_add(size_of::<DistinctTwoGroup>() + 32);
              if used_byte > budget {
                return Err(Error::WorkMemExceeded);
              }
              map.entry(key_buf.clone()).or_default()
            };
            if val.is_null() {
              group.has_null = true;
            } else if group.first.is_none() {
              used_byte = used_byte.saturating_add(row_work_mem_byte(slice::from_ref(&val)));
              group.first = Some(val);
            } else if group.second.is_none()
              && group
                .first
                .as_ref()
                .is_some_and(|first| cmp_datum(&val, first) != Ordering::Equal)
            {
              used_byte = used_byte.saturating_add(row_work_mem_byte(slice::from_ref(&val)));
              group.second = Some(val);
            }
            if used_byte > budget {
              return Err(Error::WorkMemExceeded);
            }
          }
          QuantifiedStrategy::Pattern(map) => {
            let group = if let Some(existing) = map.get_mut(key_buf.as_slice()) {
              existing
            } else {
              used_byte = used_byte
                .saturating_add(key_buf.len())
                .saturating_add(size_of::<PatternGroup>() + 32);
              if used_byte > budget {
                return Err(Error::WorkMemExceeded);
              }
              map.entry(key_buf.clone()).or_default()
            };
            if val.is_null() {
              group.has_null = true;
            } else if !group
              .val_li
              .iter()
              .any(|existing| cmp_datum(existing, &val) == Ordering::Equal)
            {
              used_byte = used_byte.saturating_add(row_work_mem_byte(slice::from_ref(&val)));
              if used_byte > budget {
                return Err(Error::WorkMemExceeded);
              }
              group.val_li.push(val);
            }
          }
        }
      }
    }
  }
  q.state = Some(Box::new(DecorrelatedQuantifiedState { strategy }));
  Ok(())
}

pub(super) fn probe_decorrelated_quantified<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  q: &DecorrelatedQuantified<B>,
  key: &[u8],
  left: &OwnedDatum,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let Some(state) = q.state.as_ref() else {
    return Ok(OwnedDatum::Bool(q.all));
  };
  let (op, negated) = quantified_code_to_binary(q.op_code)?;
  match &state.strategy {
    QuantifiedStrategy::Extreme(map) => {
      let Some(group) = map.get(key) else {
        return Ok(OwnedDatum::Bool(q.all));
      };
      if left.is_null() {
        return Ok(OwnedDatum::Null);
      }
      // For `ANY`: `>`/`>=` check `min`; `<`/`<=` check `max`.
      // For `ALL`: `>`/`>=` check `max`; `<`/`<=` check `min`.
      let target = match (q.op_code, q.all) {
        (4 | 5, false) | (2 | 3, true) => group.min.as_ref(),
        (2 | 3, false) | (4 | 5, true) => group.max.as_ref(),
        _ => None,
      };
      let Some(bound) = target else {
        return Ok(OwnedDatum::Null);
      };
      let matched = eval_quantified_pair(left, bound, op, negated, SqlType::Unknown, ctx)?;
      match matched {
        Some(true) => Ok(if q.all {
          if group.has_null {
            OwnedDatum::Null
          } else {
            OwnedDatum::Bool(true)
          }
        } else {
          OwnedDatum::Bool(true)
        }),
        Some(false) => Ok(if q.all {
          OwnedDatum::Bool(false)
        } else if group.has_null {
          OwnedDatum::Null
        } else {
          OwnedDatum::Bool(false)
        }),
        None => Ok(OwnedDatum::Null),
      }
    }
    QuantifiedStrategy::TwoDistinct(map) => {
      let Some(group) = map.get(key) else {
        return Ok(OwnedDatum::Bool(q.all));
      };
      if left.is_null() {
        return Ok(OwnedDatum::Null);
      }
      let Some(first) = group.first.as_ref() else {
        return Ok(OwnedDatum::Null);
      };
      if group.second.is_some() {
        // With at least two distinct non-null values in S:
        // `= ALL` is always FALSE, `<> ANY` is always TRUE,
        // `= ANY` (if routed here) would need full set, `<> ALL` would need full set;
        // `= ANY` / `<> ALL` normally route to `DecorrelatedIn`.
        return match (q.op_code, q.all) {
          (0, true) => Ok(OwnedDatum::Bool(false)),
          (1, false) => Ok(OwnedDatum::Bool(true)),
          _ => Err(Error::Invalid(
            "unexpected equality quantifier in TwoDistinct",
          )),
        };
      }
      let eq = eval_quantified_pair(left, first, BinaryOp::Eq, false, SqlType::Unknown, ctx)?;
      match (q.op_code, q.all, eq) {
        (0, true, Some(true)) => Ok(if group.has_null {
          OwnedDatum::Null
        } else {
          OwnedDatum::Bool(true)
        }),
        (0, true, Some(false)) => Ok(OwnedDatum::Bool(false)),
        (1, false, Some(true)) => Ok(if group.has_null {
          OwnedDatum::Null
        } else {
          OwnedDatum::Bool(false)
        }),
        (1, false, Some(false)) => Ok(OwnedDatum::Bool(true)),
        _ => Ok(OwnedDatum::Null),
      }
    }
    QuantifiedStrategy::Pattern(map) => {
      let Some(group) = map.get(key) else {
        return Ok(OwnedDatum::Bool(q.all));
      };
      if left.is_null() {
        return Ok(OwnedDatum::Null);
      }
      let mut saw_null = group.has_null;
      for (step, cand) in group.val_li.iter().enumerate() {
        ctx.tick(step)?;
        match eval_quantified_pair(left, cand, op, negated, SqlType::Unknown, ctx)? {
          Some(true) if !q.all => return Ok(OwnedDatum::Bool(true)),
          Some(false) if q.all => return Ok(OwnedDatum::Bool(false)),
          Some(_) => {}
          None => saw_null = true,
        }
      }
      if saw_null {
        Ok(OwnedDatum::Null)
      } else {
        Ok(OwnedDatum::Bool(q.all))
      }
    }
  }
}

/// Evaluates `left <op> ANY/ALL (subquery)` row by row in bounded memory.
pub(crate) async fn quantified_probe_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  left: &OwnedDatum,
  op_code: i32,
  all: bool,
  elem_ty: SqlType,
  child: &mut PhysExec<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let (op, negated) = quantified_code_to_binary(op_code)?;
  let mut saw_null = false;
  while let Some(chunk) = next_boxed(child, ctx).await? {
    ctx.checkpoint().await?;
    for (row_index, row) in chunk.row_iter().enumerate() {
      ctx.tick(row_index)?;
      let cand = row.first().unwrap_or(&OwnedDatum::Null);
      match eval_quantified_pair(left, cand, op, negated, elem_ty, ctx)? {
        Some(true) if !all => return Ok(OwnedDatum::Bool(true)),
        Some(false) if all => return Ok(OwnedDatum::Bool(false)),
        Some(_) => {}
        None => saw_null = true,
      }
    }
  }
  if saw_null {
    Ok(OwnedDatum::Null)
  } else {
    Ok(OwnedDatum::Bool(all))
  }
}
