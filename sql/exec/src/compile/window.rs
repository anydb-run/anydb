impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvStore> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  fn window_func(
    &self,
    item: &WindowItem,
    lane: &Option<LaneInfo>,
  ) -> Result<(WindowFuncSpec, SqlType)> {
    match item.func {
      WindowFunc::RowNumber => Ok((WindowFuncSpec::RowNumber, SqlType::Int8)),
      WindowFunc::Rank => Ok((WindowFuncSpec::Rank, SqlType::Int8)),
      WindowFunc::DenseRank => Ok((WindowFuncSpec::DenseRank, SqlType::Int8)),
      WindowFunc::PercentRank => Ok((WindowFuncSpec::PercentRank, SqlType::Float8)),
      WindowFunc::CumeDist => Ok((WindowFuncSpec::CumeDist, SqlType::Float8)),
      WindowFunc::Ntile => {
        let arg = item
          .arg
          .ok_or(Error::Invalid("ntile requires an argument"))?;
        let raw = self.int_const(arg)?;
        if raw <= 0 {
          return Err(Error::InvalidArgument(
            "argument of ntile must be greater than zero",
          ));
        }
        let bucket = u32::try_from(raw)
          .map_err(|_| Error::InvalidArgument("argument of ntile exceeds u32"))?;
        Ok((WindowFuncSpec::Ntile(bucket), SqlType::Int8))
      }
      WindowFunc::Lag | WindowFunc::Lead => {
        let arg_expr = item
          .arg
          .ok_or(Error::Invalid("lag/lead requires an argument"))?;
        let arg = column_of(&PlanIr::as_ref(&self.plan), arg_expr)
          .ok_or(Error::Unsupported("lag/lead over a non-column"))?;
        let offset = self.offset_value(item.offset, true)?;
        let default = match item.default {
          Some(expr) => {
            let slot = SlotValue {
              param_li: self.param_li.clone(),
              ..SlotValue::default()
            };
            Some(eval_expr_env(
              &PlanIr::as_ref(&self.plan),
              expr,
              &[],
              &slot,
              self.env(),
            )?)
          }
          None => None,
        };
        let ty = self.plan.as_ref().expr_ty(arg_expr).sql_type;
        let spec = if item.func == WindowFunc::Lag {
          WindowFuncSpec::Lag {
            arg,
            offset,
            default,
          }
        } else {
          WindowFuncSpec::Lead {
            arg,
            offset,
            default,
          }
        };
        Ok((spec, ty))
      }
      WindowFunc::FirstValue | WindowFunc::LastValue => {
        let arg_expr = item.arg.ok_or(Error::Invalid(
          "first_value/last_value requires an argument",
        ))?;
        let ty = self.plan.as_ref().expr_ty(arg_expr).sql_type;
        let arg = self.window_arg(arg_expr, lane);
        let spec = if item.func == WindowFunc::FirstValue {
          WindowFuncSpec::FirstValue(arg)
        } else {
          WindowFuncSpec::LastValue(arg)
        };
        Ok((spec, ty))
      }
      WindowFunc::NthValue => {
        let arg_expr = item
          .arg
          .ok_or(Error::Invalid("nth_value requires an argument"))?;
        let offset_expr = item
          .offset
          .ok_or(Error::Invalid("nth_value requires an offset"))?;
        let ty = self.plan.as_ref().expr_ty(arg_expr).sql_type;
        Ok((
          WindowFuncSpec::NthValue {
            arg: self.window_arg(arg_expr, lane),
            offset: self.window_arg(offset_expr, lane),
          },
          ty,
        ))
      }
      WindowFunc::Aggregate(func) => {
        let ty = match item.arg {
          Some(arg) => agg_out_ty(func, Some(self.plan.as_ref().expr_ty(arg).sql_type)),
          None => agg_out_ty(func, None),
        };
        if let Some(arg) = item.arg
          && let Some(second) = item.offset
        {
          Ok((
            WindowFuncSpec::AggregatePairExpr(
              func,
              self.window_arg(arg, lane),
              self.window_arg(second, lane),
            ),
            ty,
          ))
        } else if let Some(arg) = item.arg
          && let Some(col) = column_of(&PlanIr::as_ref(&self.plan), arg)
        {
          Ok((WindowFuncSpec::Aggregate(func, col), ty))
        } else {
          Ok((
            WindowFuncSpec::AggregateExpr(func, item.arg.map(|expr| self.window_arg(expr, lane))),
            ty,
          ))
        }
      }
    }
  }

  /// Binds one window argument, reading aggregate results from input columns
  /// when the window sits above an aggregate.
  fn window_arg(&self, expr: ExprId, lane: &Option<LaneInfo>) -> ScalarExpr {
    let bound = self.expr(expr);
    match lane {
      Some((lane, base, index_li)) => ScalarExpr::lane_bound(bound, *lane, *base, index_li.clone()),
      None => bound,
    }
  }

  fn window_order_type_li(&self, start: u32, end: u32) -> Result<Vec<SqlType>> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let key_li = plan_ref
      .sort_key_li
      .get(start as usize..end as usize)
      .ok_or(Error::Invalid("window order range is out of range"))?;
    Ok(
      key_li
        .iter()
        .map(|key| plan_ref.expr_ty(key.expr).sql_type)
        .collect(),
    )
  }

  fn frame_spec(&self, frame: Option<WindowFrame>) -> Result<Option<FrameSpec>> {
    let Some(frame) = frame else {
      return Ok(None);
    };
    Ok(Some(FrameSpec {
      unit: frame.unit,
      start: self.frame_bound(frame.start)?,
      end: frame.end.map(|bound| self.frame_bound(bound)).transpose()?,
      exclusion: frame.exclusion,
    }))
  }
}
