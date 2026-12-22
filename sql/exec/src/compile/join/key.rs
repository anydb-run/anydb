impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvStore> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  fn partition_left_conjunct_li(
    &self,
    conjunct_li: &[ExprId],
    left_len: usize,
  ) -> (Vec<ExprId>, Vec<ExprId>) {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut left_only_li = Vec::new();
    let mut rest_li = Vec::new();
    for &expr in conjunct_li {
      let uses_right = walk_expr_slot(&plan_ref, expr, |col| (col as usize) >= left_len, |_| false);
      if !uses_right && self.correlated_subquery_li(&[expr]).is_empty() {
        left_only_li.push(expr);
      } else {
        rest_li.push(expr);
      }
    }
    (left_only_li, rest_li)
  }

  fn partition_right_conjunct_li(
    &self,
    conjunct_li: &[ExprId],
    left_len: usize,
  ) -> (Vec<ExprId>, Vec<ExprId>) {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut right_only_li = Vec::new();
    let mut rest_li = Vec::new();
    for &expr in conjunct_li {
      let uses_left = walk_expr_slot(&plan_ref, expr, |col| (col as usize) < left_len, |_| false);
      let uses_right = walk_expr_slot(&plan_ref, expr, |col| (col as usize) >= left_len, |_| false);
      if !uses_left && uses_right && self.correlated_subquery_li(&[expr]).is_empty() {
        right_only_li.push(expr);
      } else {
        rest_li.push(expr);
      }
    }
    (right_only_li, rest_li)
  }

  fn try_build_pk_lookup_join(
    &self,
    req: PkLookupBuildReq<'_, B>,
  ) -> Result<Option<PkLookupJoinCfg>> {
    let Some(table_scan) = as_pk_lookup_target(req.inner) else {
      return Ok(None);
    };
    let Some(meta) = table_scan.single_meta() else {
      return Ok(None);
    };
    let Some(pk_col_li) = pk_col_li(meta) else {
      return Ok(None);
    };
    let inner_proj = table_scan.projection();
    let inner_width = inner_proj.len();

    let plan_ref = PlanIr::as_ref(&self.plan);
    let slot_val = SlotValue {
      param_li: self.param_li.clone(),
      ..SlotValue::default()
    };
    let outer_range = if req.swap_output {
      req.outer_offset..usize::MAX
    } else {
      0..req.inner_offset
    };
    let inner_end = req.inner_offset.saturating_add(inner_width);
    let mut source_li: Vec<Option<PkKeySource>> = vec![None; pk_col_li.len()];

    for &pred_expr in req.inner_only_li.iter().chain(req.join_conjunct_li.iter()) {
      let Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) = plan_ref.expr.node(pred_expr)
      else {
        continue;
      };
      let side_li = [(*left, *right), (*right, *left)];
      for (lhs, rhs) in side_li {
        let Some(inner_joint_slot) = unwrap_same_family_slot(&plan_ref, lhs) else {
          continue;
        };
        if inner_joint_slot < req.inner_offset || inner_joint_slot >= inner_end {
          continue;
        }
        let local_slot = inner_joint_slot - req.inner_offset;
        let Some(&inner_cid) = inner_proj.get(local_slot) else {
          continue;
        };
        let Some(pk_idx) = pk_col_li.iter().position(|cid| *cid == inner_cid) else {
          continue;
        };
        if let Some(other_joint_slot) = unwrap_same_family_slot(&plan_ref, rhs)
          && outer_range.contains(&other_joint_slot)
        {
          let outer_slot = other_joint_slot - req.outer_offset;
          source_li[pk_idx] = Some(PkKeySource::OuterCol(outer_slot));
          break;
        }
        if !walk_expr_slot(&plan_ref, rhs, |_| true, |_| false)
          && let Ok(val) = eval_expr_env(&plan_ref, rhs, &[], &slot_val, self.env())
          && !val.is_null()
        {
          source_li[pk_idx].get_or_insert(PkKeySource::Const(val));
          break;
        }
      }
    }

    // Only a non-empty prefix of the primary key can drive a range lookup.
    // Missing trailing components select every suffix under the prefix; any
    // source after a gap is not addressable as a contiguous prefix.
    let prefix_len = source_li
      .iter()
      .position(Option::is_none)
      .unwrap_or(source_li.len());
    if prefix_len == 0 || source_li[prefix_len..].iter().any(Option::is_some) {
      return Ok(None);
    }
    let mut pk_source_li = Vec::with_capacity(prefix_len);
    let mut has_outer = false;
    for src_opt in source_li.into_iter().take(prefix_len) {
      let Some(src) = src_opt else {
        return Ok(None);
      };
      if matches!(src, PkKeySource::OuterCol(_)) {
        has_outer = true;
      }
      pk_source_li.push(src);
    }
    if !has_outer {
      return Ok(None);
    }

    let inner_right_residual = if req.inner_only_li.is_empty() {
      None
    } else {
      let li = req
        .inner_only_li
        .iter()
        .map(|expr| Predicate::col_offset(self.expr(*expr), req.inner_offset))
        .collect();
      Some(Predicate::And(li))
    };
    let join_residual = if req.join_conjunct_li.is_empty() {
      None
    } else {
      let li = req
        .join_conjunct_li
        .iter()
        .map(|expr| self.pred(*expr))
        .collect();
      Some(Predicate::And(li))
    };

    Ok(Some(PkLookupJoinCfg {
      projection: Vec::new(),
      pk_source_li,
      inner_scan_residual: None,
      inner_right_residual,
      join_residual,
      swap_output: req.swap_output,
      left_join: req.join_kind == JoinKind::Left,
      inner_width,
      out_ty: req.out_ty,
    }))
  }

  /// Splits conjunctive `ON` predicates into hash keys and residual filters.
  ///
  /// An equality between columns of the two inputs becomes a hash key; every
  /// other conjunct, including an equality that does not span both sides, is
  /// returned as a residual predicate rather than rejected.
  fn equi_key_li(
    &self,
    root_li: &[anydb_expr::ExprId],
    left_len: usize,
  ) -> Result<(KeyPairLi, Vec<anydb_expr::ExprId>)> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut build_key_li = Vec::new();
    let mut probe_key_li = Vec::new();
    let mut residual_li = Vec::new();
    let mut stack: Vec<ExprId> = root_li.iter().rev().copied().collect();
    while let Some(id) = stack.pop() {
      let node = plan_ref
        .expr
        .node(id)
        .ok_or(Error::Invalid("join predicate is out of range"))?;
      match node {
        ExprNode::And(left, right) => {
          stack.push(*right);
          stack.push(*left);
        }
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left,
          right,
        } => match (column_of(&plan_ref, *left), column_of(&plan_ref, *right)) {
          (Some(left_col), Some(right_col)) => match (left_col < left_len, right_col < left_len) {
            (true, false) => {
              probe_key_li.push(ScalarExpr::Col(left_col));
              build_key_li.push(ScalarExpr::Col(right_col - left_len));
            }
            (false, true) => {
              probe_key_li.push(ScalarExpr::Col(right_col));
              build_key_li.push(ScalarExpr::Col(left_col - left_len));
            }
            _ => residual_li.push(id),
          },
          _ => residual_li.push(id),
        },
        _ => residual_li.push(id),
      }
    }
    Ok(((build_key_li, probe_key_li), residual_li))
  }
}
