impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvStore> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  fn build_join(&mut self, join_id: PlanId, join: JoinNode) -> Result<PhysExec<B>> {
    if matches!(join.kind, AstJoinKind::Inner | AstJoinKind::Cross) {
      return self.build_join_with_filter(join_id, join, Vec::new());
    }
    if let Some(PlanNode::Lateral { input, depth }) = self.plan.node(join.right).cloned() {
      return self.build_lateral_join(join, input, depth);
    }
    let left = self.build(join.left)?;
    // A `LEFT`, `SEMI`, or `ANTI SEMI` join whose right side is a primary-key
    // prefix lookup probes the inner table in deduplicated multi-range batches.
    // Only this orientation is valid: swapping sides would change semantics.
    let build_left = matches!(join.kind, AstJoinKind::Semi | AstJoinKind::AntiSemi)
      && self
        .reorder_report
        .as_deref()
        .is_some_and(|report| report.semi_build_left_li.contains(&join_id));
    let pk_kind = if build_left {
      None
    } else {
      match join.kind {
        AstJoinKind::Left => Some(JoinKind::Left),
        AstJoinKind::Semi => Some(JoinKind::Semi),
        AstJoinKind::AntiSemi => Some(JoinKind::Anti),
        _ => None,
      }
    };
    let unwrapped_filter_scan =
      if pk_kind.is_some() && join.on.is_some() && self.allow_pk_lookup(join_id) {
        self.unwrap_pk_lookup_filter_scan(join.right)
      } else {
        None
      };
    let (mut right, filter_pred_li) = match unwrapped_filter_scan {
      Some((scan_id, pred_li)) => (self.build(scan_id)?, pred_li),
      None => (self.build(join.right)?, Vec::new()),
    };
    let mut out_ty = left.schema().to_vec();
    if !join.kind.emits_left_only() && !join.kind.is_outer_semi() {
      out_ty.extend_from_slice(right.schema());
    } else if join.kind.is_outer_semi() {
      out_ty.push(SqlType::Bool);
    }
    if let Some(pk_kind) = pk_kind
      && let Some(on) = join.on
    {
      let plan_ref = PlanIr::as_ref(&self.plan);
      let mut conjunct_li = Vec::new();
      let mut stack = vec![on];
      while let Some(id) = stack.pop() {
        match plan_ref.expr.node(id) {
          Some(ExprNode::And(left, right)) => {
            stack.push(*right);
            stack.push(*left);
          }
          Some(_) => conjunct_li.push(id),
          None => return Err(Error::Invalid("join predicate is out of range")),
        }
      }
      let left_len = left.schema().len();
      let pk_out_ty = if matches!(pk_kind, JoinKind::Semi | JoinKind::Anti) {
        left.schema().to_vec()
      } else {
        combined_out_ty(&left, &right)
      };
      if self.allow_pk_lookup(join_id)
        && as_pk_lookup_target(&right).is_some()
        && let Some(mut pk_join) = self.try_build_pk_lookup_join(PkLookupBuildReq {
          inner: &right,
          inner_offset: left_len,
          outer_offset: 0,
          inner_only_li: &[],
          join_conjunct_li: &conjunct_li,
          swap_output: false,
          join_kind: pk_kind,
          out_ty: pk_out_ty,
        })?
      {
        if let Some(filter_pred) = self.combine_filter_pred_li(&filter_pred_li) {
          pk_join.inner_right_residual = match pk_join.inner_right_residual.take() {
            Some(existing) => Some(Predicate::And(vec![existing, filter_pred])),
            None => Some(filter_pred),
          };
        }
        return finish_pk_lookup_join(left, right, pk_join, pk_kind);
      }
    }
    if let Some(filter_pred) = self.combine_filter_pred_li(&filter_pred_li) {
      let right_out_ty = right.schema().to_vec();
      right = PhysExec::<B>::Filter(FilterExec::new(Box::new(right), filter_pred, right_out_ty));
    }
    let kind = match join.kind {
      AstJoinKind::Inner => JoinKind::Inner,
      AstJoinKind::Left => JoinKind::Left,
      AstJoinKind::Right => JoinKind::Right,
      AstJoinKind::Full => JoinKind::Full,
      AstJoinKind::Cross => JoinKind::Cross,
      AstJoinKind::Semi => JoinKind::Semi,
      AstJoinKind::AntiSemi => JoinKind::Anti,
      AstJoinKind::LeftOuterSemi | AstJoinKind::AntiLeftOuterSemi => {
        return Err(Error::Unsupported(
          "left outer semi hash join is not implemented",
        ));
      }
    };
    let ((build_key_li, probe_key_li), residual_li) = match join.on {
      Some(expr) => self.equi_key_li(&[expr], left.schema().len())?,
      None => ((Vec::new(), Vec::new()), Vec::new()),
    };
    let raw_residual = (!residual_li.is_empty())
      .then(|| Predicate::And(residual_li.iter().map(|e| self.pred(*e)).collect()));
    let semi_opt = (!build_left && matches!(join.kind, AstJoinKind::Semi | AstJoinKind::AntiSemi))
      .then(|| {
        self.try_build_semi_partial_agg(
          join.right,
          left.schema(),
          right.schema(),
          &build_key_li,
          &residual_li,
        )
      })
      .transpose()?
      .flatten();
    let (build_exec, probe_exec, build_keys, probe_keys, exec_kind, residual_pred) = if build_left {
      let left_len = left.schema().len();
      let right_len = right.schema().len();
      let mut col_map = Vec::with_capacity(left_len.saturating_add(right_len));
      for index in 0..left_len {
        col_map.push(
          u32::try_from(right_len.saturating_add(index))
            .map_err(|_| Error::Invalid("join width exceeds residual column map"))?,
        );
      }
      for index in 0..right_len {
        col_map.push(
          u32::try_from(index)
            .map_err(|_| Error::Invalid("join width exceeds residual column map"))?,
        );
      }
      let col_map = Rc::new(col_map);
      let residual_pred = raw_residual
        .map(|pred| self.remap_predicate_col_map(pred, Rc::clone(&col_map)));
      let flipped = match join.kind {
        AstJoinKind::Semi => JoinKind::RightSemi,
        AstJoinKind::AntiSemi => JoinKind::RightAnti,
        _ => kind,
      };
      (
        Box::new(left),
        Box::new(right),
        probe_key_li,
        build_key_li,
        flipped,
        residual_pred,
      )
    } else {
      let (build_exec, build_keys, residual_pred) =
        semi_opt.unwrap_or_else(|| (Box::new(right), build_key_li, raw_residual));
      (
        build_exec,
        Box::new(left),
        build_keys,
        probe_key_li,
        kind,
        residual_pred,
      )
    };
    let mut exec = HashJoinExec::new(
      build_exec,
      probe_exec,
      build_keys,
      probe_keys,
      exec_kind,
      out_ty,
    )
    .with_work_mem(self.spill_budget(HASH_JOIN_WORK_MEM))
    .with_spill(self.spill_manager(HASH_JOIN_WORK_MEM))
    .with_probe_spill(self.spill_manager(HASH_JOIN_WORK_MEM));
    if let Some(hint) = self
      .reorder_report
      .as_deref()
      .and_then(|report| report.runtime_filter_li.get(&join_id))
    {
      exec = exec.with_collation_is_binary(hint.collation_is_binary);
    }
    if let Some(pred) = residual_pred {
      exec = exec.with_residual(pred);
    }
    Ok(PhysExec::<B>::HashJoin(Box::new(exec)))
  }

  /// Remaps residual expression columns from `left || right` to `probe || build`.
  fn remap_predicate_col_map(
    &self,
    pred: Predicate,
    col_map: Rc<Vec<u32>>,
  ) -> Predicate {
    fn remap_scalar(expr: ScalarExpr, col_map: &Rc<Vec<u32>>) -> ScalarExpr {
      match expr {
        ScalarExpr::Col(col) => ScalarExpr::Col(
          col_map
            .get(col)
            .copied()
            .and_then(|mapped| usize::try_from(mapped).ok())
            .unwrap_or(col),
        ),
        ScalarExpr::Bound(mut bound) => {
          let mut slot = (*bound.slot).clone();
          slot.col_map = Some(Rc::clone(col_map));
          bound.slot = Rc::new(slot);
          ScalarExpr::Bound(bound)
        }
        ScalarExpr::ColOffset { inner, offset } => ScalarExpr::ColOffset {
          inner: Box::new(remap_scalar(*inner, col_map)),
          offset,
        },
        other => other,
      }
    }
    match pred {
      Predicate::Always(value) => Predicate::Always(value),
      Predicate::IsNull(expr) => Predicate::IsNull(remap_scalar(expr, &col_map)),
      Predicate::IsNotNull(expr) => Predicate::IsNotNull(remap_scalar(expr, &col_map)),
      Predicate::Eq(left, right) => {
        Predicate::Eq(remap_scalar(left, &col_map), remap_scalar(right, &col_map))
      }
      Predicate::Ne(left, right) => {
        Predicate::Ne(remap_scalar(left, &col_map), remap_scalar(right, &col_map))
      }
      Predicate::Lt(left, right) => {
        Predicate::Lt(remap_scalar(left, &col_map), remap_scalar(right, &col_map))
      }
      Predicate::Le(left, right) => {
        Predicate::Le(remap_scalar(left, &col_map), remap_scalar(right, &col_map))
      }
      Predicate::Gt(left, right) => {
        Predicate::Gt(remap_scalar(left, &col_map), remap_scalar(right, &col_map))
      }
      Predicate::Ge(left, right) => {
        Predicate::Ge(remap_scalar(left, &col_map), remap_scalar(right, &col_map))
      }
      Predicate::In {
        expr,
        value_li,
        negated,
      } => Predicate::In {
        expr: remap_scalar(expr, &col_map),
        value_li: value_li
          .into_iter()
          .map(|value| remap_scalar(value, &col_map))
          .collect(),
        negated,
      },
      Predicate::And(pred_li) => Predicate::And(
        pred_li
          .into_iter()
          .map(|pred| self.remap_predicate_col_map(pred, Rc::clone(&col_map)))
          .collect(),
      ),
      Predicate::Or(pred_li) => Predicate::Or(
        pred_li
          .into_iter()
          .map(|pred| self.remap_predicate_col_map(pred, Rc::clone(&col_map)))
          .collect(),
      ),
      Predicate::Not(inner) => {
        Predicate::Not(Box::new(self.remap_predicate_col_map(*inner, col_map)))
      }
      Predicate::Bound(expr) => Predicate::Bound(remap_scalar(expr, &col_map)),
    }
  }

  /// Builds an inner or cross join with an enclosing `WHERE` filter folded in,
  /// pushing left-only conjuncts down and promoting equi-join conjuncts into
  /// hash keys.
  fn build_join_with_filter(
    &mut self,
    join_id: PlanId,
    join: JoinNode,
    mut extra_pred_li: Vec<ExprId>,
  ) -> Result<PhysExec<B>> {
    if let Some(PlanNode::Lateral { input, depth }) = self.plan.node(join.right).cloned() {
      let mut exec = self.build_lateral_join(join, input, depth)?;
      if !extra_pred_li.is_empty() {
        let out_ty = exec.schema().to_vec();
        let pred_li = extra_pred_li
          .into_iter()
          .map(|expr| self.pred(expr))
          .collect();
        exec = PhysExec::<B>::Filter(FilterExec::new(
          Box::new(exec),
          Predicate::And(pred_li),
          out_ty,
        ));
      }
      return Ok(exec);
    }
    if let Some(on) = join.on {
      extra_pred_li.push(on);
    }
    let mut conjunct_li = Vec::new();
    {
      let plan_ref = PlanIr::as_ref(&self.plan);
      let mut stack = extra_pred_li;
      while let Some(id) = stack.pop() {
        match plan_ref.expr.node(id) {
          Some(ExprNode::And(left, right)) => {
            stack.push(*right);
            stack.push(*left);
          }
          Some(_) => conjunct_li.push(id),
          None => return Err(Error::Invalid("join predicate is out of range")),
        }
      }
    }

    let (left, join_conjunct_li) = if let Some(left_len) = self.plan_width(join.left)
      && let Some(PlanNode::Join(left_join)) = self.plan.node(join.left).cloned()
      && matches!(left_join.kind, AstJoinKind::Inner | AstJoinKind::Cross)
      && !matches!(
        self.plan.node(left_join.right),
        Some(PlanNode::Lateral { .. })
      ) {
      let (left_only_li, rest_li) = self.partition_left_conjunct_li(&conjunct_li, left_len);
      (
        self.build_join_with_filter(join.left, left_join, left_only_li)?,
        rest_li,
      )
    } else {
      let child = self.build(join.left)?;
      let left_len = child.schema().len();
      let (left_only_li, rest_li) = self.partition_left_conjunct_li(&conjunct_li, left_len);
      let left = if left_only_li.is_empty() {
        child
      } else {
        let out_ty = child.schema().to_vec();
        let pred_li = left_only_li
          .into_iter()
          .map(|expr| self.pred(expr))
          .collect();
        PhysExec::<B>::Filter(FilterExec::new(
          Box::new(child),
          Predicate::And(pred_li),
          out_ty,
        ))
      };
      (left, rest_li)
    };

    let mut right = self.build(join.right)?;
    let left_len = left.schema().len();
    let (right_only_li, join_conjunct_li) =
      self.partition_right_conjunct_li(&join_conjunct_li, left_len);
    let allow_pk = self.allow_pk_lookup(join_id);
    if allow_pk
      && as_pk_lookup_target(&right).is_some()
      && let Some(pk_join) = self.try_build_pk_lookup_join(PkLookupBuildReq {
        inner: &right,
        inner_offset: left_len,
        outer_offset: 0,
        inner_only_li: &right_only_li,
        join_conjunct_li: &join_conjunct_li,
        swap_output: false,
        join_kind: JoinKind::Inner,
        out_ty: combined_out_ty(&left, &right),
      })?
    {
      return finish_pk_lookup_join(left, right, pk_join, JoinKind::Inner);
    }
    if !right_only_li.is_empty() {
      let out_ty = right.schema().to_vec();
      let pred_li = right_only_li
        .iter()
        .map(|expr| Predicate::col_offset(self.expr(*expr), left_len))
        .collect();
      right = PhysExec::<B>::Filter(FilterExec::new(
        Box::new(right),
        Predicate::And(pred_li),
        out_ty,
      ));
    }
    if allow_pk
      && as_pk_lookup_target(&left).is_some()
      && let Some(pk_join) = self.try_build_pk_lookup_join(PkLookupBuildReq {
        inner: &left,
        inner_offset: 0,
        outer_offset: left_len,
        inner_only_li: &[],
        join_conjunct_li: &join_conjunct_li,
        swap_output: true,
        join_kind: JoinKind::Inner,
        out_ty: combined_out_ty(&left, &right),
      })?
    {
      return finish_pk_lookup_join(right, left, pk_join, JoinKind::Inner);
    }
    let mut out_ty = left.schema().to_vec();
    if !join.kind.emits_left_only() && !join.kind.is_outer_semi() {
      out_ty.extend_from_slice(right.schema());
    } else if join.kind.is_outer_semi() {
      out_ty.push(SqlType::Bool);
    }
    let ((build_key_li, probe_key_li), residual_li) =
      self.equi_key_li(&join_conjunct_li, left_len)?;
    let kind = if !build_key_li.is_empty() || !residual_li.is_empty() {
      JoinKind::Inner
    } else {
      match join.kind {
        AstJoinKind::Inner => JoinKind::Inner,
        AstJoinKind::Cross => JoinKind::Cross,
        _ => JoinKind::Inner,
      }
    };
    let mut exec = HashJoinExec::new(
      Box::new(right),
      Box::new(left),
      build_key_li,
      probe_key_li,
      kind,
      out_ty,
    )
    .with_work_mem(self.spill_budget(HASH_JOIN_WORK_MEM))
    .with_spill(self.spill_manager(HASH_JOIN_WORK_MEM))
    .with_probe_spill(self.spill_manager(HASH_JOIN_WORK_MEM));
    if let Some(hint) = self
      .reorder_report
      .as_deref()
      .and_then(|report| report.runtime_filter_li.get(&join_id))
    {
      exec = exec.with_collation_is_binary(hint.collation_is_binary);
    }
    if !residual_li.is_empty() {
      let pred_li = residual_li.iter().map(|expr| self.pred(*expr)).collect();
      exec = exec.with_residual(Predicate::And(pred_li));
    }
    Ok(PhysExec::<B>::HashJoin(Box::new(exec)))
  }
}
