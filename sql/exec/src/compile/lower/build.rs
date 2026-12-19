// Plan node lowering into physical operators.


impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  fn build(&mut self, id: PlanId) -> Result<PhysExec<B>> {
    if let Some(out_ty) = self
      .plan
      .cte_of(id)
      .filter(|cte| cte.materialized)
      .map(|cte| cte.out_ty.clone())
    {
      let state = self
        .cte_state
        .entry(id)
        .or_insert_with(|| Rc::new(RefCell::new(None)))
        .clone();
      // Every reference carries the producer so whichever side pulls first
      // materializes the rows; later references replay the shared buffer.
      let inner = Some(Box::new(self.build_raw(id)?));
      return Ok(PhysExec::<B>::Cte(CteExec::new(inner, state, out_ty)));
    }
    self.build_raw(id)
  }

  fn build_raw(&mut self, id: PlanId) -> Result<PhysExec<B>> {
    // Dialect side tables replace the carrier node before ordinary lowering.
    if let Some(hierarchy) = self.plan.hierarchy_of(id).cloned() {
      return self.build_hierarchy_exec(&hierarchy);
    }
    if let Some(sequence) = self.plan.sequence_of(id).cloned() {
      return self.build_sequence_exec(&sequence);
    }
    // Non-recursive CTE references reuse the CTE plan directly, so detect a
    // data-modifying root before any ordinary lowering.
    if let Some(out_ty) = self
      .plan
      .dml_cte_li
      .iter()
      .find_map(|(cte_id, ty_li)| (*cte_id == id).then(|| ty_li.clone()))
    {
      let state = {
        let entry = self
          .cte_state
          .entry(id)
          .or_insert_with(|| Rc::new(RefCell::new(None)));
        Rc::clone(entry)
      };
      if state.borrow().is_none() {
        return Err(Error::Unsupported(
          "data-modifying CTE was not executed before the main query",
        ));
      }
      return Ok(PhysExec::<B>::Cte(CteExec::new(None, state, out_ty)));
    }
    if self.recursive_id == Some(id) {
      let delta = self
        .delta
        .clone()
        .ok_or(Error::Invalid("recursive work table is missing"))?;
      return Ok(PhysExec::<B>::Delta(DeltaExec::new(
        delta,
        self.recursive_ty.clone(),
      )));
    }
    if let Some(exec) = self.prebuilt_leaf.remove(&id) {
      return Ok(exec);
    }
    let node = self
      .plan
      .node(id)
      .cloned()
      .ok_or(Error::UnresolvedSlot("plan node"))?;
    match node {
      PlanNode::SingleRow => Ok(PhysExec::<B>::SingleRow(SingleRowExec::new(Vec::new()))),
      PlanNode::Values(node) => {
        let plan = PlanIr::as_ref(&self.plan);
        let expr_li = plan
          .expr_ref_li
          .get(node.item_li.start as usize..node.item_li.end as usize)
          .ok_or(Error::Invalid("VALUES range is out of range"))?;
        let col_len = node.col_len as usize;
        let out_ty: Vec<SqlType> = expr_li
          .iter()
          .take(col_len)
          .map(|expr| plan.expr_ty(*expr).sql_type)
          .collect();
        let mut expr_row_li: Vec<Vec<ScalarExpr>> = Vec::new();
        for row in expr_li.chunks(col_len.max(1)) {
          let mut out = Vec::with_capacity(row.len());
          for expr in row {
            out.push(self.expr(*expr));
          }
          expr_row_li.push(out);
        }
        Ok(PhysExec::<B>::Values(ValuesExec::from_expr_li(
          out_ty,
          expr_row_li,
        )))
      }
      PlanNode::Filter { input, pred } => {
        if self.correlated_subquery_li(&[pred]).is_empty()
          && let Some(PlanNode::Join(join)) = self.plan.node(input).cloned()
          && matches!(join.kind, AstJoinKind::Inner | AstJoinKind::Cross)
          && !matches!(self.plan.node(join.right), Some(PlanNode::Lateral { .. }))
        {
          let exec = self.build_join_with_filter(join, vec![pred])?;
          return Ok(self.apply_join_build_proj(exec, input));
        }
        if !self.correlated_subquery_li(&[pred]).is_empty() {
          let plan_rc = Rc::clone(&self.plan);
          let plan_ref = PlanIr::as_ref(&plan_rc);
          let mut pre_li = Vec::new();
          let mut corr_expr_li = Vec::new();
          for expr in conjunct_li(&plan_ref, pred) {
            if self.correlated_subquery_li(&[expr]).is_empty() && !expr_uses_outer(&plan_ref, expr)
            {
              pre_li.push(expr);
            } else {
              corr_expr_li.push(expr);
            }
          }
          let mut child = self.build(input)?;
          let out_ty = child.schema().to_vec();
          if !pre_li.is_empty() {
            let pred_li = pre_li.iter().map(|&expr| self.pred(expr)).collect();
            child = PhysExec::<B>::Filter(FilterExec::new(
              Box::new(child),
              Predicate::And(pred_li),
              out_ty.clone(),
            ));
          }
          // Row-level filters such as an uncorrelated IN or an EXISTS must
          // run before a correlated scalar aggregate collects outer keys.
          // Otherwise the aggregate computes groups for every scanned row
          // and only then discards rows the other conjunct would reject.
          let mut pre_corr_expr_li = Vec::new();
          let mut scalar_expr_li = Vec::new();
          for &expr in &corr_expr_li {
            let scalar_corr = expr_subquery_li(&plan_ref, expr).iter().any(|reference| {
              reference.kind == SubqueryKind::Scalar
                && plan_uses_outer(&plan_ref, reference.plan)
            });
            if scalar_corr {
              scalar_expr_li.push(expr);
            } else {
              pre_corr_expr_li.push(expr);
            }
          }
          if !pre_corr_expr_li.is_empty() && !scalar_expr_li.is_empty() {
            let pre_corr_li = self.correlated_subquery_li(&pre_corr_expr_li);
            let (pre_plan_li, pre_outer) = self.build_correlated_plan_li(&pre_corr_li)?;
            let mut pre_pred_li = pre_corr_expr_li
              .iter()
              .map(|&expr| self.pred(expr))
              .collect::<Vec<_>>();
            let pre_pred = match pre_pred_li.len() {
              0 => return Err(Error::Invalid("correlated filter has no conjunct")),
              1 => pre_pred_li.remove(0),
              _ => Predicate::And(pre_pred_li),
            };
            let pre_out_ty = child.schema().to_vec();
            child = PhysExec::<B>::CorrelatedSubquery(Box::new(CorrelatedSubqueryExec::new(
              CorrelatedSubquerySpec {
                out_ty: pre_out_ty,
                input: Box::new(child),
                mode: CorrelatedMode::Filter(Box::new(pre_pred)),
                plan_li: pre_plan_li,
                outer: pre_outer,
                parent_outer: self.outer_shared.clone(),
                subquery: Rc::clone(&self.subquery_shared),
              },
            )));
            corr_expr_li = scalar_expr_li;
          }
          let corr_li = self.correlated_subquery_li(&corr_expr_li);
          let (plan_li, outer) = self.build_correlated_plan_li(&corr_li)?;
          let mut pred_li = corr_expr_li
            .iter()
            .map(|&expr| self.pred(expr))
            .collect::<Vec<_>>();
          let corr_pred = match pred_li.len() {
            0 => return Err(Error::Invalid("correlated filter has no conjunct")),
            1 => pred_li.remove(0),
            _ => Predicate::And(pred_li),
          };
          return Ok(PhysExec::<B>::CorrelatedSubquery(Box::new(
            CorrelatedSubqueryExec::new(CorrelatedSubquerySpec {
              out_ty,
              input: Box::new(child),
              mode: CorrelatedMode::Filter(Box::new(corr_pred)),
              plan_li,
              outer,
              parent_outer: self.outer_shared.clone(),
              subquery: Rc::clone(&self.subquery_shared),
            }),
          )));
        }
        let child = self.build(input)?;
        let out_ty = child.schema().to_vec();
        Ok(PhysExec::<B>::Filter(FilterExec::new(
          Box::new(child),
          self.pred(pred),
          out_ty,
        )))
      }
      PlanNode::Project { input, item_li } => {
        let child = self.build(input)?;
        let plan_ref = PlanIr::as_ref(&self.plan);
        let item_slice = plan_ref
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
          .ok_or(Error::Invalid("projection range is out of range"))?
          .to_vec();
        let out_ty = self.item_out_ty(&item_slice);
        let lane = self.lane_info(input);
        let proj_expr_li: Vec<ExprId> = item_slice.iter().map(|item| item.expr).collect();
        let corr_li = self.correlated_subquery_li(&proj_expr_li);
        let expr_li: Vec<ScalarExpr> = item_slice
          .iter()
          .map(|item| {
            let expr = self.project_expr(item.expr);
            if expr.unnest_arg().is_some() {
              // A set-returning projection never reads aggregate lanes; the
              // projection operator expands it before any lane is appended.
              return expr;
            }
            match &lane {
              Some((lane, base, index_li)) => {
                ScalarExpr::lane_bound(expr, *lane, *base, index_li.clone())
              }
              None => expr,
            }
          })
          .collect();
        if !corr_li.is_empty() {
          let (plan_li, outer) = self.build_correlated_plan_li(&corr_li)?;
          return Ok(PhysExec::<B>::CorrelatedSubquery(Box::new(
            CorrelatedSubqueryExec::new(CorrelatedSubquerySpec {
              out_ty,
              input: Box::new(child),
              mode: CorrelatedMode::Project(expr_li),
              plan_li,
              outer,
              parent_outer: self.outer_shared.clone(),
              subquery: Rc::clone(&self.subquery_shared),
            }),
          )));
        }
        Ok(PhysExec::<B>::Project(ProjectExec::new(
          Box::new(child),
          expr_li,
          out_ty,
        )))
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
        ties,
      } => {
        let tie_key_li = if let Some(range) = ties {
          let plan_ref = PlanIr::as_ref(&self.plan);
          let key_slice = plan_ref
            .sort_key_li
            .get(range.start as usize..range.end as usize)
            .ok_or(Error::Invalid("tie sort key range is out of range"))?
            .to_vec();
          if key_slice.is_empty() {
            return Err(Error::Invalid("WITH TIES requires an ORDER BY key"));
          }
          let mut spec_li = Vec::with_capacity(key_slice.len());
          for key in key_slice {
            spec_li.push(self.sort_key_spec(key)?);
          }
          Some(spec_li)
        } else {
          None
        };
        let limit = match limit {
          Some(expr) => match self.int_const_opt(expr)? {
            Some(value) => usize::try_from(value)
              .map_err(|_| Error::InvalidLimit("LIMIT must not be negative"))?,
            None if tie_key_li.is_some() => {
              return Err(Error::InvalidLimit(
                "row count cannot be null in FETCH FIRST ... WITH TIES clause",
              ));
            }
            None => usize::MAX,
          },
          None if tie_key_li.is_some() => {
            return Err(Error::InvalidLimit(
              "row count cannot be null in FETCH FIRST ... WITH TIES clause",
            ));
          }
          None => usize::MAX,
        };
        let offset = match offset {
          Some(expr) => match self.int_const_opt(expr)? {
            Some(value) => usize::try_from(value)
              .map_err(|_| Error::InvalidOffset("OFFSET must not be negative"))?,
            None => 0,
          },
          None => 0,
        };
        // `LIMIT n OFFSET m` directly above a sort becomes a bounded top-(n+m)
        // heap; the offset is skipped afterwards without holding more rows.
        if tie_key_li.is_none()
          && limit != usize::MAX
          && let Some(PlanNode::Sort {
            input: sort_input,
            key_li,
          }) = self.plan.node(input).cloned()
        {
          let key_slice = PlanIr::as_ref(&self.plan)
            .sort_key_li
            .get(key_li.start as usize..key_li.end as usize)
            .ok_or(Error::Invalid("sort range is out of range"))?
            .to_vec();
          let contract = {
            let plan_ref = PlanIr::as_ref(&self.plan);
            resolve_sort(&plan_ref, sort_input, &key_slice, &|dir| {
              default_null_order::<D>(dir)
            })
          };
          if let Some(contract) = contract
            && self.runtime_ordered_input(&contract)?
          {
            let child = self.build(sort_input)?;
            let out_ty = child.schema().to_vec();
            return Ok(PhysExec::<B>::Limit(LimitExec::new(
              Box::new(child),
              out_ty,
              limit,
              offset,
            )));
          }
          let child = self.build(sort_input)?;
          let out_ty = child.schema().to_vec();
          let mut spec_li = Vec::with_capacity(key_slice.len());
          for key in key_slice {
            spec_li.push(self.sort_key_spec(key)?);
          }
          let top = limit.saturating_add(offset);
          let sort = PhysExec::<B>::Sort(Box::new(
            SortedExec::new(Box::new(child), out_ty.clone(), spec_li)
              .with_dialect::<D>()
              .with_limit(top)
              .with_work_mem(self.spill_budget(SORT_WORK_MEM)),
          ));
          if offset == 0 {
            return Ok(sort);
          }
          return Ok(PhysExec::<B>::Limit(LimitExec::new(
            Box::new(sort),
            out_ty,
            limit,
            offset,
          )));
        }
        let child = self.build(input)?;
        let out_ty = child.schema().to_vec();
        let mut exec = LimitExec::new(Box::new(child), out_ty, limit, offset);
        if let Some(tie_key_li) = tie_key_li {
          exec = exec.with_ties(tie_key_li);
        }
        Ok(PhysExec::<B>::Limit(exec))
      }
      PlanNode::Distinct { input, on_li } => {
        let child = self.build(input)?;
        let out_ty = child.schema().to_vec();
        let key_col_li = if on_li.start == on_li.end {
          (0..out_ty.len()).collect()
        } else {
          self.column_slot_li(on_li.start, on_li.end)?
        };
        Ok(PhysExec::<B>::Distinct(Box::new(
          DistinctExec::new(Box::new(child), out_ty, key_col_li)
            .with_work_mem(self.spill_budget(DISTINCT_WORK_MEM))
            .with_spill(self.spill_manager(DISTINCT_WORK_MEM)),
        )))
      }
      PlanNode::Sort { input, key_li } => {
        let key_slice = PlanIr::as_ref(&self.plan)
          .sort_key_li
          .get(key_li.start as usize..key_li.end as usize)
          .ok_or(Error::Invalid("sort range is out of range"))?
          .to_vec();
        let contract = {
          let plan_ref = PlanIr::as_ref(&self.plan);
          resolve_sort(&plan_ref, input, &key_slice, &|dir| {
            default_null_order::<D>(dir)
          })
        };
        if let Some(contract) = contract
          && self.runtime_ordered_input(&contract)?
        {
          return self.build(input);
        }
        let child = self.build(input)?;
        let out_ty = child.schema().to_vec();
        let mut spec_li = Vec::with_capacity(key_slice.len());
        for key in key_slice {
          spec_li.push(self.sort_key_spec(key)?);
        }
        Ok(PhysExec::<B>::Sort(Box::new(
          SortedExec::new(Box::new(child), out_ty, spec_li)
            .with_dialect::<D>()
            .with_work_mem(self.spill_budget(SORT_WORK_MEM))
            .with_spill(self.spill_manager(SORT_WORK_MEM)),
        )))
      }
      PlanNode::Aggregate(agg) => self.build_aggregate(*agg),
      PlanNode::Window(window) => self.build_window(window),
      PlanNode::Join(join) => {
        let exec = self.build_join(join)?;
        Ok(self.apply_join_build_proj(exec, id))
      }
      PlanNode::SetOp {
        op,
        all,
        left,
        right,
      } => {
        let recursive_ref = PlanIr::as_ref(&self.plan).recursive_cte_ref(id);
        if let Some(reference) = recursive_ref {
          return self.build_recursive(left, right, all, reference);
        }
        let left = Box::new(self.build(left)?);
        let right = Box::new(self.build(right)?);
        let out_ty = left.schema().to_vec();
        Ok(PhysExec::<B>::SetOp(Box::new(SetOpExec::new(
          left, right, op, all, out_ty,
        ))))
      }
      PlanNode::Lateral { input, .. } => self.build(input),
      PlanNode::CteRef(inner) => {
        // A recursive CTE points back at itself, so lower it to a work-table
        // iteration instead of walking the cyclic plan graph.
        if let Some(PlanNode::SetOp {
          op: SetOpKind::Union,
          all,
          left,
          right,
        }) = self.plan.node(inner).cloned()
          && subtree_contains(&self.plan, right, id)
        {
          return self.build_recursive(left, right, all, id);
        }
        // A data-modifying CTE runs once in the session before the main
        // query; every reference replays the same buffered `RETURNING` rows.
        if let Some(out_ty) = self
          .plan
          .dml_cte_li
          .iter()
          .find_map(|(cte_id, ty_li)| (*cte_id == inner).then(|| ty_li.clone()))
        {
          let state = {
            let entry = self
              .cte_state
              .entry(inner)
              .or_insert_with(|| Rc::new(RefCell::new(None)));
            Rc::clone(entry)
          };
          let child = if state.borrow().is_some() {
            None
          } else {
            Some(Box::new(self.build(inner)?))
          };
          return Ok(PhysExec::<B>::Cte(CteExec::new(child, state, out_ty)));
        }
        self.build(inner)
      }
      PlanNode::Scan(scan) if self.plan.sample_of(id).is_some() => {
        let sample = self
          .plan
          .sample_of(id)
          .cloned()
          .ok_or(Error::Invalid("TABLESAMPLE plan vanished from its scan"))?;
        self.build_sample(&scan, &sample)
      }
      _ => {
        let plan = Rc::clone(&self.plan);
        let plan_ref = PlanIr::as_ref(&plan);
        let is_dml = matches!(
          self.plan.node(id),
          Some(
            PlanNode::Insert(_) | PlanNode::Update(_) | PlanNode::Delete(_) | PlanNode::Merge(_)
          )
        );
        if is_dml {
          // A DML clause bound its target row as depth-1 `OuterRef`s, so the
          // leaf receives the per-row plans instead of pre-evaluating them.
          let dml_correlated = self.build_dml_correlated(id)?;
          return self
            .leaf
            .borrow_mut()
            .build_leaf_with_ctx(
              &plan_ref,
              id,
              LeafBuildCtx {
                outer: self.outer_shared.as_ref(),
                subquery_shared: &self.subquery_shared,
                dml_correlated,
              },
            )?
            .map(PhysExec::<B>::from)
            .ok_or(Error::Unsupported("plan node needs a storage leaf"));
        }
        let built = self
          .leaf
          .borrow_mut()
          .build_leaf_with_outer(&plan_ref, id, self.outer_shared.as_ref())?
          .map(PhysExec::<B>::from)
          .ok_or(Error::Unsupported("plan node needs a storage leaf"))?;
        if let Some(merge_plan) = self.plan.index_merge_of(id).cloned()
          && let PhysExec::<B>::Scan(scan_box) = built
        {
          match *scan_box {
            ScanExec::Table(table_scan) => {
              let work_mem = self.spill_budget(HASH_JOIN_WORK_MEM);
              if let Some((store, txn, projection, residual, out_ty)) =
                table_scan.into_index_merge_part()
              {
                let mut exec =
                  IndexMergeExec::from_plan(store, txn, &merge_plan, projection, out_ty)?
                    .with_work_mem(work_mem);
                if let Some(pred) = residual {
                  exec = exec.with_residual(pred);
                }
                return Ok(PhysExec::<B>::Scan(Box::new(ScanExec::IndexMerge(exec))));
              }
              return Err(Error::Unsupported(
                "index merge scan requires an unlocked single-table scan",
              ));
            }
            other => return Ok(PhysExec::<B>::Scan(Box::new(other))),
          }
        }
        Ok(built)
      }
    }
  }

  /// Applies the parent's demanded build columns to a lowered hash join.
  fn apply_join_build_proj(&self, exec: PhysExec<B>, join_id: PlanId) -> PhysExec<B> {
    let PhysExec::HashJoin(mut join) = exec else {
      return exec;
    };
    if let Some(col_li) = self.join_build_col_li(join_id) {
      join.set_build_output_col_li(col_li);
    }
    PhysExec::HashJoin(join)
  }

  /// Computes the build-side output columns actually read by the join's parent.
  fn join_build_col_li(&self, target: PlanId) -> Option<Vec<usize>> {
    let plan_rc = Rc::clone(&self.plan);
    let plan_ref = PlanIr::as_ref(&plan_rc);
    let node_cnt = plan_ref.node_li.len();
    if target.index() >= node_cnt {
      return None;
    }
    let mut req: Vec<Vec<bool>> = vec![Vec::new(); node_cnt];
    let mut inited = vec![false; node_cnt];
    let mut queue: Vec<PlanId> = Vec::new();
    let root_width = self.plan_node_width(plan_ref.root)?;
    push_plan_req(
      &mut req,
      &mut inited,
      &mut queue,
      plan_ref.root,
      &vec![true; root_width],
    )?;
    for slot in plan_ref.slot_li {
      if let Slot::Subquery(sub) = slot
        && let Some(width) = self.plan_node_width(sub.plan)
      {
        push_plan_req(
          &mut req,
          &mut inited,
          &mut queue,
          sub.plan,
          &vec![true; width],
        )?;
      }
    }
    for cte in plan_ref.cte_li {
      push_plan_req(
        &mut req,
        &mut inited,
        &mut queue,
        cte.body,
        &vec![true; cte.out_ty.len()],
      )?;
    }
    for (root, ty_li) in plan_ref.dml_cte_li {
      push_plan_req(
        &mut req,
        &mut inited,
        &mut queue,
        *root,
        &vec![true; ty_li.len()],
      )?;
    }
    while let Some(id) = queue.pop() {
      let Some(node) = plan_ref.node(id).cloned() else {
        continue;
      };
      let cur = req[id.index()].clone();
      match node {
        PlanNode::Filter { input, pred } => {
          let width = self.plan_node_width(input)?;
          if cur.len() != width {
            return None;
          }
          let mut bits = cur;
          if !mark_plan_expr_required(&plan_ref, pred, &mut bits) {
            bits.fill(true);
          }
          push_plan_req(&mut req, &mut inited, &mut queue, input, &bits)?;
        }
        PlanNode::Project { input, item_li } => {
          let width = self.plan_node_width(input)?;
          let mut bits = vec![false; width];
          let item_slice = plan_ref
            .project_item_li
            .get(item_li.start as usize..item_li.end as usize)?;
          for (slot, item) in item_slice.iter().enumerate() {
            let needed = cur.get(slot).copied().unwrap_or(false)
              || plan_ref
                .expr_set_returning_li
                .get(item.expr.index())
                .copied()
                .unwrap_or(false)
              || matches!(
                plan_ref.expr.node(item.expr),
                Some(ExprNode::FuncCall { id, .. })
                  if matches!(
                    id,
                    FuncId::Unnest
                      | FuncId::GenerateSubscripts
                      | FuncId::JsonbArrayElements
                      | FuncId::JsonbArrayElementsText
                      | FuncId::JsonArrayElements
                      | FuncId::JsonArrayElementsText
                      | FuncId::JsonObjectKeys
                      | FuncId::JsonbObjectKeys
                  )
              );
            if needed && !mark_plan_expr_required(&plan_ref, item.expr, &mut bits) {
              bits.fill(true);
            }
          }
          push_plan_req(&mut req, &mut inited, &mut queue, input, &bits)?;
        }
        PlanNode::Join(join) => {
          let left_width = self.plan_node_width(join.left)?;
          let right_width = self.plan_node_width(join.right)?;
          if cur.len() != left_width.saturating_add(right_width) {
            return None;
          }
          let mut combined = cur;
          if let Some(on) = join.on
            && !mark_plan_expr_required(&plan_ref, on, &mut combined)
          {
            combined.fill(true);
          }
          // A `LATERAL` right child reads the join's left row through
          // `OuterRef` slots that the top-down demand walk cannot follow, so
          // keep every left output column available to its subplan.
          if matches!(plan_ref.node(join.right), Some(PlanNode::Lateral { .. })) {
            combined[..left_width].fill(true);
          }
          push_plan_req(
            &mut req,
            &mut inited,
            &mut queue,
            join.left,
            &combined[..left_width],
          )?;
          push_plan_req(
            &mut req,
            &mut inited,
            &mut queue,
            join.right,
            &combined[left_width..],
          )?;
        }
        PlanNode::Aggregate(agg) => {
          let width = self.plan_node_width(agg.input)?;
          let mut bits = vec![false; width];
          let group_li = plan_ref
            .expr_ref_li
            .get(agg.group_li.start as usize..agg.group_li.end as usize)?;
          let mut exact = group_li
            .iter()
            .all(|&expr| mark_plan_expr_required(&plan_ref, expr, &mut bits));
          let agg_ref_li = plan_ref
            .agg_ref_li
            .get(agg.agg_li.start as usize..agg.agg_li.end as usize)?;
          for &agg_idx in agg_ref_li {
            let Some(item) = plan_ref.agg_item_li.get(agg_idx as usize) else {
              exact = false;
              break;
            };
            for expr in [item.arg, item.delim, item.filter].into_iter().flatten() {
              exact &= mark_plan_expr_required(&plan_ref, expr, &mut bits);
            }
            let order_li = plan_ref
              .sort_key_li
              .get(item.order_li.start as usize..item.order_li.end as usize);
            let Some(order_li) = order_li else {
              exact = false;
              break;
            };
            for key in order_li {
              exact &= mark_plan_expr_required(&plan_ref, key.expr, &mut bits);
            }
          }
          if !exact {
            bits.fill(true);
          }
          push_plan_req(&mut req, &mut inited, &mut queue, agg.input, &bits)?;
        }
        PlanNode::Window(window) => {
          let width = self.plan_node_width(window.input)?;
          push_plan_req(
            &mut req,
            &mut inited,
            &mut queue,
            window.input,
            &vec![true; width],
          )?;
        }
        PlanNode::Sort { input, key_li } => {
          let width = self.plan_node_width(input)?;
          if cur.len() != width {
            return None;
          }
          let mut bits = cur;
          let key_slice = plan_ref
            .sort_key_li
            .get(key_li.start as usize..key_li.end as usize)?;
          for key in key_slice {
            if !mark_plan_expr_required(&plan_ref, key.expr, &mut bits) {
              bits.fill(true);
            }
          }
          push_plan_req(&mut req, &mut inited, &mut queue, input, &bits)?;
        }
        PlanNode::Limit {
          input, ties, ..
        } => {
          let width = self.plan_node_width(input)?;
          if cur.len() != width {
            return None;
          }
          let mut bits = cur;
          if let Some(ties) = ties {
            let key_slice = plan_ref
              .sort_key_li
              .get(ties.start as usize..ties.end as usize)?;
            for key in key_slice {
              if !mark_plan_expr_required(&plan_ref, key.expr, &mut bits) {
                bits.fill(true);
              }
            }
          }
          push_plan_req(&mut req, &mut inited, &mut queue, input, &bits)?;
        }
        PlanNode::Distinct { input, on_li } => {
          let width = self.plan_node_width(input)?;
          let mut bits = if on_li.start == on_li.end {
            vec![true; width]
          } else {
            if cur.len() != width {
              return None;
            }
            cur
          };
          if on_li.start != on_li.end {
            let on_slice = plan_ref
              .expr_ref_li
              .get(on_li.start as usize..on_li.end as usize)?;
            for &expr in on_slice {
              if !mark_plan_expr_required(&plan_ref, expr, &mut bits) {
                bits.fill(true);
              }
            }
          }
          push_plan_req(&mut req, &mut inited, &mut queue, input, &bits)?;
        }
        PlanNode::SetOp { left, right, .. } => {
          let left_width = self.plan_node_width(left)?;
          let right_width = self.plan_node_width(right)?;
          let left_bits = if cur.len() == left_width {
            cur.clone()
          } else {
            vec![true; left_width]
          };
          let right_bits = if cur.len() == right_width {
            cur
          } else {
            vec![true; right_width]
          };
          push_plan_req(&mut req, &mut inited, &mut queue, left, &left_bits)?;
          push_plan_req(&mut req, &mut inited, &mut queue, right, &right_bits)?;
        }
        PlanNode::Lateral { input, .. } | PlanNode::CteRef(input) => {
          let width = self.plan_node_width(input)?;
          let bits = if cur.len() == width {
            cur
          } else {
            vec![true; width]
          };
          push_plan_req(&mut req, &mut inited, &mut queue, input, &bits)?;
        }
        _ => {}
      }
    }
    if !inited[target.index()] {
      return None;
    }
    let Some(PlanNode::Join(join)) = plan_ref.node(target) else {
      return None;
    };
    let left_width = self.plan_node_width(join.left)?;
    let right_width = self.plan_node_width(join.right)?;
    let bits = &req[target.index()];
    if bits.len() != left_width.saturating_add(right_width) {
      return None;
    }
    Some(
      bits[left_width..]
        .iter()
        .enumerate()
        .filter_map(|(col, need)| need.then_some(col))
        .collect(),
    )
  }

  /// Output width of one plan node, including view scans.
  fn plan_node_width(&self, id: PlanId) -> Option<usize> {
    if let Some(width) = self.plan_width(id) {
      return Some(width);
    }
    match self.plan.node(id)? {
      PlanNode::ViewScan(scan) => Some(scan.col_len as usize),
      PlanNode::SysViewScan(scan) => Some(scan.col_len as usize),
      _ => None,
    }
  }
}

/// Unions a required-column bitset into one node and queues it on change.
fn push_plan_req(
  req: &mut [Vec<bool>],
  inited: &mut [bool],
  queue: &mut Vec<PlanId>,
  id: PlanId,
  bits: &[bool],
) -> Option<()> {
  let idx = id.index();
  if idx >= req.len() {
    return None;
  }
  if !inited[idx] {
    req[idx] = bits.to_vec();
    inited[idx] = true;
    queue.push(id);
    return Some(());
  }
  if req[idx].len() != bits.len() {
    return None;
  }
  let mut changed = false;
  for (slot, bit) in req[idx].iter_mut().zip(bits) {
    if *bit && !*slot {
      *slot = true;
      changed = true;
    }
  }
  if changed {
    queue.push(id);
  }
  Some(())
}

/// Marks every column slot read by one plan expression.
fn mark_plan_expr_required(
  plan: &PlanRef<'_>,
  root: ExprId,
  req: &mut [bool],
) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      return false;
    };
    match node {
      ExprNode::Column(col) => match req.get_mut(*col as usize) {
        Some(slot) => *slot = true,
        None => return false,
      },
      ExprNode::Param(slot) => {
        if matches!(plan.slot_li.get(*slot as usize), Some(Slot::Subquery(_))) {
          return false;
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(args) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(args);
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(args) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(args);
        }
      }
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_)
      | ExprNode::SqlUdf(_) => {}
    }
  }
  true
}
