// Plan node lowering into physical operators.

/// Default memory budget of one set operation.
const SETOP_WORK_MEM: usize = 64 * 1024 * 1024;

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
          let exec = self.build_join_with_filter(input, join, vec![pred])?;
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
              reference.kind == SubqueryKind::Scalar && plan_uses_outer(&plan_ref, reference.plan)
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
        let exec = self.build_join(id, join)?;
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
        Ok(PhysExec::<B>::SetOp(Box::new(
          SetOpExec::new(left, right, op, all, out_ty)
            .with_work_mem(self.spill_budget(SETOP_WORK_MEM))
            .with_spill(self.spill_manager(SETOP_WORK_MEM)),
        )))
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
}
