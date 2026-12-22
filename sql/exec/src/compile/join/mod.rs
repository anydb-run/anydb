/// Default memory budget of one window partition.
const WINDOW_WORK_MEM: usize = 64 * 1024 * 1024;

impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvStore> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  fn build_window(&mut self, window: WindowNode) -> Result<PhysExec<B>> {
    let child = self.build(window.input)?;
    let out_ty = child.schema().to_vec();
    let plan_ref = PlanIr::as_ref(&self.plan);
    let window_ref_li = plan_ref
      .window_ref_li
      .get(window.window_li.start as usize..window.window_li.end as usize)
      .ok_or(Error::Invalid("window range is out of range"))?
      .to_vec();
    let mut item_li = Vec::with_capacity(window_ref_li.len());
    for index in &window_ref_li {
      item_li.push(
        plan_ref
          .window_item_li
          .get(*index as usize)
          .cloned()
          .ok_or(Error::Invalid("window item is out of range"))?,
      );
    }
    let mut spec_li = Vec::with_capacity(item_li.len());
    let mut result_ty = out_ty.clone();
    // A window over an aggregate reads the aggregate results from the columns
    // its input operator appends, not from the runtime aggregate lane.
    let lane = self.lane_info(window.input);
    for item in item_li {
      let partition_col_li = self.column_slot_li(item.partition_li.start, item.partition_li.end)?;
      let order_key_li = self.window_order_li(item.order_li.start, item.order_li.end)?;
      let frame = self.frame_spec(item.frame)?;
      if let Some(frame) = frame {
        // Only an offset `RANGE` frame inspects the ordering types.
        let order_ty_li = if frame.has_range_offset() {
          self.window_order_type_li(item.order_li.start, item.order_li.end)?
        } else {
          Vec::new()
        };
        validate_frame(frame, &order_key_li, &order_ty_li)?;
      }
      let (func, ty) = self.window_func(&item, &lane)?;
      let filter = item
        .filter
        .map(|expr| Predicate::Bound(self.window_arg(expr, &lane)));
      spec_li.push(WindowSpec {
        partition_col_li,
        order_key_li,
        func,
        filter,
        frame,
      });
      result_ty.push(ty);
    }
    let base = window.input_col_len as usize;
    let mut exec = PhysExec::<B>::Window(Box::new(
      WindowExec::new(Box::new(child), spec_li, base, result_ty)
        .with_dialect::<D>()
        .with_work_mem(self.spill_budget(WINDOW_WORK_MEM))
        .with_spill(self.spill_manager(WINDOW_WORK_MEM)),
    ));
    if let Some(qualify) = window.qualify {
      let pred = self.lane_pred(qualify, SlotLane::Window, base, window_ref_li);
      let corr_li = self.correlated_subquery_li(from_ref(&qualify));
      if corr_li.is_empty() {
        let out_ty = exec.schema().to_vec();
        exec = PhysExec::<B>::Filter(FilterExec::new(Box::new(exec), pred, out_ty));
      } else {
        exec = self.wrap_correlated_filter(exec, pred, corr_li)?;
      }
    }
    Ok(exec)
  }

  /// Lowers a join whose right input is a correlated `LATERAL` subplan.
  ///
  /// The subplan is compiled once against a shared slot cell that receives the
  /// current left row, so `Slot::OuterRef` resolves at evaluation time. Each
  /// iteration only resets the pipeline and replaces the cell contents.
  fn build_lateral_join(
    &mut self,
    join: JoinNode,
    right: PlanId,
    depth: u16,
  ) -> Result<PhysExec<B>> {
    if depth > 1 {
      return Err(Error::Unsupported("nested LATERAL binding"));
    }
    let kind = match join.kind {
      AstJoinKind::Inner => JoinKind::Inner,
      AstJoinKind::Left => JoinKind::Left,
      AstJoinKind::Cross => JoinKind::Cross,
      AstJoinKind::Right
      | AstJoinKind::Full
      | AstJoinKind::Semi
      | AstJoinKind::AntiSemi
      | AstJoinKind::LeftOuterSemi
      | AstJoinKind::AntiLeftOuterSemi => {
        return Err(Error::Unsupported(
          "LATERAL on the nullable side of an outer join",
        ));
      }
    };
    let left = self.build(join.left)?;
    let mut out_ty = left.schema().to_vec();
    let outer: OuterRowCell = Rc::new(RefCell::new(Vec::new()));
    let mut compiler = Compiler::<D, P, L, B>::with_outer(
      Rc::clone(&self.plan),
      Rc::clone(&self.leaf),
      Rc::clone(&outer),
      SharedCfg {
        param_li: self.param_li.clone(),
        sys_host: self.sys_host.clone(),
        effect: self.effect.clone(),
        cte_state: self.cte_state.clone(),
        spill: SpillCfg {
          dir: self.spill_dir.clone(),
          work_mem: self.spill_work_mem,
          scan_stat: self.scan_stat.clone(),
        },
        sequence_state: self.sequence_state.clone(),
        reorder_report: self.reorder_report.clone(),
      },
    );
    let child = compiler.build(right)?;
    let child = compiler.wrap_subquery(right, child)?;
    let right_width = child.schema().len();
    out_ty.extend_from_slice(child.schema());
    let on = join.on.map(|expr| compiler.pred(expr));
    Ok(PhysExec::<B>::LateralJoin(Box::new(LateralJoinExec::new(
      Box::new(left),
      Box::new(child),
      on,
      outer,
      LateralJoinCfg {
        kind,
        out_ty,
        right_width,
      },
    ))))
  }

  /// Lowers a recursive CTE to work-table iteration.
  fn build_recursive(
    &mut self,
    seed: PlanId,
    step: PlanId,
    all: bool,
    id: PlanId,
  ) -> Result<PhysExec<B>> {
    let seed = self.build(seed)?;
    let out_ty = seed.schema().to_vec();
    let delta = Rc::new(RefCell::new(Vec::new()));
    let mut compiler = Compiler::<D, P, L, B>::with_recursive(
      Rc::clone(&self.plan),
      Rc::clone(&self.leaf),
      Rc::clone(&delta),
      id,
      out_ty.clone(),
      SharedCfg {
        param_li: self.param_li.clone(),
        sys_host: self.sys_host.clone(),
        effect: self.effect.clone(),
        cte_state: self.cte_state.clone(),
        spill: SpillCfg {
          dir: self.spill_dir.clone(),
          work_mem: self.spill_work_mem,
          scan_stat: self.scan_stat.clone(),
        },
        sequence_state: self.sequence_state.clone(),
        reorder_report: self.reorder_report.clone(),
      },
    );
    let child = compiler.build(step)?;
    let child = compiler.wrap_subquery(step, child)?;
    Ok(PhysExec::<B>::RecursiveCte(Box::new(
      RecursiveCteExec::new(Box::new(seed), Box::new(child), all, out_ty, delta),
    )))
  }

  /// Whether the planner selected primary-key lookup join for `join_id`.
  fn allow_pk_lookup(&self, join_id: PlanId) -> bool {
    match self.reorder_report.as_deref() {
      Some(report) if report.join_kind_li.contains_key(&join_id) => {
        report.index_join_li.contains(&join_id)
      }
      _ => true,
    }
  }

  /// Unwraps one or more pure `Filter` nodes over a plain `Scan` for PK lookup.
  ///
  /// Returns `(scan_id, filter_pred_li)` ordered bottom-up so evaluation order
  /// matches the original stacked `FilterExec` pipeline.
  fn unwrap_pk_lookup_filter_scan(&self, mut id: PlanId) -> Option<(PlanId, Vec<ExprId>)> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut filter_pred_li = Vec::new();
    let mut steps = 0usize;
    while steps < self.plan.node_li.len() {
      steps = steps.saturating_add(1);
      if self.plan.cte_of(id).is_some_and(|cte| cte.materialized)
        || self.plan.hierarchy_of(id).is_some()
        || self.plan.sequence_of(id).is_some()
        || self.prebuilt_leaf.contains_key(&id)
      {
        return None;
      }
      match self.plan.node(id)? {
        PlanNode::Filter { input, pred } => {
          let has_sub_or_outer = walk_expr_slot(
            &plan_ref,
            *pred,
            |_| false,
            |entry| matches!(entry, Slot::Subquery(_) | Slot::OuterRef(_)),
          );
          if has_sub_or_outer || plan_ref.is_set_returning(*pred) {
            return None;
          }
          filter_pred_li.push(*pred);
          id = *input;
        }
        PlanNode::Scan(_) if self.plan.sample_of(id).is_none() => {
          if filter_pred_li.is_empty() {
            return None;
          }
          filter_pred_li.reverse();
          return Some((id, filter_pred_li));
        }
        _ => return None,
      }
    }
    None
  }

  /// Combines inner-local filter expressions into a single conjunction predicate.
  fn combine_filter_pred_li(&self, filter_pred_li: &[ExprId]) -> Option<Predicate> {
    match filter_pred_li {
      [] => None,
      [single] => Some(self.pred(*single)),
      many => Some(Predicate::And(
        many.iter().map(|expr| self.pred(*expr)).collect(),
      )),
    }
  }
}

include!("hash.rs");
include!("key.rs");
