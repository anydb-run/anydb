impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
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
    if join.kind.emits_left_only() || join.kind.is_outer_semi() {
      return None;
    }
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
