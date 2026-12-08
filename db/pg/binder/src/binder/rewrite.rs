//! Post-aggregate expression rewriting.

use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{Error, Result, catalog::CatalogView};

use super::Binder;

impl<C: CatalogView> Binder<'_, C> {
  /// Rewrites a post-`Aggregate` expression so grouping keys read from the
  /// `[group_0, ..., group_{g-1}]` columns emitted by `AggregateExec`.
  pub(crate) fn rewrite_post_agg_expr(
    &mut self,
    id: ExprId,
    group_expr_li: &[ExprId],
  ) -> Result<ExprId> {
    if let Some(pos) = group_expr_li
      .iter()
      .position(|group| self.expr_eq(*group, id))
    {
      let slot = u32::try_from(pos).map_err(|_| Error::Internal("group slot exceeds u32"))?;
      return self.make_expr(ExprNode::Column(slot), self.ty_of(id));
    }
    let Some(node) = self.plan.expr_node_li.get(id.index()).cloned() else {
      return Ok(id);
    };
    let ty = self.ty_of(id);
    match node {
      ExprNode::Unary { op, arg } => {
        let new_arg = self.rewrite_post_agg_expr(arg, group_expr_li)?;
        if new_arg == arg {
          return Ok(id);
        }
        self.make_expr(ExprNode::Unary { op, arg: new_arg }, ty)
      }
      ExprNode::Not(arg) => {
        let new_arg = self.rewrite_post_agg_expr(arg, group_expr_li)?;
        if new_arg == arg {
          return Ok(id);
        }
        self.make_expr(ExprNode::Not(new_arg), ty)
      }
      ExprNode::Cast { arg, to, type_mod } => {
        let new_arg = self.rewrite_post_agg_expr(arg, group_expr_li)?;
        if new_arg == arg {
          return Ok(id);
        }
        self.make_expr(
          ExprNode::Cast {
            arg: new_arg,
            to,
            type_mod,
          },
          ty,
        )
      }
      ExprNode::Binary { op, left, right } => {
        let new_left = self.rewrite_post_agg_expr(left, group_expr_li)?;
        let new_right = self.rewrite_post_agg_expr(right, group_expr_li)?;
        if new_left == left && new_right == right {
          return Ok(id);
        }
        self.make_expr(
          ExprNode::Binary {
            op,
            left: new_left,
            right: new_right,
          },
          ty,
        )
      }
      ExprNode::And(left, right) => {
        let new_left = self.rewrite_post_agg_expr(left, group_expr_li)?;
        let new_right = self.rewrite_post_agg_expr(right, group_expr_li)?;
        if new_left == left && new_right == right {
          return Ok(id);
        }
        self.make_expr(ExprNode::And(new_left, new_right), ty)
      }
      ExprNode::Or(left, right) => {
        let new_left = self.rewrite_post_agg_expr(left, group_expr_li)?;
        let new_right = self.rewrite_post_agg_expr(right, group_expr_li)?;
        if new_left == left && new_right == right {
          return Ok(id);
        }
        self.make_expr(ExprNode::Or(new_left, new_right), ty)
      }
      ExprNode::IsDistinct {
        left,
        right,
        negated,
      } => {
        let new_left = self.rewrite_post_agg_expr(left, group_expr_li)?;
        let new_right = self.rewrite_post_agg_expr(right, group_expr_li)?;
        if new_left == left && new_right == right {
          return Ok(id);
        }
        self.make_expr(
          ExprNode::IsDistinct {
            left: new_left,
            right: new_right,
            negated,
          },
          ty,
        )
      }
      ExprNode::NullIf(left, right) => {
        let new_left = self.rewrite_post_agg_expr(left, group_expr_li)?;
        let new_right = self.rewrite_post_agg_expr(right, group_expr_li)?;
        if new_left == left && new_right == right {
          return Ok(id);
        }
        self.make_expr(ExprNode::NullIf(new_left, new_right), ty)
      }
      ExprNode::Case { when_li, default } => {
        let arg_li = self
          .plan
          .expr_arg_li
          .get(when_li.start as usize..when_li.end as usize)
          .unwrap_or(&[])
          .to_vec();
        let mut new_arg_li = Vec::with_capacity(arg_li.len());
        let mut changed = false;
        for arg in arg_li {
          let rewritten = self.rewrite_post_agg_expr(arg, group_expr_li)?;
          changed |= rewritten != arg;
          new_arg_li.push(rewritten);
        }
        let new_default = self.rewrite_post_agg_expr(default, group_expr_li)?;
        changed |= new_default != default;
        if !changed {
          return Ok(id);
        }
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.extend(new_arg_li);
        let new_when_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        self.make_expr(
          ExprNode::Case {
            when_li: new_when_li,
            default: new_default,
          },
          ty,
        )
      }
      ExprNode::Coalesce(range) => {
        let arg_li = self
          .plan
          .expr_arg_li
          .get(range.start as usize..range.end as usize)
          .unwrap_or(&[])
          .to_vec();
        let mut new_arg_li = Vec::with_capacity(arg_li.len());
        let mut changed = false;
        for arg in arg_li {
          let rewritten = self.rewrite_post_agg_expr(arg, group_expr_li)?;
          changed |= rewritten != arg;
          new_arg_li.push(rewritten);
        }
        if !changed {
          return Ok(id);
        }
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.extend(new_arg_li);
        let new_range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        self.make_expr(ExprNode::Coalesce(new_range), ty)
      }
      ExprNode::FuncCall {
        id: func_id,
        arg_li,
      } => {
        let arg_slice = self
          .plan
          .expr_arg_li
          .get(arg_li.start as usize..arg_li.end as usize)
          .unwrap_or(&[])
          .to_vec();
        let mut new_arg_li = Vec::with_capacity(arg_slice.len());
        let mut changed = false;
        for arg in arg_slice {
          let rewritten = self.rewrite_post_agg_expr(arg, group_expr_li)?;
          changed |= rewritten != arg;
          new_arg_li.push(rewritten);
        }
        if !changed {
          return Ok(id);
        }
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.extend(new_arg_li);
        let new_range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        let new_id = self.make_expr(
          ExprNode::FuncCall {
            id: func_id,
            arg_li: new_range,
          },
          ty,
        )?;
        if let Some(name) = self.plan.func_name(id).map(str::to_owned) {
          self.plan.set_func_name(new_id, &name)?;
        }
        Ok(new_id)
      }
      _ => Ok(id),
    }
  }
}
