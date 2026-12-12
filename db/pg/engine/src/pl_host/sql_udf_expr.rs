//! Expression evaluation for pre-bound `LANGUAGE sql` routine bodies.
//!
//! Every argument is evaluated once; a synthetic projection rebinds builtins
//! over parameter slots so an extension call wrapped by a builtin never runs
//! twice. Calls to another SQL routine or a plugin function dispatch through
//! the same host that owns the current identity.

use std::borrow::Cow;

use anydb_base::{OwnedDatum, SqlType};
use anydb_exec::{Error as ExecError, EvalEnv, SlotValue, dialect_policy, eval_expr_env};
use anydb_expr::{ExprId, ExprNode, FuncId, row_cmp_equal, row_cmp_step};
use anydb_kv::KvClient;
use anydb_plan::{PlanIr, PlanRef, Slot};
use anydb_plugin_spi::{
  PluginCatalogView, PluginErr, PluginHost, PluginSqlResult, Result as PluginResult, plugin_err,
};
use anydb_sql_dialect::PgDialect;
use hio_sync::AbortToken;

use super::sql_udf::SqlUdfEval;
use crate::sql::exec_bridge::PgHost;

impl<B: KvClient> SqlUdfEval<B> {
  pub(super) fn eval_expr(
    &self,
    plan: &PlanRef<'_>,
    host: &PgHost,
    expr: ExprId,
    row: &[OwnedDatum],
    slot: &SlotValue,
  ) -> PluginResult<OwnedDatum> {
    let env = EvalEnv {
      host: Some(host),
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(self.now_micro),
      effect: host.effect(),
    };
    if !expr_has_ext(plan, expr) {
      return eval_expr_env(plan, expr, row, slot, env).map_err(exec_plugin_err);
    }
    let Some(node) = plan.expr.node(expr).cloned() else {
      return Ok(OwnedDatum::Null);
    };
    match node {
      ExprNode::And(left, right) => {
        let lv = self.eval_expr(plan, host, left, row, slot)?;
        if matches!(lv, OwnedDatum::Bool(false)) {
          return Ok(OwnedDatum::Bool(false));
        }
        let rv = self.eval_expr(plan, host, right, row, slot)?;
        Ok(match (lv, rv) {
          (_, OwnedDatum::Bool(false)) => OwnedDatum::Bool(false),
          (OwnedDatum::Bool(true), OwnedDatum::Bool(true)) => OwnedDatum::Bool(true),
          _ => OwnedDatum::Null,
        })
      }
      ExprNode::Or(left, right) => {
        let lv = self.eval_expr(plan, host, left, row, slot)?;
        if matches!(lv, OwnedDatum::Bool(true)) {
          return Ok(OwnedDatum::Bool(true));
        }
        let rv = self.eval_expr(plan, host, right, row, slot)?;
        Ok(match (lv, rv) {
          (_, OwnedDatum::Bool(true)) => OwnedDatum::Bool(true),
          (OwnedDatum::Bool(false), OwnedDatum::Bool(false)) => OwnedDatum::Bool(false),
          _ => OwnedDatum::Null,
        })
      }
      ExprNode::Case { when_li, default } => {
        let range = plan.expr.arg_slice(when_li).unwrap_or(&[]).to_vec();
        for &[cond, then] in range.as_chunks::<2>().0 {
          if matches!(
            self.eval_expr(plan, host, cond, row, slot)?,
            OwnedDatum::Bool(true)
          ) {
            return self.eval_expr(plan, host, then, row, slot);
          }
        }
        self.eval_expr(plan, host, default, row, slot)
      }
      ExprNode::Coalesce(range) => {
        for item in plan.expr.arg_slice(range).unwrap_or(&[]).to_vec() {
          let value = self.eval_expr(plan, host, item, row, slot)?;
          if !value.is_null() {
            return Ok(value);
          }
        }
        Ok(OwnedDatum::Null)
      }
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      } => {
        let arg_id_li = plan.expr.arg_slice(arg_li).unwrap_or(&[]).to_vec();
        let mut arg_val_li = Vec::with_capacity(arg_id_li.len());
        for arg_id in arg_id_li {
          arg_val_li.push(self.eval_expr(plan, host, arg_id, row, slot)?);
        }
        let name = plan.func_name(expr).unwrap_or("");
        if name.starts_with("__sql_udf:") {
          return self
            .eval_scalar(name, &arg_val_li)
            .map_err(|err| plugin_err(err.sqlstate, err.message));
        }
        self.eval_plugin_scalar(host, name, &arg_val_li)
      }
      ExprNode::FuncCall { id, arg_li } => {
        if let Some(op) = id.row_cmp_op() {
          // A row comparison inside a SQL body may wrap session or extension
          // calls. Evaluate one column pair at a time so every operand runs at
          // most once and an earlier difference skips the remaining columns.
          let pair_li = plan
            .expr
            .arg_slice(arg_li.clone())
            .ok_or_else(|| plugin_err("XX000", "row comparison range out of bounds"))?;
          if pair_li.is_empty() || !pair_li.len().is_multiple_of(2) {
            return Err(plugin_err("XX000", "row comparison requires operand pairs"));
          }
          for pair in pair_li.as_chunks::<2>().0 {
            let left = self.eval_expr(plan, host, pair[0], row, slot)?;
            let right = self.eval_expr(plan, host, pair[1], row, slot)?;
            if let Some(value) = row_cmp_step(op, left.as_datum(), right.as_datum())
              .map_err(|err| plugin_err(err.sqlstate(), err.to_string()))?
            {
              return Ok(OwnedDatum::from(value));
            }
          }
          return Ok(OwnedDatum::Bool(row_cmp_equal(op)));
        }
        let arg_id_li = plan.expr.arg_slice(arg_li.clone()).unwrap_or(&[]).to_vec();
        let mut arg_val_li = Vec::with_capacity(arg_id_li.len());
        for arg_id in arg_id_li {
          arg_val_li.push(self.eval_expr(plan, host, arg_id, row, slot)?);
        }
        // Every argument is evaluated exactly once. The synthetic projection
        // rebinds the call over parameter slots holding those values, so a
        // builtin wrapping an extension function never re-runs the extension.
        let (synth, root) = synth_expr(plan, expr, ExprNode::FuncCall { id, arg_li }, &arg_val_li)?;
        self.eval_synth(&synth, host, root, &arg_val_li)
      }
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        let value = self.eval_expr(plan, host, arg, row, slot)?;
        let arg_li = [value];
        let (synth, root) = synth_expr(plan, expr, node, &arg_li)?;
        self.eval_synth(&synth, host, root, &arg_li)
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        let left_val = self.eval_expr(plan, host, left, row, slot)?;
        let right_val = self.eval_expr(plan, host, right, row, slot)?;
        let arg_li = [left_val, right_val];
        let (synth, root) = synth_expr(plan, expr, node, &arg_li)?;
        self.eval_synth(&synth, host, root, &arg_li)
      }
      _ => eval_expr_env(plan, expr, row, slot, env).map_err(exec_plugin_err),
    }
  }

  pub(super) fn eval_synth(
    &self,
    synth: &PlanIr,
    host: &PgHost,
    root: ExprId,
    arg_li: &[OwnedDatum],
  ) -> PluginResult<OwnedDatum> {
    let synth_ref = PlanIr::as_ref(synth);
    let slot = SlotValue {
      param_li: arg_li.to_vec(),
      ..SlotValue::default()
    };
    let env = EvalEnv {
      host: Some(host),
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(self.now_micro),
      effect: host.effect(),
    };
    eval_expr_env(&synth_ref, root, &[], &slot, env).map_err(exec_plugin_err)
  }

  fn eval_plugin_scalar(
    &self,
    host: &PgHost,
    name: &str,
    arg_li: &[OwnedDatum],
  ) -> PluginResult<OwnedDatum> {
    let func_def = host.plugin_reg.as_ref().and_then(|reg| {
      PluginCatalogView::new(&reg.borrow())
        .resolve_func(name, arg_li.len())
        .cloned()
    });
    let Some(func_def) = func_def else {
      // A system builtin such as `nextval` has no plugin row and is evaluated
      // by the session host, exactly like the executor's own dispatch.
      return host.eval_builtin(name, arg_li).map_err(exec_plugin_err);
    };
    let mut ctx = UdfPluginCtx {
      setting_li: Vec::new(),
      abort: host.abort.as_ref(),
    };
    func_def
      .eval_scalar(arg_li, &mut ctx)
      .map_err(|err| plugin_err(err.sqlstate, err.message))
  }
}

struct UdfPluginCtx<'a> {
  setting_li: Vec<(String, String)>,
  abort: Option<&'a AbortToken>,
}

impl PluginHost for UdfPluginCtx<'_> {
  fn exec_sql(
    &mut self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    Err(plugin_err(
      "0A000",
      "SQL execution is not available inside a LANGUAGE sql body".to_owned(),
    ))
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    self
      .setting_li
      .iter()
      .find(|(key, _)| key.eq_ignore_ascii_case(name))
      .map(|(_, value)| Cow::Borrowed(value.as_str()))
  }

  fn set_guc(&mut self, name: &str, value: &str) -> PluginResult<()> {
    self.setting_li.push((name.to_owned(), value.to_owned()));
    Ok(())
  }

  fn is_aborted(&self) -> bool {
    self.abort.is_some_and(AbortToken::is_aborted)
  }
}

/// Maps one executor failure while preserving its SQLSTATE diagnostic.
fn exec_plugin_err(err: ExecError) -> PluginErr {
  plugin_err(err.sqlstate(), err.to_string())
}

/// Builds one synthetic plan whose projection is `node` over its evaluated args.
fn synth_expr(
  plan: &PlanRef<'_>,
  expr: ExprId,
  node: ExprNode,
  arg_li: &[OwnedDatum],
) -> PluginResult<(PlanIr, ExprId)> {
  let mut synth = PlanIr::new();
  let mut param_expr_li = Vec::with_capacity(arg_li.len());
  for (idx, value) in arg_li.iter().enumerate() {
    let sql_type = value.sql_type().unwrap_or(SqlType::Unknown);
    let slot_idx = u32::try_from(idx).unwrap_or(0);
    let slot = synth
      .push_slot(Slot::Param(slot_idx))
      .map_err(|err| plugin_err("XX000", err.to_string()))?;
    let param = synth
      .push_expr(
        ExprNode::Param(slot),
        anydb_plan::ExprTy {
          sql_type,
          nullable: value.is_null(),
        },
      )
      .map_err(|err| plugin_err("XX000", err.to_string()))?;
    param_expr_li.push(param);
  }
  let rebuilt = match node {
    // A function call keeps its identity and receives the evaluated arguments
    // through the parameter-slot pool, so no argument expression is revisited.
    ExprNode::FuncCall { id, .. } => {
      let start = u32::try_from(synth.expr_arg_li.len())
        .map_err(|err| plugin_err("XX000", err.to_string()))?;
      for &param in &param_expr_li {
        synth
          .push_expr_arg(param)
          .map_err(|err| plugin_err("XX000", err.to_string()))?;
      }
      let end = u32::try_from(synth.expr_arg_li.len())
        .map_err(|err| plugin_err("XX000", err.to_string()))?;
      ExprNode::FuncCall {
        id,
        arg_li: start..end,
      }
    }
    other => rebuild_node(other, &param_expr_li),
  };
  let root = synth
    .push_expr(rebuilt, plan.expr_ty(expr))
    .map_err(|err| plugin_err("XX000", err.to_string()))?;
  Ok((synth, root))
}

fn rebuild_node(node: ExprNode, param_li: &[ExprId]) -> ExprNode {
  let zero = anydb_expr::ExprId(0);
  match node {
    ExprNode::Unary { op, .. } => ExprNode::Unary {
      op,
      arg: param_li.first().copied().unwrap_or(zero),
    },
    ExprNode::Not(_) => ExprNode::Not(param_li.first().copied().unwrap_or(zero)),
    ExprNode::Cast { to, type_mod, .. } => ExprNode::Cast {
      arg: param_li.first().copied().unwrap_or(zero),
      to,
      type_mod,
    },
    ExprNode::Binary { op, .. } => ExprNode::Binary {
      op,
      left: param_li.first().copied().unwrap_or(zero),
      right: param_li.get(1).copied().unwrap_or(zero),
    },
    ExprNode::IsDistinct { negated, .. } => ExprNode::IsDistinct {
      left: param_li.first().copied().unwrap_or(zero),
      right: param_li.get(1).copied().unwrap_or(zero),
      negated,
    },
    ExprNode::NullIf(..) => ExprNode::NullIf(
      param_li.first().copied().unwrap_or(zero),
      param_li.get(1).copied().unwrap_or(zero),
    ),
    other => other,
  }
}

/// Whether `root` or a descendant calls an extension function.
fn expr_has_ext(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        ..
      } => return true,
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
        stack.extend_from_slice(plan.expr.arg_slice(when_li.clone()).unwrap_or(&[]));
        stack.push(*default);
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        stack.extend_from_slice(plan.expr.arg_slice(range.clone()).unwrap_or(&[]));
      }
      _ => {}
    }
  }
  false
}
