//! Synchronous pure-expression `LANGUAGE sql` routine evaluation.
//!
//! SQL UDF callbacks run inside synchronous scalar kernels, so they evaluate a
//! pre-bound plan through `core/expr` instead of opening a transaction. Bodies
//! that read tables are rejected: those belong to the asynchronous host path.

use core::cell::{Cell, RefCell};
use std::{borrow::Cow, rc::Rc};

use anydb_base::{OwnedDatum, SqlType};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::{
  Error as ExecError, EvalEnv, SlotValue, datum_element_li, dialect_policy, eval_expr_env,
  generate_series, jsonb_array_element_li, jsonb_each_col_li, jsonb_object_key_li,
};
use anydb_expr::{ExprId, ExprNode, FuncId, row_cmp_equal, row_cmp_step};
use anydb_kv::{KvClient, TiKvClient};
use anydb_pg_binder::bind_sql;
use anydb_plan::{
  AggFunc, BindContext, PlanId, PlanIr, PlanNode, PlanRef, RoleContext, Slot, TableFunc,
};
use anydb_plugin_spi::{
  PluginCatalogView, PluginErr, PluginFuncDef, PluginHost, PluginSqlResult, PluginVolatility,
  Result as PluginResult, plugin_err,
};
use anydb_sql_dialect::PgDialect;
use anydb_sysview::SequenceState;
use hio_sync::AbortToken;
use ihash::HashMap;

use crate::{
  engine::{EmbedCatalog, EngineCtx},
  sql::{
    exec_bridge::{PartSysHostReq, PgHost, build_sys_host_for_part},
    util::effective_search_path,
  },
  tier2::SqlRoutine,
};

/// Depth limit shared by nested `LANGUAGE sql` calls.
const SQL_UDF_DEPTH: u8 = 32;

/// Inputs to construct one synchronous `LANGUAGE sql` routine evaluator.
pub(crate) struct SqlUdfReq<'a, B: KvClient = TiKvClient> {
  pub(crate) engine: Rc<EngineCtx<B>>,
  pub(crate) auth: &'a SessionIdentity,
  pub(crate) catalog: Rc<EmbedCatalog>,
  pub(crate) sequence: &'a Rc<RefCell<SequenceState>>,
  pub(crate) guc: &'a HashMap<String, String>,
  pub(crate) listening_channel_li: &'a [String],
  pub(crate) backend_pid: i32,
  pub(crate) now_micro: i64,
  /// Cancellation token of the statement owning this evaluator.
  pub(crate) abort: Option<AbortToken>,
}

/// One pre-bound `LANGUAGE sql` routine.
struct SqlUdfDef {
  plan: PlanIr,
  returns_set: bool,
  out_col_li: Vec<(String, SqlType)>,
}

/// Registry and evaluator of every `LANGUAGE sql` routine in one database.
pub(crate) struct SqlUdfEval {
  sys_host: Rc<PgHost>,
  def_map: HashMap<String, SqlUdfDef>,
  depth: Cell<u8>,
  now_micro: i64,
}

impl SqlUdfEval {
  /// Binds every registered SQL routine and builds its base system host.
  pub(crate) fn new<B: KvClient>(req: SqlUdfReq<'_, B>) -> Rc<Self> {
    let SqlUdfReq {
      engine,
      auth,
      catalog,
      sequence,
      guc,
      listening_channel_li,
      backend_pid,
      now_micro,
      abort,
    } = req;
    let search_li = effective_search_path(Some(guc));
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let tz = guc.get("timezone").map_or("UTC", String::as_str);
    let bind_ctx = BindContext::new(
      auth.tenant_id,
      auth.db_id,
      auth.db_name.as_str(),
      auth.role_name.as_str(),
    )
    .with_search_path(&path_ref_li)
    .with_time_zone(tz);
    let role_ctx = RoleContext {
      role_id: auth.role_id,
      is_superuser: auth.is_superuser,
      bypass_rls: auth.is_superuser,
      scope: auth.scope,
    };
    // The base host deliberately omits SQL UDF registration to break the
    // `host -> registry -> callback -> host` cycle.
    let sys_host = build_sys_host_for_part(PartSysHostReq {
      engine: engine.as_ref(),
      auth,
      catalog: catalog.as_ref(),
      sequence,
      guc,
      backend_pid,
      listening_channel_li,
      udf_eval: None,
      abort: abort.clone(),
    });
    let mut def_map = HashMap::default();
    let tier2_li = engine.tier2.sql_function_li(auth.tenant_id, auth.db_id);
    for routine in &tier2_li {
      let key = routine.runtime_key();
      if def_map.contains_key(&key) {
        continue;
      }
      if let Ok(plan) = bind_sql(
        catalog.as_ref(),
        bind_ctx.clone(),
        role_ctx,
        &routine.exec_body,
      ) {
        def_map.insert(
          key,
          SqlUdfDef {
            plan,
            returns_set: routine.returns_set,
            out_col_li: routine.out_col_li.clone(),
          },
        );
      }
    }
    Rc::new(Self {
      sys_host,
      def_map,
      depth: Cell::new(0),
      now_micro,
    })
  }

  /// Evaluates one routine body for a scalar callback.
  pub(crate) fn eval_scalar(&self, key: &str, arg_li: &[OwnedDatum]) -> PluginResult<OwnedDatum> {
    let row_li = self.eval_def(key, arg_li)?;
    Ok(
      row_li
        .into_iter()
        .next()
        .and_then(|mut row| row.drain(..).next())
        .unwrap_or(OwnedDatum::Null),
    )
  }

  /// Evaluates one routine body for a set-returning callback.
  pub(crate) fn eval_set(
    &self,
    key: &str,
    arg_li: &[OwnedDatum],
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    self.eval_def(key, arg_li)
  }

  fn eval_def(&self, key: &str, arg_li: &[OwnedDatum]) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    let depth = self.depth.get();
    if depth >= SQL_UDF_DEPTH {
      return Err(plugin_err(
        "54001",
        "LANGUAGE sql recursion exceeds the maximum depth".to_owned(),
      ));
    }
    let Some(def) = self.def_map.get(key) else {
      return Err(plugin_err(
        "42883",
        format!("function \"{key}\" does not exist"),
      ));
    };
    self.depth.set(depth.saturating_add(1));
    let res = self.eval_plan(def, arg_li);
    self.depth.set(depth);
    res
  }

  fn eval_plan(
    &self,
    def: &SqlUdfDef,
    arg_li: &[OwnedDatum],
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    let plan_ref = PlanIr::as_ref(&def.plan);
    let slot = SlotValue {
      param_li: arg_li.to_vec(),
      ..SlotValue::default()
    };
    let mut row_li = self.eval_node(&plan_ref, def.plan.root(), &slot)?;
    if !def.returns_set {
      row_li.truncate(1);
    } else if def.out_col_li.is_empty() && row_li.first().is_some_and(|row| row.len() > 1) {
      row_li = row_li
        .into_iter()
        .map(|mut row| vec![row.drain(..).next().unwrap_or(OwnedDatum::Null)])
        .collect();
    }
    Ok(row_li)
  }

  fn eval_node(
    &self,
    plan: &PlanRef<'_>,
    id: PlanId,
    slot: &SlotValue,
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    let Some(node) = plan.node(id) else {
      return Err(plugin_err(
        "XX000",
        "SQL UDF plan node is missing".to_owned(),
      ));
    };
    match node {
      PlanNode::SingleRow => Ok(vec![Vec::new()]),
      PlanNode::Values(values) => {
        let start = values.item_li.start as usize;
        let end = values.item_li.end as usize;
        let width = values.col_len.max(1) as usize;
        let expr_li = plan.expr_ref_li.get(start..end).unwrap_or_default();
        let mut out = Vec::new();
        for chunk in expr_li.chunks(width) {
          let mut row = Vec::with_capacity(chunk.len());
          for &expr in chunk {
            row.push(self.eval_expr(plan, expr, &[], slot)?);
          }
          out.push(row);
        }
        Ok(out)
      }
      PlanNode::Project { input, item_li } => {
        let row_li = self.eval_node(plan, *input, slot)?;
        let item_li = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
          .unwrap_or_default();
        let mut out = Vec::with_capacity(row_li.len());
        for row in row_li {
          let mut projected = Vec::with_capacity(item_li.len());
          for item in item_li {
            projected.push(self.eval_expr(plan, item.expr, &row, slot)?);
          }
          out.push(projected);
        }
        Ok(out)
      }
      PlanNode::Filter { input, pred } => {
        let row_li = self.eval_node(plan, *input, slot)?;
        let mut out = Vec::with_capacity(row_li.len());
        for row in row_li {
          if matches!(
            self.eval_expr(plan, *pred, &row, slot)?,
            OwnedDatum::Bool(true)
          ) {
            out.push(row);
          }
        }
        Ok(out)
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
      } => {
        let row_li = self.eval_node(plan, *input, slot)?;
        let off = self.limit_of(plan, *offset, slot)?.unwrap_or(0);
        let lim = self.limit_of(plan, *limit, slot)?.unwrap_or(usize::MAX);
        Ok(row_li.into_iter().skip(off).take(lim).collect())
      }
      PlanNode::TableFunc(func) => self.eval_table_func(plan, func, slot),
      PlanNode::Aggregate(agg) => {
        let row_li = self.eval_node(plan, agg.input, slot)?;
        let ref_slice = plan
          .agg_ref_li
          .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
          .unwrap_or_default();
        let mut out_row = Vec::with_capacity(ref_slice.len());
        for &agg_idx in ref_slice {
          let item = plan
            .agg_item_li
            .get(agg_idx as usize)
            .ok_or_else(|| plugin_err("XX000", "aggregate item is invalid".to_owned()))?;
          let value = match item.func {
            AggFunc::Count => {
              let cnt = match item.arg {
                None => row_li.len(),
                Some(expr) => row_li
                  .iter()
                  .filter(|row| {
                    self
                      .eval_expr(plan, expr, row, slot)
                      .is_ok_and(|value| !value.is_null())
                  })
                  .count(),
              };
              OwnedDatum::Int8(i64::try_from(cnt).unwrap_or(i64::MAX))
            }
            _ => {
              return Err(plugin_err(
                "0A000",
                "SQL UDF aggregate is not supported".to_owned(),
              ));
            }
          };
          out_row.push(value);
        }
        Ok(vec![out_row])
      }
      _ => Err(plugin_err(
        "0A000",
        "SQL UDF body must be a pure expression, SRF or aggregate".to_owned(),
      )),
    }
  }

  fn eval_table_func(
    &self,
    plan: &PlanRef<'_>,
    func: &anydb_plan::TableFuncNode,
    slot: &SlotValue,
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    let expr_li = plan
      .expr_ref_li
      .get(func.arg_li.start as usize..func.arg_li.end as usize)
      .unwrap_or_default();
    let mut arg_val_li = Vec::with_capacity(expr_li.len());
    for &expr in expr_li {
      arg_val_li.push(self.eval_expr(plan, expr, &[], slot)?);
    }
    let col_li: Vec<Vec<OwnedDatum>> = match func.func {
      TableFunc::GenerateSeries => {
        vec![generate_series(&arg_val_li).map_err(|err| plugin_err("XX000", err.to_string()))?]
      }
      TableFunc::Unnest | TableFunc::RowsFrom => arg_val_li.iter().map(datum_element_li).collect(),
      TableFunc::JsonbEach | TableFunc::JsonbEachText => {
        jsonb_each_col_li(func.func, arg_val_li.first().cloned())
          .map_err(|err| plugin_err("XX000", err.to_string()))?
      }
      TableFunc::JsonbArrayElements | TableFunc::JsonbArrayElementsText => {
        vec![
          jsonb_array_element_li(func.func, arg_val_li.first().cloned())
            .map_err(|err| plugin_err("XX000", err.to_string()))?,
        ]
      }
      TableFunc::JsonbObjectKeys => vec![
        jsonb_object_key_li(arg_val_li.first().cloned())
          .map_err(|err| plugin_err("XX000", err.to_string()))?,
      ],
      TableFunc::JsonEach
      | TableFunc::JsonToRecord
      | TableFunc::JsonToRecordset
      | TableFunc::JsonbToRecord
      | TableFunc::JsonbToRecordset => {
        return Err(plugin_err(
          "0A000",
          "record-producing table function inside a LANGUAGE sql body".to_owned(),
        ));
      }
      TableFunc::ExtSrf => {
        return Err(plugin_err(
          "0A000",
          "external SRF inside a LANGUAGE sql body".to_owned(),
        ));
      }
    };
    let row_cnt = col_li.iter().map(Vec::len).max().unwrap_or(0);
    let col_cnt = (col_li.len() + usize::from(func.ordinality)).max(func.col_len as usize);
    let mut out = Vec::with_capacity(row_cnt);
    for row_idx in 0..row_cnt {
      let mut row = Vec::with_capacity(col_cnt);
      for col in &col_li {
        row.push(col.get(row_idx).cloned().unwrap_or(OwnedDatum::Null));
      }
      if func.ordinality {
        row.push(OwnedDatum::Int8(
          i64::try_from(row_idx + 1).unwrap_or(i64::MAX),
        ));
      }
      while row.len() < col_cnt {
        row.push(OwnedDatum::Null);
      }
      out.push(row);
    }
    Ok(out)
  }

  fn limit_of(
    &self,
    plan: &PlanRef<'_>,
    expr: Option<ExprId>,
    slot: &SlotValue,
  ) -> PluginResult<Option<usize>> {
    let Some(expr) = expr else {
      return Ok(None);
    };
    match self.eval_expr(plan, expr, &[], slot)? {
      OwnedDatum::Int4(value) => Ok(Some(usize::try_from(value.max(0)).unwrap_or(0))),
      OwnedDatum::Int8(value) => Ok(Some(usize::try_from(value.max(0)).unwrap_or(0))),
      _ => Ok(None),
    }
  }

  fn eval_expr(
    &self,
    plan: &PlanRef<'_>,
    expr: ExprId,
    row: &[OwnedDatum],
    slot: &SlotValue,
  ) -> PluginResult<OwnedDatum> {
    let env = EvalEnv {
      host: Some(self.sys_host.as_ref()),
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(self.now_micro),
      effect: self.sys_host.effect(),
    };
    if !expr_has_ext(plan, expr) {
      return eval_expr_env(plan, expr, row, slot, env).map_err(exec_plugin_err);
    }
    let Some(node) = plan.expr.node(expr).cloned() else {
      return Ok(OwnedDatum::Null);
    };
    match node {
      ExprNode::And(left, right) => {
        let lv = self.eval_expr(plan, left, row, slot)?;
        if matches!(lv, OwnedDatum::Bool(false)) {
          return Ok(OwnedDatum::Bool(false));
        }
        let rv = self.eval_expr(plan, right, row, slot)?;
        Ok(match (lv, rv) {
          (_, OwnedDatum::Bool(false)) => OwnedDatum::Bool(false),
          (OwnedDatum::Bool(true), OwnedDatum::Bool(true)) => OwnedDatum::Bool(true),
          _ => OwnedDatum::Null,
        })
      }
      ExprNode::Or(left, right) => {
        let lv = self.eval_expr(plan, left, row, slot)?;
        if matches!(lv, OwnedDatum::Bool(true)) {
          return Ok(OwnedDatum::Bool(true));
        }
        let rv = self.eval_expr(plan, right, row, slot)?;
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
            self.eval_expr(plan, cond, row, slot)?,
            OwnedDatum::Bool(true)
          ) {
            return self.eval_expr(plan, then, row, slot);
          }
        }
        self.eval_expr(plan, default, row, slot)
      }
      ExprNode::Coalesce(range) => {
        for item in plan.expr.arg_slice(range).unwrap_or(&[]).to_vec() {
          let value = self.eval_expr(plan, item, row, slot)?;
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
          arg_val_li.push(self.eval_expr(plan, arg_id, row, slot)?);
        }
        let name = plan.func_name(expr).unwrap_or("");
        if name.starts_with("__sql_udf:") {
          return self
            .eval_scalar(name, &arg_val_li)
            .map_err(|err| plugin_err(err.sqlstate, err.message));
        }
        self.eval_plugin_scalar(name, &arg_val_li)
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
            let left = self.eval_expr(plan, pair[0], row, slot)?;
            let right = self.eval_expr(plan, pair[1], row, slot)?;
            if let Some(value) = row_cmp_step(op, left.as_datum(), right.as_datum())
              .map_err(|err| plugin_err(err.sqlstate(), err.to_string()))?
            {
              return Ok(OwnedDatum::from(value));
            }
          }
          return Ok(OwnedDatum::Bool(row_cmp_equal(op)));
        }
        let arg_id_li = plan.expr.arg_slice(arg_li).unwrap_or(&[]).to_vec();
        let mut arg_val_li = Vec::with_capacity(arg_id_li.len());
        for arg_id in arg_id_li {
          arg_val_li.push(self.eval_expr(plan, arg_id, row, slot)?);
        }
        if id.is_sys_func() {
          let name = plan.func_name(expr).unwrap_or("");
          return self
            .sys_host
            .eval_builtin(name, &arg_val_li)
            .map_err(exec_plugin_err);
        }
        eval_expr_env(plan, expr, row, slot, env).map_err(exec_plugin_err)
      }
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        let value = self.eval_expr(plan, arg, row, slot)?;
        let arg_li = [value];
        let (synth, root) = synth_expr(plan, expr, node, &arg_li)?;
        self.eval_synth(&synth, root, &arg_li)
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        let left_val = self.eval_expr(plan, left, row, slot)?;
        let right_val = self.eval_expr(plan, right, row, slot)?;
        let arg_li = [left_val, right_val];
        let (synth, root) = synth_expr(plan, expr, node, &arg_li)?;
        self.eval_synth(&synth, root, &arg_li)
      }
      _ => eval_expr_env(plan, expr, row, slot, env).map_err(exec_plugin_err),
    }
  }

  fn eval_synth(
    &self,
    synth: &PlanIr,
    root: ExprId,
    arg_li: &[OwnedDatum],
  ) -> PluginResult<OwnedDatum> {
    let synth_ref = PlanIr::as_ref(synth);
    let slot = SlotValue {
      param_li: arg_li.to_vec(),
      ..SlotValue::default()
    };
    let env = EvalEnv {
      host: Some(self.sys_host.as_ref()),
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(self.now_micro),
      effect: self.sys_host.effect(),
    };
    eval_expr_env(&synth_ref, root, &[], &slot, env).map_err(exec_plugin_err)
  }

  fn eval_plugin_scalar(&self, name: &str, arg_li: &[OwnedDatum]) -> PluginResult<OwnedDatum> {
    let func_def = self
      .sys_host
      .plugin_reg
      .as_ref()
      .and_then(|reg| {
        PluginCatalogView::new(&reg.borrow())
          .resolve_func(name, arg_li.len())
          .cloned()
      })
      .ok_or_else(|| plugin_err("42883", format!("function \"{name}\" does not exist")))?;
    let mut ctx = UdfPluginCtx {
      setting_li: Vec::new(),
      abort: self.sys_host.abort.as_ref(),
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
  let rebuilt = rebuild_node(node, &param_expr_li);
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

/// Builds one scalar `LANGUAGE sql` plugin definition.
pub(crate) fn build_udf_def(routine: &SqlRoutine, eval: Rc<SqlUdfEval>) -> PluginFuncDef {
  let vol = match routine.volatile {
    'i' => PluginVolatility::Immutable,
    's' => PluginVolatility::Stable,
    _ => PluginVolatility::Volatile,
  };
  let key = routine.runtime_key();
  if routine.returns_set {
    let cell = Rc::clone(&eval);
    let runtime_key = key.clone();
    PluginFuncDef::set_returning(
      key,
      routine.arg_ty_li.clone(),
      routine.ret_ty,
      Rc::new(move |arg_li, _ctx| cell.eval_set(&runtime_key, arg_li)),
    )
    .with_out_col_li(routine.out_col_li.clone())
    .with_strict(routine.strict)
    .with_volatility(vol)
  } else {
    let cell = Rc::clone(&eval);
    let runtime_key = key.clone();
    PluginFuncDef::scalar(
      key,
      routine.arg_ty_li.clone(),
      routine.ret_ty,
      Rc::new(move |arg_li, _ctx| cell.eval_scalar(&runtime_key, arg_li)),
    )
    .with_strict(routine.strict)
    .with_volatility(vol)
  }
}
