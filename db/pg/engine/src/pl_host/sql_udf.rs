//! Synchronous pure-expression `LANGUAGE sql` routine evaluation.
//!
//! SQL UDF callbacks run inside synchronous scalar kernels, so they evaluate a
//! pre-bound plan through `core/expr` instead of opening a transaction. Bodies
//! that read tables are rejected: those belong to the asynchronous host path.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_base::{EngineKind, OwnedDatum, RoleId, SqlType};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::{
  SlotValue, datum_element_li, generate_series, generate_subscripts, jsonb_array_element_li,
  jsonb_each_col_li, jsonb_object_key_li,
};
use anydb_expr::ExprId;
use anydb_kv::{KvClient, TiKvClient};
use anydb_pg_binder::bind_sql;
use anydb_plan::{AggFunc, PlanId, PlanIr, PlanNode, PlanRef, RoleContext, TableFunc};
use anydb_plugin_spi::{PluginFuncDef, PluginVolatility, Result as PluginResult, plugin_err};
use anydb_sysview::SequenceState;
use anydb_tenant::TenantRole;
use hio_sync::AbortToken;
use ihash::HashMap;

use super::util::bind_context;
use crate::{
  engine::{EmbedCatalog, EngineCtx},
  sql::exec_bridge::{PartSysHostReq, PgHost, build_sys_host_for_part},
  tier2::{SqlRoutine, check_execute, definer_identity_in},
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
  /// Canonical signature used by the `EXECUTE` privilege check.
  sig_text: String,
  /// Owner identity of a `SECURITY DEFINER` routine, resolved at bind time.
  owner: Option<SessionIdentity>,
  /// Resolved definer failure, reported instead of evaluating the body.
  definer_error: Option<(&'static str, String)>,
}

/// Inputs required to build one definer identity's system host lazily.
struct UdfHostSrc<B: KvClient> {
  engine: Rc<EngineCtx<B>>,
  catalog: Rc<EmbedCatalog>,
  sequence: Rc<RefCell<SequenceState>>,
  guc: HashMap<String, String>,
  listening_channel_li: Vec<String>,
  backend_pid: i32,
  abort: Option<AbortToken>,
}

/// Registry and evaluator of every `LANGUAGE sql` routine in one database.
pub(crate) struct SqlUdfEval<B: KvClient = TiKvClient> {
  sys_host: Rc<PgHost>,
  def_map: HashMap<String, SqlUdfDef>,
  depth: Cell<u8>,
  pub(super) now_micro: i64,
  caller: SessionIdentity,
  host_src: UdfHostSrc<B>,
  /// System hosts of definer owners, built on first use.
  definer_host_map: RefCell<HashMap<RoleId, Rc<PgHost>>>,
}

impl<B: KvClient> SqlUdfEval<B> {
  /// Binds every registered SQL routine and builds its base system host.
  pub(crate) fn new(req: SqlUdfReq<'_, B>) -> Rc<Self> {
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
    let caller = auth.clone();
    let bind_ctx = bind_context(auth, guc);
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
    let host_src = UdfHostSrc {
      engine: Rc::clone(&engine),
      catalog: Rc::clone(&catalog),
      sequence: Rc::clone(sequence),
      guc: guc.clone(),
      listening_channel_li: listening_channel_li.to_vec(),
      backend_pid,
      abort: abort.clone(),
    };
    let snapshot = engine.cached_tenant_snapshot(auth.tenant_id);
    let role_li: &[TenantRole] = snapshot
      .as_deref()
      .map_or(catalog.role_li.as_slice(), |snapshot| {
        snapshot.role_li.as_slice()
      });
    let mut def_map = HashMap::default();
    let tier2_li = engine.tier2.sql_function_li(auth.tenant_id, auth.db_id);
    for routine in &tier2_li {
      let sig_text = routine.sig_text();
      let key = routine.runtime_key();
      if def_map.contains_key(&key) {
        continue;
      }
      let (owner, definer_error) = if routine.security_definer {
        let owner_id = engine
          .tier2
          .routine_owner_of(auth.tenant_id, auth.db_id, &sig_text);
        let role = owner_id.and_then(|owner_id| {
          role_li
            .iter()
            .find(|role| role.engine == EngineKind::Pg && role.role_id == owner_id)
        });
        match definer_identity_in(auth, &sig_text, owner_id, role, now_micro) {
          Ok((identity, bypass)) => (Some((identity, bypass)), None),
          Err(diag) => (None, Some((diag.sqlstate, diag.message.to_string()))),
        }
      } else {
        (None, None)
      };
      let (def_bind_ctx, def_role_ctx) = match &owner {
        Some((identity, bypass)) => (
          bind_context(identity, guc),
          RoleContext {
            role_id: identity.role_id,
            is_superuser: identity.is_superuser,
            bypass_rls: *bypass,
            scope: identity.scope,
          },
        ),
        None => (bind_ctx.clone(), role_ctx),
      };
      if let Ok(plan) = bind_sql(
        catalog.as_ref(),
        def_bind_ctx,
        def_role_ctx,
        &routine.exec_body,
      ) {
        def_map.insert(
          key,
          SqlUdfDef {
            plan,
            returns_set: routine.returns_set,
            out_col_li: routine.out_col_li.clone(),
            sig_text,
            owner: owner.map(|(identity, _)| identity),
            definer_error,
          },
        );
      }
    }
    Rc::new(Self {
      sys_host,
      def_map,
      depth: Cell::new(0),
      now_micro,
      caller,
      host_src,
      definer_host_map: RefCell::new(HashMap::default()),
    })
  }

  /// System host of one routine's execution identity.
  fn def_host(&self, def: &SqlUdfDef) -> PluginResult<Rc<PgHost>> {
    let Some(owner) = &def.owner else {
      return Ok(Rc::clone(&self.sys_host));
    };
    if let Some(host) = self.definer_host_map.borrow().get(&owner.role_id).cloned() {
      return Ok(host);
    }
    let host = build_sys_host_for_part(PartSysHostReq {
      engine: self.host_src.engine.as_ref(),
      auth: owner,
      catalog: self.host_src.catalog.as_ref(),
      sequence: &self.host_src.sequence,
      guc: &self.host_src.guc,
      backend_pid: self.host_src.backend_pid,
      listening_channel_li: &self.host_src.listening_channel_li,
      udf_eval: None,
      abort: self.host_src.abort.clone(),
    });
    self
      .definer_host_map
      .borrow_mut()
      .insert(owner.role_id, Rc::clone(&host));
    Ok(host)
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
    if let Some((sqlstate, message)) = &def.definer_error {
      return Err(plugin_err(sqlstate, message.clone()));
    }
    // `EXECUTE` is checked against the caller before any definer identity is
    // assumed, so the owner's privileges never authorize the call itself.
    check_execute(&self.host_src.engine, &self.caller, &def.sig_text)
      .map_err(|diag| plugin_err(diag.sqlstate, diag.message.to_string()))?;
    let host = self.def_host(def)?;
    self.depth.set(depth.saturating_add(1));
    let res = self.eval_plan(def, host.as_ref(), arg_li);
    self.depth.set(depth);
    res
  }

  fn eval_plan(
    &self,
    def: &SqlUdfDef,
    host: &PgHost,
    arg_li: &[OwnedDatum],
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    let plan_ref = PlanIr::as_ref(&def.plan);
    let slot = SlotValue {
      param_li: arg_li.to_vec(),
      ..SlotValue::default()
    };
    let mut row_li = self.eval_node(&plan_ref, host, def.plan.root(), &slot)?;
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
    host: &PgHost,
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
            row.push(self.eval_expr(plan, host, expr, &[], slot)?);
          }
          out.push(row);
        }
        Ok(out)
      }
      PlanNode::Project { input, item_li } => {
        let row_li = self.eval_node(plan, host, *input, slot)?;
        let item_li = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
          .unwrap_or_default();
        let mut out = Vec::with_capacity(row_li.len());
        for row in row_li {
          let mut projected = Vec::with_capacity(item_li.len());
          for item in item_li {
            projected.push(self.eval_expr(plan, host, item.expr, &row, slot)?);
          }
          out.push(projected);
        }
        Ok(out)
      }
      PlanNode::Filter { input, pred } => {
        let row_li = self.eval_node(plan, host, *input, slot)?;
        let mut out = Vec::with_capacity(row_li.len());
        for row in row_li {
          if matches!(
            self.eval_expr(plan, host, *pred, &row, slot)?,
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
        let row_li = self.eval_node(plan, host, *input, slot)?;
        let off = self.limit_of(plan, host, *offset, slot)?.unwrap_or(0);
        let lim = self
          .limit_of(plan, host, *limit, slot)?
          .unwrap_or(usize::MAX);
        Ok(row_li.into_iter().skip(off).take(lim).collect())
      }
      PlanNode::TableFunc(func) => self.eval_table_func(plan, host, func, slot),
      PlanNode::Aggregate(agg) => {
        let row_li = self.eval_node(plan, host, agg.input, slot)?;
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
                      .eval_expr(plan, host, expr, row, slot)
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
    host: &PgHost,
    func: &anydb_plan::TableFuncNode,
    slot: &SlotValue,
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    let expr_li = plan
      .expr_ref_li
      .get(func.arg_li.start as usize..func.arg_li.end as usize)
      .unwrap_or_default();
    let mut arg_val_li = Vec::with_capacity(expr_li.len());
    for &expr in expr_li {
      arg_val_li.push(self.eval_expr(plan, host, expr, &[], slot)?);
    }
    let col_li: Vec<Vec<OwnedDatum>> = match func.func {
      TableFunc::GenerateSeries => {
        vec![generate_series(&arg_val_li).map_err(|err| plugin_err("XX000", err.to_string()))?]
      }
      TableFunc::GenerateSubscripts => {
        vec![generate_subscripts(&arg_val_li).map_err(|err| plugin_err("XX000", err.to_string()))?]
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
    host: &PgHost,
    expr: Option<ExprId>,
    slot: &SlotValue,
  ) -> PluginResult<Option<usize>> {
    let Some(expr) = expr else {
      return Ok(None);
    };
    match self.eval_expr(plan, host, expr, &[], slot)? {
      OwnedDatum::Int4(value) => Ok(Some(usize::try_from(value.max(0)).unwrap_or(0))),
      OwnedDatum::Int8(value) => Ok(Some(usize::try_from(value.max(0)).unwrap_or(0))),
      _ => Ok(None),
    }
  }
}

/// Builds one scalar `LANGUAGE sql` plugin definition.
pub(crate) fn build_udf_def<B: KvClient>(
  routine: &SqlRoutine,
  eval: Rc<SqlUdfEval<B>>,
) -> PluginFuncDef {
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
