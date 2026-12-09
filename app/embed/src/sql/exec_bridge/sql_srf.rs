//! Asynchronous `LANGUAGE sql` set-returning function evaluation and row shaping.

use core::{cell::Cell, future::Future, pin::Pin};

use anydb_exec::Result as ExecResult;
use anydb_plpgsql::Error as PlError;
use anydb_sysview::SequenceState;

use super::{prelude::*, *};
use crate::{engine::SequenceEvalGuard, pl_host::EmbedRoutineHost, sql::util, tier2::Tier2Error};

/// Registry prefix tagging `LANGUAGE sql` routines in `TableFunc::ExtSrf`.
const SQL_UDF_PREFIX: &str = "__sql_udf:";

/// Maximum async nesting depth for table-reading `LANGUAGE sql` SRFs.
const SQL_SRF_DEPTH: u8 = 32;

thread_local! {
  static SQL_SRF_DEPTH_CNT: Cell<u8> = const { Cell::new(0) };
}

struct SqlSrfDepthGuard;

impl SqlSrfDepthGuard {
  fn enter() -> PgResult<Self> {
    SQL_SRF_DEPTH_CNT.with(|cell| {
      let depth = cell.get();
      if depth >= SQL_SRF_DEPTH {
        return Err(pg_error(
          "54001",
          "LANGUAGE sql recursion exceeds the maximum depth",
        ));
      }
      cell.set(depth + 1);
      Ok(Self)
    })
  }
}

impl Drop for SqlSrfDepthGuard {
  fn drop(&mut self) {
    SQL_SRF_DEPTH_CNT.with(|cell| {
      cell.set(cell.get().saturating_sub(1));
    });
  }
}

/// Materialized schema and rows from one asynchronous `LANGUAGE sql` SRF call.
#[derive(Clone)]
pub(super) struct SqlSrfOutcome {
  pub(super) ret_ty: SqlType,
  pub(super) out_col_ty_li: Vec<SqlType>,
  pub(super) row_li: Vec<Vec<OwnedDatum>>,
}

/// Pre-evaluated async `LANGUAGE sql` SRF outputs keyed by `TableFunc` node ID.
pub(super) type SqlSrfMap = HashMap<PlanId, SqlSrfOutcome>;

/// Boxed future returned by [`eval_sql_srf_map`] to break async recursion cycles.
type SqlSrfMapFut<'a> = Pin<Box<dyn Future<Output = PgResult<SqlSrfMap>> + 'a>>;

/// One standalone `TableFunc::ExtSrf` SQL call awaiting async evaluation.
struct PendingSqlSrf {
  plan_id: PlanId,
  routine: SqlRoutine,
  eval_arg_li: Vec<OwnedDatum>,
}

/// Inputs to build one `TableFunc::ExtSrf` physical operator.
pub(super) struct ExtSrfBuildReq<'a> {
  pub(super) plan_id: PlanId,
  pub(super) func: &'a TableFuncNode,
  pub(super) eval_arg_li: &'a [OwnedDatum],
  pub(super) sys_host: Option<&'a Rc<PgHost>>,
  pub(super) sql_srf: &'a SqlSrfMap,
}

/// Evaluates all non-correlated `__sql_udf:*` `TableFunc::ExtSrf` nodes in `plan_rc`.
///
/// Correlated `LATERAL` invocations whose arguments fail standalone evaluation
/// are left out of the returned map so `leaf` can evaluate them per outer row.
pub(super) fn eval_sql_srf_map<'a>(
  ctx: &'a BridgeCtx<'a>,
  plan_rc: &'a Rc<PlanIr>,
  param_li: &'a [OwnedDatum],
  sys_host: Option<&'a Rc<PgHost>>,
) -> SqlSrfMapFut<'a> {
  Box::pin(async move {
    let has_sql_srf = plan_rc.node_li.iter().any(|node| {
      matches!(
        node,
        PlanNode::TableFunc(tf)
          if tf.func == TableFunc::ExtSrf
            && tf
              .ext_func_name
              .as_ref()
              .is_some_and(|name| name.as_str().starts_with(SQL_UDF_PREFIX))
      )
    });
    if !has_sql_srf {
      return Ok(HashMap::default());
    }

    let routine_li = ctx
      .engine
      .tier2
      .sql_function_li(ctx.auth.tenant_id, ctx.auth.db_id);
    let mut routine_map = HashMap::with_capacity(routine_li.len());
    for routine in routine_li {
      routine_map.insert(routine.runtime_key(), routine);
    }
    if let Some(catalog) = ctx.catalog.as_deref() {
      for routine in &catalog.sql_func_li {
        routine_map
          .entry(routine.runtime_key())
          .or_insert_with(|| routine.clone());
      }
    }
    if routine_map.is_empty() {
      return Ok(HashMap::default());
    }

    let mut pending_li: Vec<PendingSqlSrf> = Vec::new();
    {
      let plan_ref = PlanIr::as_ref(plan_rc);
      let slot = SlotValue {
        param_li: param_li.to_vec(),
        ..SlotValue::default()
      };
      let env = EvalEnv {
        host: sys_host.map(Rc::as_ref),
        policy: dialect_policy::<PgDialect>(),
        now_micro: Some(ctx.stmt_now_micro),
        effect: sys_host.and_then(|host| host.effect()),
      };
      for (idx, node) in plan_rc.node_li.iter().enumerate() {
        let PlanNode::TableFunc(func) = node else {
          continue;
        };
        if func.func != TableFunc::ExtSrf {
          continue;
        }
        let Some(fname) = func.ext_func_name.as_ref().map(LocalHipStr::as_str) else {
          continue;
        };
        if !fname.starts_with(SQL_UDF_PREFIX) {
          continue;
        }
        let Some(routine) = routine_map.get(fname) else {
          continue;
        };
        let arg_li = extract_expr_ref_li(&plan_ref, func.arg_li.clone()).map_err(exec_diag)?;
        let mut eval_arg_li = Vec::with_capacity(arg_li.len());
        let mut needs_outer = false;
        for expr in arg_li {
          match eval_expr_env(&plan_ref, expr, &[], &slot, env) {
            Ok(val) => eval_arg_li.push(val),
            Err(_) => {
              needs_outer = true;
              break;
            }
          }
        }
        if needs_outer {
          continue;
        }
        let Ok(id_u32) = u32::try_from(idx) else {
          continue;
        };
        pending_li.push(PendingSqlSrf {
          plan_id: PlanId(id_u32),
          routine: routine.clone(),
          eval_arg_li,
        });
      }
    }

    if pending_li.is_empty() {
      return Ok(HashMap::default());
    }
    let _depth_guard = SqlSrfDepthGuard::enter()?;
    let Some(mut host) = ctx.routine_host() else {
      return Ok(HashMap::default());
    };
    let mut out_map = SqlSrfMap::with_capacity(pending_li.len());
    for PendingSqlSrf {
      plan_id,
      routine,
      eval_arg_li,
    } in pending_li
    {
      let row_li = if routine.strict && eval_arg_li.iter().any(OwnedDatum::is_null) {
        Vec::new()
      } else {
        exec_sql_srf_body(&mut host, &ctx.sequence, &routine.exec_body, &eval_arg_li).await?
      };
      out_map.insert(
        plan_id,
        SqlSrfOutcome {
          ret_ty: routine.ret_ty,
          out_col_ty_li: routine.out_col_li.iter().map(|(_, ty)| *ty).collect(),
          row_li,
        },
      );
    }
    Ok(out_map)
  })
}

async fn exec_sql_srf_body(
  host: &mut EmbedRoutineHost,
  sequence: &Rc<RefCell<SequenceState>>,
  exec_body: &str,
  eval_arg_li: &[OwnedDatum],
) -> PgResult<Vec<Vec<OwnedDatum>>> {
  let _eval_guard = SequenceEvalGuard::new(Rc::clone(sequence));
  let mut last_rows = Vec::new();
  for stmt in util::split_sql_stmt_li(exec_body) {
    let trimmed = stmt.trim();
    if trimmed.is_empty() {
      continue;
    }
    loop {
      match Box::pin(host.execute_sql(trimmed, eval_arg_li)).await {
        Ok(outcome) => {
          last_rows = outcome.row_li;
          break;
        }
        Err(PlError::SequenceRefill) => {
          host
            .refill_sequence_pending()
            .await
            .map_err(|err| Box::new(Tier2Error::from_pl(err).to_diag()))?;
        }
        Err(err) => return Err(Box::new(Tier2Error::from_pl(err).to_diag())),
      }
    }
  }
  Ok(last_rows)
}

/// Builds a [`ValuesExec`] for either a pre-evaluated SQL SRF or an extension SRF.
pub(super) fn build_ext_srf_exec(req: ExtSrfBuildReq<'_>) -> ExecResult<PhysExec> {
  let ExtSrfBuildReq {
    plan_id,
    func,
    eval_arg_li,
    sys_host,
    sql_srf,
  } = req;
  if let Some(outcome) = sql_srf.get(&plan_id) {
    return Ok(shape_srf_values(
      func,
      outcome.ret_ty,
      &outcome.out_col_ty_li,
      outcome.row_li.clone(),
    ));
  }
  let host = sys_host.ok_or(ExecError::Invalid(
    "session context missing for extension set-returning function",
  ))?;
  let fname = func.ext_func_name.as_ref().map_or("", LocalHipStr::as_str);
  let (func_def, raw_row_li) = eval_plugin_srf(host, fname, eval_arg_li)?;
  let out_col_ty_li: Vec<SqlType> = func_def.out_col_li.iter().map(|(_, ty)| *ty).collect();
  Ok(shape_srf_values(
    func,
    func_def.ret_ty,
    &out_col_ty_li,
    raw_row_li,
  ))
}

fn shape_srf_values(
  func: &TableFuncNode,
  ret_ty: SqlType,
  out_col_ty_li: &[SqlType],
  raw_row_li: Vec<Vec<OwnedDatum>>,
) -> PhysExec {
  let base_col_li = func.col_len.max(1) as usize;
  let col_cnt = if func.ordinality {
    base_col_li + 1
  } else {
    base_col_li
  };
  let mut out_ty = vec![SqlType::Unknown; col_cnt];
  for (i, ty) in out_ty.iter_mut().take(base_col_li).enumerate() {
    *ty = out_col_ty_li.get(i).copied().unwrap_or(ret_ty);
  }
  if func.ordinality
    && let Some(last) = out_ty.last_mut()
  {
    *last = SqlType::Int8;
  }
  let mut row_li = Vec::with_capacity(raw_row_li.len());
  for (row_idx, mut row) in raw_row_li.into_iter().enumerate() {
    while row.len() < base_col_li {
      row.push(OwnedDatum::Null);
    }
    for (col_idx, val) in row.iter().take(base_col_li).enumerate() {
      if out_ty[col_idx] == SqlType::Unknown
        && let Some(ty) = val.as_datum().sql_type()
      {
        out_ty[col_idx] = ty;
      }
    }
    if func.ordinality {
      row.truncate(base_col_li);
      row.push(OwnedDatum::Int8(
        i64::try_from(row_idx + 1).unwrap_or(i64::MAX),
      ));
    } else {
      row.truncate(base_col_li);
    }
    row_li.push(row);
  }
  PhysExec::Values(ValuesExec::new(out_ty, row_li))
}
