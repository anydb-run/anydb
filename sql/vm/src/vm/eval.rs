use anydb_base::OwnedDatum;
use anydb_sql_dialect::SqlDialect;
use hio_exec::cold_stack;

use super::RoutineVm;
use crate::{
  Error, Result,
  expr::{ExprInterp, RoutineExpr, Step},
  host::RoutineHostSpi,
};

impl<H: RoutineHostSpi, D: SqlDialect> RoutineVm<H, D> {
  /// Evaluates one scalar expression, awaiting the host for embedded host ops.
  ///
  /// The evaluation itself is the crate's single task-stack path in
  /// [`ExprInterp`]; this loop only feeds the pending host operations the
  /// engine reports, so nested host expressions never recurse natively.
  #[inline(never)]
  pub(super) async fn eval_value(&mut self, expr: &RoutineExpr) -> Result<OwnedDatum> {
    let mut interp = ExprInterp::hosted(expr, &self.scope, self.policy, self.found, 0);
    loop {
      match interp.step()? {
        Step::Done(value) => return Ok(value),
        Step::HostNeeded { op, arg_li } => {
          let value = cold_stack(self.host.eval_host_op(op, &arg_li)).await?;
          interp.supply(value);
        }
      }
    }
  }

  #[inline(never)]
  pub(super) async fn eval_arg_li(&mut self, arg_li: &[RoutineExpr]) -> Result<Vec<OwnedDatum>> {
    let mut out = Vec::with_capacity(arg_li.len());
    for expr in arg_li {
      out.push(self.eval_value(expr).await?);
    }
    Ok(out)
  }

  #[inline(never)]
  pub(super) async fn eval_condition(&mut self, condition: &RoutineExpr) -> Result<bool> {
    let value = self.eval_value(condition).await?;
    if self.policy.is_null(&value) {
      return Ok(false);
    }
    match value {
      OwnedDatum::Bool(flag) => Ok(flag),
      _ => Err(Error::NotBoolean),
    }
  }
}
