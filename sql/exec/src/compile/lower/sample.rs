// `TABLESAMPLE` lowering and sampling argument evaluation.

use anydb_base::SqlDiag;
use anydb_plan::ir::{TableSampleMethod, TableSamplePlan};

use crate::scan::{SampleMethod, TableSampleExec};

impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvStore> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  /// Lowers a `TABLESAMPLE` scan by wrapping one plain table-scan leaf.
  fn build_sample(
    &mut self,
    scan: &anydb_plan::ScanNode,
    sample: &TableSamplePlan,
  ) -> Result<PhysExec<B>> {
    let method = match sample.method {
      TableSampleMethod::Bernoulli => {
        SampleMethod::Bernoulli(self.sample_percent(sample.rate)? / 100.0)
      }
      TableSampleMethod::System => SampleMethod::System(self.sample_percent(sample.rate)? / 100.0),
      // `REGIONS()` is the dialect spelling; storage exposes physical key
      // ranges, so the executor reads one row per range.
      TableSampleMethod::Regions => SampleMethod::Ranges,
    };
    let seed = match sample.repeatable {
      Some(expr) => Some(self.sample_scalar(expr, false)?.to_bits()),
      None => None,
    };
    // Build a fresh predicate-free scan node so the storage leaf builder cannot
    // fold an enclosing WHERE clause into an index or point lookup, which
    // would bypass sampling. The copied node keeps the projection and system
    // columns of the real scan.
    let mut temp = (*self.plan).clone();
    let mut scan_copy = scan.clone();
    scan_copy.filter = None;
    let fake_id = temp.push_node(PlanNode::Scan(Box::new(scan_copy)))?;
    let built = {
      let plan_ref = PlanIr::as_ref(&temp);
      self.leaf.borrow_mut().build_leaf_with_outer(
        &plan_ref,
        fake_id,
        self.outer_shared.as_ref(),
      )?
    };
    let Some(scan_box) = built else {
      return Err(Error::Unsupported("TABLESAMPLE requires a table scan leaf"));
    };
    let PhysExec::Scan(scan_box) = *scan_box else {
      return Err(Error::Unsupported("TABLESAMPLE requires a table scan leaf"));
    };
    let ScanExec::Table(table_scan) = *scan_box else {
      return Err(Error::Unsupported("TABLESAMPLE requires a table scan leaf"));
    };
    let mut exec = TableSampleExec::from_part(table_scan.into_sample_part(), method);
    if let Some(seed) = seed {
      exec = exec.with_seed(seed);
    }
    if let Some(filter) = scan.filter {
      exec = exec.with_residual(self.pred(filter));
    }
    Ok(PhysExec::Scan(Box::new(ScanExec::Sample(exec))))
  }

  /// Evaluates a `TABLESAMPLE` percentage expression.
  fn sample_percent(&self, expr: Option<ExprId>) -> Result<f64> {
    let expr = expr.ok_or(Error::Invalid("TABLESAMPLE percentage is missing"))?;
    self.sample_scalar(expr, true)
  }

  /// Evaluates one `TABLESAMPLE` scalar argument.
  fn sample_scalar(&self, expr: ExprId, percent: bool) -> Result<f64> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let slot = SlotValue {
      param_li: self.param_li.clone(),
      ..SlotValue::default()
    };
    let value = eval_expr_env(&plan_ref, expr, &[], &slot, self.env())?;
    if value.is_null() {
      let sqlstate = if percent { "2202H" } else { "2202G" };
      let message = if percent {
        "TABLESAMPLE parameter cannot be null"
      } else {
        "TABLESAMPLE REPEATABLE parameter cannot be null"
      };
      return Err(Error::Diag(Box::new(SqlDiag::new(sqlstate, message))));
    }
    let Some(value) = sample_datum_f64(&value) else {
      return Err(Error::Diag(Box::new(SqlDiag::new(
        "2202H",
        "TABLESAMPLE parameter is not a number",
      ))));
    };
    if percent && (value.is_nan() || !(0.0..=100.0).contains(&value)) {
      return Err(Error::Diag(Box::new(SqlDiag::new(
        "22023",
        "sample percentage must be between 0 and 100",
      ))));
    }
    Ok(value)
  }
}
