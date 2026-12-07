//! Shared mock host for the integration tests.

#![expect(dead_code, reason = "shared test support used by several test files")]

use std::collections::VecDeque;

use anydb_base::OwnedDatum;
use anydb_plpgsql::{
  ColumnDesc, CompiledFunction, Error, Notice, NoticeLevel, PlSqlHost, Result, SqlOutcome,
  compile_create,
};

/// Host that records every call and replays queued results.
#[derive(Default)]
pub struct MockHost {
  /// Current implicit savepoint depth.
  pub depth: u32,
  /// Deepest savepoint depth observed.
  pub max_depth: u32,
  /// `push_savepoint` calls.
  pub push_cnt: u32,
  /// `release_savepoint` calls.
  pub release_cnt: u32,
  /// `rollback_savepoint` calls.
  pub rollback_cnt: u32,
  /// `commit` calls.
  pub commit_cnt: u32,
  /// `rollback_txn` calls.
  pub rollback_txn_cnt: u32,
  /// Prepared SQL texts, indexed by plan id.
  pub plan_li: Vec<String>,
  /// `prepare` calls, including cache hits.
  pub prepare_cnt: u32,
  /// Executions in order: SQL text plus bound parameters.
  pub call_li: Vec<(String, Vec<OwnedDatum>)>,
  /// Queued outcomes consumed by `execute`.
  pub pending_li: VecDeque<SqlOutcome>,
  /// Non-fatal notices.
  pub notice_li: Vec<(NoticeLevel, String)>,
  /// Expressions delegated to the host.
  pub eval_li: Vec<(String, Vec<OwnedDatum>)>,
}

impl MockHost {
  /// Creates an empty host.
  pub fn new() -> Self {
    Self::default()
  }

  /// Queues one execution result.
  pub fn push_result(&mut self, outcome: SqlOutcome) {
    self.pending_li.push_back(outcome);
  }

  /// Queues one execution result and returns the host.
  pub fn with_result(mut self, outcome: SqlOutcome) -> Self {
    self.push_result(outcome);
    self
  }

  /// SQL texts executed in order.
  pub fn sql_li(&self) -> Vec<&str> {
    self.call_li.iter().map(|(sql, _)| sql.as_str()).collect()
  }

  /// Parameters of the last execution.
  pub fn last_param_li(&self) -> Vec<OwnedDatum> {
    self
      .call_li
      .last()
      .map(|(_, param_li)| param_li.clone())
      .unwrap_or_default()
  }
}

impl PlSqlHost for MockHost {
  type Plan = u32;

  fn prepare(&mut self, sql: &str) -> Result<Self::Plan> {
    self.prepare_cnt += 1;
    if let Some(idx) = self.plan_li.iter().position(|cached| cached == sql) {
      return Ok(idx as u32);
    }
    let id = self.plan_li.len() as u32;
    self.plan_li.push(sql.to_owned());
    Ok(id)
  }

  fn execute(&mut self, plan: Self::Plan, param_li: &[OwnedDatum]) -> Result<SqlOutcome> {
    let sql = self
      .plan_li
      .get(plan as usize)
      .cloned()
      .ok_or_else(|| Error::raise("XX000", "unknown plan"))?;
    self.call_li.push((sql, param_li.to_vec()));
    Ok(
      self
        .pending_li
        .pop_front()
        .unwrap_or_else(|| SqlOutcome::tagged("OK")),
    )
  }

  fn eval_expr(&mut self, sql: &str, param_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    self.eval_li.push((sql.to_owned(), param_li.to_vec()));
    if sql == "SELECT 1 / 0" {
      return Err(Error::raise("22012", "division by zero"));
    }
    if sql == "now()" {
      return Ok(OwnedDatum::Text("2026-01-01 00:00:00+00".into()));
    }
    if sql == "abs($1)"
      && let Some(OwnedDatum::Int4(value)) = param_li.first()
    {
      return Ok(OwnedDatum::Int4(value.abs()));
    }
    if sql == "upper($1)"
      && let Some(OwnedDatum::Text(value)) = param_li.first()
    {
      return Ok(OwnedDatum::Text(value.to_uppercase()));
    }
    if let Some(type_name) = sql.strip_prefix("$1::") {
      let Some(value) = param_li.first() else {
        return Ok(OwnedDatum::Null);
      };
      return cast(value, type_name);
    }
    Ok(OwnedDatum::Null)
  }

  fn push_savepoint(&mut self) -> Result<()> {
    self.push_cnt += 1;
    self.depth += 1;
    self.max_depth = self.max_depth.max(self.depth);
    Ok(())
  }

  fn release_savepoint(&mut self) -> Result<()> {
    self.release_cnt += 1;
    self.depth = self.depth.saturating_sub(1);
    Ok(())
  }

  fn rollback_savepoint(&mut self) -> Result<()> {
    self.rollback_cnt += 1;
    self.depth = self.depth.saturating_sub(1);
    Ok(())
  }

  fn savepoint_depth(&self) -> u32 {
    self.depth
  }

  fn commit(&mut self) -> Result<()> {
    self.commit_cnt += 1;
    Ok(())
  }

  fn rollback_txn(&mut self) -> Result<()> {
    self.rollback_txn_cnt += 1;
    Ok(())
  }

  fn notice(&mut self, notice: &Notice<'_>) {
    self
      .notice_li
      .push((notice.level, notice.message.to_owned()));
  }
}

fn cast(value: &OwnedDatum, type_name: &str) -> Result<OwnedDatum> {
  match type_name.to_ascii_lowercase().as_str() {
    "int" | "int4" | "integer" => match value {
      OwnedDatum::Text(text) => text
        .parse::<i32>()
        .map(OwnedDatum::Int4)
        .map_err(|_| Error::raise("22P02", "invalid input syntax for integer")),
      OwnedDatum::Int4(value) => Ok(OwnedDatum::Int4(*value)),
      OwnedDatum::Int8(value) => Ok(OwnedDatum::Int4(*value as i32)),
      _ => Err(Error::raise("42846", "cannot cast")),
    },
    "text" => Ok(OwnedDatum::Text(datum_text(value).into())),
    _ => Ok(value.clone()),
  }
}

fn datum_text(value: &OwnedDatum) -> String {
  match value {
    OwnedDatum::Null => String::new(),
    OwnedDatum::Bool(value) => value.to_string(),
    OwnedDatum::Int1(value) => value.to_string(),
    OwnedDatum::Uint1(value) => value.to_string(),
    OwnedDatum::Int2(value) => value.to_string(),
    OwnedDatum::Uint2(value) => value.to_string(),
    OwnedDatum::Int4(value) => value.to_string(),
    OwnedDatum::Uint4(value) => value.to_string(),
    OwnedDatum::Int8(value) => value.to_string(),
    OwnedDatum::Uint8(value) => value.to_string(),
    OwnedDatum::Int128(value) => value.to_string(),
    OwnedDatum::Uint128(value) => value.to_string(),
    OwnedDatum::Float4(value) => value.to_string(),
    OwnedDatum::Float8(value) => value.to_string(),
    OwnedDatum::Text(value) => value.to_string(),
    other => format!("{other:?}"),
  }
}

/// Builds an outcome with named columns and rows.
pub fn outcome(name_li: &[&str], row_li: Vec<Vec<OwnedDatum>>) -> SqlOutcome {
  let column_li = name_li
    .iter()
    .map(|name| ColumnDesc {
      name: (*name).to_owned(),
      type_oid: 0,
    })
    .collect();
  SqlOutcome::result(column_li, row_li)
}

/// Compiles a `CREATE FUNCTION` statement, panicking on syntax errors.
pub fn compile(src: &str) -> CompiledFunction {
  compile_create(src).expect("function compiles")
}
