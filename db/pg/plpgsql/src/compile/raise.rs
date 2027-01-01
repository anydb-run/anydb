//! `RAISE` statement lowering, message folding, and `ERRCODE` condition resolution.

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  DeclareStmt, Diagnostic, HostOp, RaiseFormat, RaiseLevel, RaiseOption, RaiseStmt, RoutineExpr,
  RoutineStmt, SqlState,
};
use hipstr::LocalHipStr;

use super::{Compiler, expr::host_expr};
use crate::{
  ast::{ExprAst, ExprKind, RaiseAst, RaiseLevel as AstRaiseLevel, RaiseOption as AstRaiseOption},
  error::{Error, Result, condition_sqlstate},
  value::format_datum,
};

impl Compiler {
  /// Lowers one `RAISE` statement onto the shared VM.
  pub(super) fn lower_raise(
    &mut self,
    raise: &RaiseAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    if let Some(sqlstate) = &raise.sqlstate
      && (sqlstate.len() != 5 || !sqlstate.bytes().all(|byte| byte.is_ascii_alphanumeric()))
    {
      return Err(Error::InvalidParam(format!(
        "invalid SQLSTATE \"{sqlstate}\""
      )));
    }
    if raise.rethrow {
      body.push(RoutineStmt::Rethrow);
      return Ok(());
    }
    check_raise_format(&raise.format, &raise.arg_li)?;
    let level = raise_level(raise.level);
    let using_li = self.lower_raise_option_li(raise, body, temp_li)?;
    if raise.level == AstRaiseLevel::Exception {
      if let Some(message) = static_raise_message(&raise.format, &raise.arg_li)? {
        let sqlstate = raise
          .sqlstate
          .clone()
          .map_or(Ok(SqlState::RAISE_EXCEPTION), |code| {
            SqlState::new(&code)
              .ok_or_else(|| Error::InvalidParam(format!("invalid SQLSTATE \"{code}\"")))
          })?;
        let context = format!("PL/pgSQL function {}", self.display_name());
        let condition = Diagnostic::new(sqlstate, message).with_context(context);
        body.push(RoutineStmt::Raise(Box::new(RaiseStmt {
          level,
          format: RaiseFormat::Condition,
          condition: Some(condition),
          message: None,
          arg_li: Vec::new(),
          using_li,
        })));
        return Ok(());
      }
      // A runtime format cannot be folded, so expand it through the host
      // adapter and keep the condition's context line.
      let format_expr = match &raise.format {
        Some(format) => self.lower_expr(format, body, temp_li)?,
        None => RoutineExpr::Constant(OwnedDatum::Text(LocalHipStr::from("raised condition"))),
      };
      let mut marker_arg_li = Vec::with_capacity(raise.arg_li.len().saturating_add(1));
      marker_arg_li.push(format_expr);
      marker_arg_li.extend(self.lower_expr_li(&raise.arg_li, body, temp_li)?);
      let message = host_expr(HostOp::Format, marker_arg_li);
      let sqlstate = raise
        .sqlstate
        .clone()
        .map_or(Ok(SqlState::RAISE_EXCEPTION), |code| {
          SqlState::new(&code)
            .ok_or_else(|| Error::InvalidParam(format!("invalid SQLSTATE \"{code}\"")))
        })?;
      let context = format!("PL/pgSQL function {}", self.display_name());
      let condition = Diagnostic::new(sqlstate, "raised condition").with_context(context);
      let mut using_li = using_li;
      // `USING MESSAGE` still wins because it is applied after this entry.
      using_li.insert(0, (RaiseOption::Message, message));
      body.push(RoutineStmt::Raise(Box::new(RaiseStmt {
        level,
        format: RaiseFormat::Condition,
        condition: Some(condition),
        message: None,
        arg_li: Vec::new(),
        using_li,
      })));
      return Ok(());
    }
    let message = match &raise.format {
      Some(format) => Some(self.lower_expr(format, body, temp_li)?),
      None => None,
    };
    let arg_li = self.lower_expr_li(&raise.arg_li, body, temp_li)?;
    let mut using_li = using_li;
    using_li.push((
      RaiseOption::Errcode,
      RoutineExpr::Constant(OwnedDatum::Text(LocalHipStr::from(level_code(raise.level)))),
    ));
    body.push(RoutineStmt::Raise(Box::new(RaiseStmt {
      level,
      format: RaiseFormat::Message,
      condition: None,
      message,
      arg_li,
      using_li,
    })));
    Ok(())
  }

  fn lower_raise_option_li(
    &mut self,
    raise: &RaiseAst,
    body: &mut Vec<RoutineStmt>,
    temp_li: &mut Vec<DeclareStmt>,
  ) -> Result<Vec<(RaiseOption, RoutineExpr)>> {
    let mut option_li = Vec::with_capacity(raise.option_li.len());
    for (option, expr) in &raise.option_li {
      let value = self.lower_expr(expr, body, temp_li)?;
      let value = if *option == AstRaiseOption::Errcode {
        map_errcode(value)
      } else {
        value
      };
      option_li.push((raise_option(*option), value));
    }
    Ok(option_li)
  }

  fn display_name(&self) -> &str {
    if self.name.is_empty() {
      "DO block"
    } else {
      self.name.as_str()
    }
  }
}

/// Validates placeholder count when `format` is a static text literal.
fn check_raise_format(format: &Option<ExprAst>, arg_li: &[ExprAst]) -> Result<()> {
  let template = match format {
    None => {
      if arg_li.is_empty() {
        return Ok(());
      }
      return Err(Error::raise(
        "42601",
        "too many parameters specified for RAISE",
      ));
    }
    Some(expr) => match &expr.kind {
      ExprKind::Const(OwnedDatum::Text(text)) => text.as_str(),
      _ => return Ok(()),
    },
  };
  let expected = count_placeholders(template);
  if expected < arg_li.len() {
    return Err(Error::raise(
      "42601",
      "too many parameters specified for RAISE",
    ));
  }
  if expected > arg_li.len() {
    return Err(Error::raise(
      "42601",
      "too few parameters specified for RAISE",
    ));
  }
  Ok(())
}

/// Counts single `%` placeholders in one `RAISE` format string (`%%` is literal).
fn count_placeholders(template: &str) -> usize {
  let mut count = 0usize;
  let mut rest = template;
  while let Some(position) = rest.find('%') {
    let tail = &rest[position + 1..];
    if let Some(tail) = tail.strip_prefix('%') {
      rest = tail;
    } else {
      count += 1;
      rest = tail;
    }
  }
  count
}

/// Expands one `RAISE` message when the format and every argument are literal.
///
/// The shared VM attaches no context to runtime-formatted messages, so folding
/// a constant template here keeps `PG_EXCEPTION_CONTEXT` populated.
pub(super) fn static_raise_message(
  format: &Option<ExprAst>,
  arg_li: &[ExprAst],
) -> Result<Option<LocalHipStr<'static>>> {
  check_raise_format(format, arg_li)?;
  let template = match format {
    None => String::from("raised condition"),
    Some(expr) => match &expr.kind {
      ExprKind::Const(OwnedDatum::Text(text)) => text.as_str().to_owned(),
      _ => return Ok(None),
    },
  };
  let mut value_li = Vec::with_capacity(arg_li.len());
  for arg in arg_li {
    let ExprKind::Const(value) = &arg.kind else {
      return Ok(None);
    };
    value_li.push(value.clone());
  }
  Ok(Some(expand_percent(&template, &value_li)?))
}

/// Applies `%` substitution to one `RAISE` template.
fn expand_percent(template: &str, arg_li: &[OwnedDatum]) -> Result<LocalHipStr<'static>> {
  let mut out = String::new();
  let mut rest = template;
  let mut index = 0usize;
  while let Some(position) = rest.find('%') {
    out.push_str(&rest[..position]);
    let tail = &rest[position + 1..];
    if let Some(tail) = tail.strip_prefix('%') {
      out.push('%');
      rest = tail;
    } else if let Some(value) = arg_li.get(index) {
      out.push_str(&format_raise_arg(value));
      index += 1;
      rest = tail;
    } else {
      return Err(Error::raise(
        "42601",
        "too few parameters specified for RAISE",
      ));
    }
  }
  if index != arg_li.len() {
    return Err(Error::raise(
      "42601",
      "too many parameters specified for RAISE",
    ));
  }
  out.push_str(rest);
  Ok(LocalHipStr::from(out))
}

/// Formats one `RAISE` argument the way the shared VM does.
fn format_raise_arg(value: &OwnedDatum) -> String {
  if value.is_null() {
    String::from("<NULL>")
  } else {
    format_datum(value)
  }
}

/// Resolves a constant named condition in `USING ERRCODE` to its SQLSTATE.
fn map_errcode(value: RoutineExpr) -> RoutineExpr {
  let code = match &value {
    RoutineExpr::Constant(OwnedDatum::Text(text)) => text.as_str().to_owned(),
    _ => return value,
  };
  if code.len() == 5 && code.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
    return value;
  }
  match condition_sqlstate(&code) {
    Some(sqlstate) => RoutineExpr::Constant(OwnedDatum::Text(LocalHipStr::from(sqlstate))),
    None => value,
  }
}

fn raise_level(level: AstRaiseLevel) -> RaiseLevel {
  match level {
    AstRaiseLevel::Debug => RaiseLevel::Debug,
    AstRaiseLevel::Log => RaiseLevel::Log,
    AstRaiseLevel::Info => RaiseLevel::Info,
    AstRaiseLevel::Notice => RaiseLevel::Notice,
    AstRaiseLevel::Warning => RaiseLevel::Warning,
    AstRaiseLevel::Exception => RaiseLevel::Exception,
  }
}

fn level_code(level: AstRaiseLevel) -> &'static str {
  match level {
    AstRaiseLevel::Debug => "D0001",
    AstRaiseLevel::Log => "L0001",
    AstRaiseLevel::Info => "I0001",
    AstRaiseLevel::Notice => "N0001",
    AstRaiseLevel::Warning => "W0001",
    AstRaiseLevel::Exception => "P0001",
  }
}

fn raise_option(option: AstRaiseOption) -> RaiseOption {
  match option {
    AstRaiseOption::Message => RaiseOption::Message,
    AstRaiseOption::Detail => RaiseOption::Detail,
    AstRaiseOption::Hint => RaiseOption::Hint,
    AstRaiseOption::Errcode => RaiseOption::Errcode,
    AstRaiseOption::Column => RaiseOption::Column,
    AstRaiseOption::Constraint => RaiseOption::Constraint,
    AstRaiseOption::Datatype => RaiseOption::Datatype,
    AstRaiseOption::Table => RaiseOption::Table,
    AstRaiseOption::Schema => RaiseOption::Schema,
  }
}
