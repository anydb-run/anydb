//! Extracted SQL routine call arguments and named-notation binding.

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_pg_err::SQLSTATE_UNDEFINED_FUNCTION;
use anydb_pg_parser::{
  AstArena, Expr, ExprAstId, Literal, Node, NodeList, Parsed, Stmt, StmtId, StrKind, UnaryOp, parse,
};
use anydb_pg_plpgsql::CompiledFunction;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use super::{
  EmbedSqlSession,
  text::{dotted_ident_name, select_call_target},
  tier2_lit::record_tier2_reparse,
};
use crate::tier2::{FuncSigKey, SqlRoutine};

/// One extracted argument value from a parsed `CALL` or `SELECT fn(...)` invocation.
pub(crate) enum ParsedArgValue<'a> {
  /// Positional parameter slot (zero-based) and its raw source slice.
  Param(usize, &'a str),
  /// Compile-time literal value.
  Literal(OwnedDatum),
  /// General SQL expression slice evaluated via `SELECT`.
  Expr(&'a str),
}

/// One extracted argument from a parsed `CALL` or `SELECT fn(...)` invocation.
pub(crate) enum ParsedRoutineArg<'a> {
  /// Positional argument value.
  Positional(ParsedArgValue<'a>),
  /// Named argument value (`name => value`).
  Named {
    name: String,
    value: ParsedArgValue<'a>,
  },
}

/// Failure when mapping named call arguments onto declared parameter slots.
pub(crate) enum NamedArgError {
  /// The routine exposes no declared parameter names.
  NoNames,
  /// The named argument does not match any parameter.
  Unknown(String),
  /// The same parameter was supplied more than once.
  Duplicate(String),
  /// A positional argument followed a named one.
  PositionalAfterNamed,
  /// More positional arguments than declared parameters.
  TooMany,
}

impl NamedArgError {
  /// Formats the PostgreSQL-style diagnostic message.
  pub(crate) fn message(&self) -> String {
    match self {
      Self::NoNames => String::from("routine has no named parameters"),
      Self::Unknown(name) => format!("routine has no parameter named \"{name}\""),
      Self::Duplicate(name) if name.is_empty() => String::from("argument name used more than once"),
      Self::Duplicate(name) => format!("argument name \"{name}\" used more than once"),
      Self::PositionalAfterNamed => {
        String::from("positional argument cannot follow named argument")
      }
      Self::TooMany => String::from("too many arguments for routine"),
    }
  }
}

/// Bound argument slot entry: `(slot_index, optional_arg_name, arg_value)`.
type BoundArgSlot<'a, 'b> = (usize, Option<&'a str>, &'a ParsedArgValue<'b>);

/// Resolves named arguments onto declared parameter slots.
///
/// Positional arguments fill slots from the start; named arguments match a
/// declared parameter case-insensitively. `None` marks an omitted slot.
pub(crate) fn bind_named_arg_slot_li<'a, 'b>(
  arg_li: &'a [ParsedRoutineArg<'b>],
  param_name_li: &[String],
) -> Result<Vec<Option<&'a ParsedArgValue<'b>>>, NamedArgError> {
  let has_named = arg_li
    .iter()
    .any(|arg| matches!(arg, ParsedRoutineArg::Named { .. }));
  if !has_named {
    let mut out = Vec::with_capacity(arg_li.len());
    for arg in arg_li {
      if let ParsedRoutineArg::Positional(value) = arg {
        out.push(Some(value));
      }
    }
    return Ok(out);
  }
  if param_name_li.is_empty() {
    return Err(NamedArgError::NoNames);
  }
  let mut plan_li: Vec<BoundArgSlot<'a, 'b>> = Vec::with_capacity(arg_li.len());
  let mut positional_idx = 0usize;
  let mut named_seen = false;
  for arg in arg_li {
    match arg {
      ParsedRoutineArg::Positional(value) => {
        if named_seen {
          return Err(NamedArgError::PositionalAfterNamed);
        }
        if positional_idx >= param_name_li.len() {
          return Err(NamedArgError::TooMany);
        }
        plan_li.push((positional_idx, None, value));
        positional_idx += 1;
      }
      ParsedRoutineArg::Named { name, value } => {
        named_seen = true;
        let Some(idx) = param_name_li
          .iter()
          .position(|param| !param.is_empty() && param.eq_ignore_ascii_case(name.as_str()))
        else {
          return Err(NamedArgError::Unknown(name.as_str().to_owned()));
        };
        plan_li.push((idx, Some(name.as_str()), value));
      }
    }
  }
  let mut slot_len = 0usize;
  for (idx, ..) in &plan_li {
    if *idx + 1 > slot_len {
      slot_len = *idx + 1;
    }
  }
  let mut out: Vec<Option<&'a ParsedArgValue<'b>>> = vec![None; slot_len];
  for (idx, name, value) in plan_li {
    if out.get(idx).is_some_and(Option::is_some) {
      return Err(NamedArgError::Duplicate(
        name.map(|value| value.to_owned()).unwrap_or_default(),
      ));
    }
    if let Some(slot) = out.get_mut(idx) {
      *slot = Some(value);
    }
  }
  Ok(out)
}

/// Selects declared parameter names matching every supplied named argument.
pub(crate) fn routine_param_name_li(
  pl_cand_li: &[(FuncSigKey, CompiledFunction)],
  sql_cand_li: &[SqlRoutine],
  named_name_li: &[&str],
) -> Option<Vec<String>> {
  if named_name_li.is_empty() {
    return None;
  }
  let covers = |names: &[String]| {
    named_name_li.iter().all(|wanted| {
      names
        .iter()
        .any(|name| !name.is_empty() && name.eq_ignore_ascii_case(wanted))
    })
  };
  let mut chosen: Option<Vec<String>> = None;
  for (_, compiled) in pl_cand_li {
    let names: Vec<String> = compiled
      .param_li
      .iter()
      .filter(|param| param.mode.is_input())
      .map(|param| param.name.clone().unwrap_or_default())
      .collect();
    if !covers(&names) {
      continue;
    }
    if let Some(existing) = &chosen {
      if existing != &names {
        return None;
      }
    } else {
      chosen = Some(names);
    }
  }
  for routine in sql_cand_li {
    let names = routine.arg_name_li.clone();
    if !covers(&names) {
      continue;
    }
    if let Some(existing) = &chosen {
      if existing != &names {
        return None;
      }
    } else {
      chosen = Some(names);
    }
  }
  chosen
}

/// Parsed `(qualified_name, column_label, arguments)` of a direct routine call.
pub(crate) type ParsedRoutineCall<'a> = (String, String, Vec<ParsedRoutineArg<'a>>);

/// Extracts `(qualified_name, col_label, arg_li)` from an already-parsed AST.
pub(super) fn extract_routine_call_ast<'a>(
  parsed: &Parsed<'_>,
  stmt_id: StmtId,
  src: &'a str,
  select_only: bool,
) -> Option<ParsedRoutineCall<'a>> {
  let (fn_nodes, arg_nodes) = match parsed.stmt(stmt_id) {
    Stmt::Call(call) if !select_only => (call.function, call.arg_li),
    Stmt::Select(_) => select_call_target(parsed, stmt_id)?,
    _ => return None,
  };
  let name = dotted_ident_name(&parsed.arena, fn_nodes)?;
  let col_label = parsed
    .arena
    .list_slice(fn_nodes)
    .last()
    .and_then(|&id| match parsed.arena.node(id) {
      Node::Ident(ident) => Some(ident.as_str().to_owned()),
      _ => None,
    })
    .unwrap_or_else(|| name.clone());
  let arg_li = extract_routine_arg_li(&parsed.arena, arg_nodes, src);
  Some((name, col_label, arg_li))
}

/// Parses `CALL` or simple `SELECT fn(...)` into `(qualified_name, col_label, arg_li)`
/// and records a top-level dispatch re-parse for `PG2_06` diagnostics.
pub(crate) fn parse_routine_call_ast<'a>(
  text: &'a str,
  select_only: bool,
) -> Option<ParsedRoutineCall<'a>> {
  record_tier2_reparse();
  parse_routine_call_ast_raw(text, select_only)
}

/// Parses `CALL` or simple `SELECT fn(...)` without touching the top-level
/// dispatch re-parse counter (used by nested `pl_host` inspection).
pub(crate) fn parse_routine_call_ast_raw<'a>(
  text: &'a str,
  select_only: bool,
) -> Option<ParsedRoutineCall<'a>> {
  let parsed = parse(text).ok()?;
  let &stmt_id = parsed.stmt_li.first()?;
  extract_routine_call_ast(&parsed, stmt_id, text, select_only)
}

/// Converts AST call arguments into [`ParsedRoutineArg`] items.
pub(super) fn extract_routine_arg_li<'a>(
  arena: &AstArena<'_>,
  arg_li: NodeList,
  src: &'a str,
) -> Vec<ParsedRoutineArg<'a>> {
  arena
    .list_slice(arg_li)
    .iter()
    .map(|&id| match arena.node(id) {
      Node::Expr(_) => {
        ParsedRoutineArg::Positional(arg_value_from_expr(arena, ExprAstId(id.0), src))
      }
      Node::NamedArg(named) => ParsedRoutineArg::Named {
        name: named.name.as_str().to_owned(),
        value: arg_value_from_expr(arena, named.value, src),
      },
      node => ParsedRoutineArg::Positional(ParsedArgValue::Expr(node.span().slice(src).trim())),
    })
    .collect()
}

/// Converts one AST expression node into a [`ParsedArgValue`].
fn arg_value_from_expr<'a>(
  arena: &AstArena<'_>,
  expr_id: ExprAstId,
  src: &'a str,
) -> ParsedArgValue<'a> {
  let expr = arena.expr(expr_id);
  let slice = expr.span().slice(src).trim();
  match expr {
    Expr::Param { id, .. } => id
      .checked_sub(1)
      .map_or(ParsedArgValue::Expr(slice), |slot| {
        ParsedArgValue::Param(slot as usize, slice)
      }),
    Expr::Literal { lit, .. } => {
      literal_ast_datum(lit, false).map_or(ParsedArgValue::Expr(slice), ParsedArgValue::Literal)
    }
    Expr::Unary {
      op: op @ (UnaryOp::Plus | UnaryOp::Minus),
      expr: inner,
      ..
    } => match arena.expr(*inner) {
      Expr::Literal {
        lit: lit @ Literal::Number { .. },
        ..
      } => literal_ast_datum(lit, *op == UnaryOp::Minus)
        .map_or(ParsedArgValue::Expr(slice), ParsedArgValue::Literal),
      _ => ParsedArgValue::Expr(slice),
    },
    _ => ParsedArgValue::Expr(slice),
  }
}

/// Materializes a numeric, boolean, string, or null AST literal into a datum.
fn literal_ast_datum(lit: &Literal<'_>, negated: bool) -> Option<OwnedDatum> {
  match lit {
    Literal::Null if !negated => Some(OwnedDatum::Null),
    Literal::Bool(val) if !negated => Some(OwnedDatum::Bool(*val)),
    Literal::String { value, kind } if !negated && !matches!(kind, StrKind::Bit | StrKind::Hex) => {
      Some(OwnedDatum::Text(LocalHipStr::from(value.as_str())))
    }
    Literal::Number { text, .. } => {
      let mut cleaned = String::with_capacity(text.len() + usize::from(negated));
      if negated {
        cleaned.push('-');
      }
      for ch in text.chars() {
        if ch != '_' {
          cleaned.push(ch);
        }
      }
      cleaned
        .parse::<i64>()
        .map(OwnedDatum::Int8)
        .ok()
        .or_else(|| cleaned.parse::<f64>().ok().map(OwnedDatum::Float8))
    }
    _ => None,
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Evaluates the pre-parsed argument expressions of one `CALL` / `SELECT fn(...)`
  /// with declared parameter names for named notation.
  ///
  /// Literal and bare `$N` positional parameter arguments resolve directly; any
  /// remaining expression list is evaluated by a single `SELECT` batch with
  /// `param_li` bound so `SELECT fn($1 + 1, $2)` forwards the evaluated values.
  pub(super) async fn eval_parsed_routine_arg_li_named(
    &mut self,
    arg_li: &[ParsedRoutineArg<'_>],
    param_name_li: &[String],
    param_li: &[OwnedDatum],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<OwnedDatum>> {
    if arg_li.is_empty() {
      return Ok(Vec::new());
    }
    let slot_li = bind_named_arg_slot_li(arg_li, param_name_li)
      .map_err(|err| pg_error(SQLSTATE_UNDEFINED_FUNCTION, err.message()))?;
    let mut out = vec![OwnedDatum::Null; slot_li.len()];
    let mut expr_idx_li: Vec<usize> = Vec::new();
    let mut expr_sql_li: Vec<&str> = Vec::new();
    for (idx, slot) in slot_li.iter().enumerate() {
      match slot {
        None => {}
        Some(ParsedArgValue::Param(slot, raw)) => {
          if let Some(val) = param_li.get(*slot).cloned() {
            out[idx] = val;
          } else {
            expr_idx_li.push(idx);
            expr_sql_li.push(*raw);
          }
        }
        Some(ParsedArgValue::Literal(val)) => out[idx] = val.clone(),
        Some(ParsedArgValue::Expr(raw)) => {
          expr_idx_li.push(idx);
          expr_sql_li.push(*raw);
        }
      }
    }
    if expr_sql_li.is_empty() {
      return Ok(out);
    }
    let eval_li = self
      .eval_select_expr_li(&expr_sql_li, param_li, budget, abort)
      .await?;
    for (idx, val) in expr_idx_li.into_iter().zip(eval_li) {
      out[idx] = val;
    }
    Ok(out)
  }
}
