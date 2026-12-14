//! Session and user variable expression lowering.

use anydb_sql_ir::{Ident, IrExpr, Result as IrResult, SetScope};

use crate::stmt::Parser;

/// Lowers one `@name` user variable or `@@[scope.]name` system variable.
pub(crate) fn parse_variable_expr(parser: &mut Parser<'_>, raw: &str) -> IrResult<IrExpr> {
  let Some(rest) = raw.strip_prefix("@@") else {
    let name = raw.strip_prefix('@').unwrap_or(raw);
    if name.is_empty() {
      return parser.error("expected a user variable name");
    }
    return Ok(IrExpr::UserVar(Ident::new(name)));
  };
  if rest.is_empty() {
    return parser.error("expected a system variable name");
  }
  let scope = if rest.eq_ignore_ascii_case("global") {
    Some(SetScope::Global)
  } else if rest.eq_ignore_ascii_case("session") {
    Some(SetScope::Session)
  } else if rest.eq_ignore_ascii_case("local") {
    Some(SetScope::Local)
  } else {
    None
  };
  let Some(scope) = scope else {
    return Ok(IrExpr::SystemVar {
      scope: None,
      name: Ident::new(rest),
    });
  };
  parser.expect_symbol(".")?;
  Ok(IrExpr::SystemVar {
    scope: Some(scope),
    name: parser.ident()?,
  })
}
