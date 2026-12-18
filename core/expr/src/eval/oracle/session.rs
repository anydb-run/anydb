//! Oracle session-context built-ins.
//!
//! The planner folds these functions with the real session values; the
//! evaluator keeps deterministic defaults so a manually built plan still binds.

use anydb_base::Datum;

use super::req;
use crate::{
  error::{Error, Result, TypeMismatchData},
  func::FuncId,
};

/// Default authenticated user reused by every missing session fact.
pub(crate) const DEFAULT_USER: &str = "ANYDB";
/// Default user identifier.
pub(crate) const DEFAULT_UID: i32 = 1;
/// Default database name.
pub(crate) const DEFAULT_DB: &str = "ANYDB";
/// Default language used by `USERENV`.
pub(crate) const DEFAULT_LANGUAGE: &str = "en_US.UTF-8";
/// Default date mask used by `USERENV`.
pub(crate) const DEFAULT_NLS_DATE_FORMAT: &str = "DD-MON-RR";
/// Default host name used by `USERENV`.
pub(crate) const DEFAULT_HOST: &str = "localhost";
/// Default IP address used by `USERENV`.
pub(crate) const DEFAULT_IP: &str = "127.0.0.1";

/// Evaluates `USER`, `UID` and `SYS_CONTEXT`.
pub(super) fn call<'a>(id: FuncId, arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  match id {
    FuncId::User => Ok(Datum::Text(DEFAULT_USER)),
    FuncId::Uid => Ok(Datum::Int4(DEFAULT_UID)),
    FuncId::SysContext => sys_context(arg_li),
    _ => Err(Error::InvalidArgument("not a session built-in")),
  }
}

/// Resolves a `USERENV` parameter.
fn sys_context<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let id = FuncId::SysContext;
  let namespace = req(id, arg_li, 0)?
    .as_text()
    .ok_or(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "text",
      actual: "non-text",
    })))?;
  if !namespace.eq_ignore_ascii_case("USERENV") {
    return Ok(Datum::Null);
  }
  let parameter = req(id, arg_li, 1)?
    .as_text()
    .ok_or(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "text",
      actual: "non-text",
    })))?;
  Ok(match_parameter(parameter))
}

/// Maps one `USERENV` parameter to its default value.
fn match_parameter(parameter: &str) -> Datum<'static> {
  if parameter.eq_ignore_ascii_case("CURRENT_USER")
    || parameter.eq_ignore_ascii_case("SESSION_USER")
    || parameter.eq_ignore_ascii_case("CURRENT_SCHEMA")
  {
    Datum::Text(DEFAULT_USER)
  } else if parameter.eq_ignore_ascii_case("DB_NAME") || parameter.eq_ignore_ascii_case("CON_NAME")
  {
    Datum::Text(DEFAULT_DB)
  } else if parameter.eq_ignore_ascii_case("SID") || parameter.eq_ignore_ascii_case("CON_ID") {
    Datum::Text("0")
  } else if parameter.eq_ignore_ascii_case("LANGUAGE") {
    Datum::Text(DEFAULT_LANGUAGE)
  } else if parameter.eq_ignore_ascii_case("NLS_DATE_FORMAT") {
    Datum::Text(DEFAULT_NLS_DATE_FORMAT)
  } else if parameter.eq_ignore_ascii_case("HOST") {
    Datum::Text(DEFAULT_HOST)
  } else if parameter.eq_ignore_ascii_case("IP_ADDRESS") {
    Datum::Text(DEFAULT_IP)
  } else {
    Datum::Null
  }
}
