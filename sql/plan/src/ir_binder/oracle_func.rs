//! Oracle-only built-in name mapping and session literal folding.

use anydb_expr::FuncId;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{FuncCall, Ident, IrExpr};

use super::{Result, fold, oracle::is_oracle};

/// Oracle names that collide with a PostgreSQL built-in.
///
/// The mapping keeps PostgreSQL semantics intact for every other dialect and
/// for two-argument PostgreSQL `decode(text, format)`.
pub(super) fn oracle_func_id<D: SqlDialect>(name: &str) -> Option<FuncId> {
  if !is_oracle::<D>() {
    return None;
  }
  Some(match name.to_ascii_lowercase().as_str() {
    "to_char" => FuncId::OracleToChar,
    "to_date" => FuncId::OracleToDate,
    "to_timestamp" => FuncId::OracleToTimestamp,
    "to_number" => FuncId::OracleToNumber,
    "decode" => FuncId::OracleDecode,
    "trunc" => FuncId::OracleTrunc,
    "substr" | "substring" => FuncId::OracleSubstr,
    "regexp_like" => FuncId::OracleRegexpLike,
    "regexp_replace" => FuncId::OracleRegexpReplace,
    "regexp_substr" => FuncId::RegexpSubstr,
    "instr" => FuncId::Instr,
    "contains" => FuncId::Contains,
    "add_months" => FuncId::AddMonths,
    "months_between" => FuncId::MonthsBetween,
    "nvl" => FuncId::Nvl,
    "nvl2" => FuncId::Nvl2,
    "user" => FuncId::User,
    "uid" => FuncId::Uid,
    "sys_context" => FuncId::SysContext,
    "sysdate" => FuncId::Sysdate,
    "systimestamp" => FuncId::Systimestamp,
    _ => return None,
  })
}

/// Session built-ins that fold to a literal at bind time.
pub(super) enum SessionValue {
  /// Text result.
  Text(String),
  /// Integer result.
  Int(i128),
}

/// Resolves `USER`, `UID` and `SYS_CONTEXT`.
///
/// Only the two `USERENV` arguments are read, so a non-literal argument falls
/// through to the runtime built-in.
pub(super) fn session_value<D: SqlDialect>(
  call: &FuncCall,
  user: &str,
  db_name: &str,
  uid: i64,
) -> Option<Result<SessionValue>> {
  let name = call.name.last().map(Ident::as_str)?;
  if name.eq_ignore_ascii_case("user") {
    return Some(Ok(SessionValue::Text(fold::<D>(&Ident::new(user)))));
  }
  if name.eq_ignore_ascii_case("uid") {
    return Some(Ok(SessionValue::Int(i128::from(uid))));
  }
  if !name.eq_ignore_ascii_case("sys_context") {
    return None;
  }
  if call.arg_li.len() < 2 {
    return None;
  }
  let IrExpr::Text(namespace) = &call.arg_li[0] else {
    return None;
  };
  let IrExpr::Text(parameter) = &call.arg_li[1] else {
    return None;
  };
  if !namespace.eq_ignore_ascii_case("USERENV") {
    return Some(Ok(SessionValue::Text(String::new())));
  }
  let user = fold::<D>(&Ident::new(user));
  let db_name = fold::<D>(&Ident::new(db_name));
  Some(Ok(
    if parameter.eq_ignore_ascii_case("CURRENT_USER")
      || parameter.eq_ignore_ascii_case("SESSION_USER")
      || parameter.eq_ignore_ascii_case("CURRENT_SCHEMA")
    {
      SessionValue::Text(user)
    } else if parameter.eq_ignore_ascii_case("DB_NAME")
      || parameter.eq_ignore_ascii_case("CON_NAME")
    {
      SessionValue::Text(db_name)
    } else if parameter.eq_ignore_ascii_case("SID") || parameter.eq_ignore_ascii_case("CON_ID") {
      SessionValue::Text(String::from("0"))
    } else if parameter.eq_ignore_ascii_case("LANGUAGE") {
      SessionValue::Text(String::from("en_US.UTF-8"))
    } else if parameter.eq_ignore_ascii_case("NLS_DATE_FORMAT") {
      SessionValue::Text(String::from("DD-MON-RR"))
    } else if parameter.eq_ignore_ascii_case("HOST") {
      SessionValue::Text(String::from("localhost"))
    } else if parameter.eq_ignore_ascii_case("IP_ADDRESS") {
      SessionValue::Text(String::from("127.0.0.1"))
    } else if parameter.eq_ignore_ascii_case("CLIENT_IDENTIFIER") {
      SessionValue::Text(String::new())
    } else {
      return Some(Ok(SessionValue::Text(String::new())));
    },
  ))
}

/// Whether a call is `LISTAGG`.
pub(super) fn is_listagg(name: &str) -> bool {
  name.eq_ignore_ascii_case("listagg")
}
