//! Oracle built-in scalar functions.
//!
//! The Oracle front end lowers its SQL names onto dedicated [`FuncId`] values,
//! so PostgreSQL functions with the same spelling keep their own semantics.
//! Every helper here works on borrowed values and returns arena-backed text.

mod datetime;
mod format;
mod null;
mod numfmt;
mod session;
mod string;
mod text_search;

use anydb_base::Datum;

use super::func_call::arg;
use crate::{
  error::{Error, Result},
  func::FuncId,
};

/// Dispatches one Oracle-only built-in.
pub(crate) fn call<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a super::EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match id {
    FuncId::Nvl | FuncId::Nvl2 | FuncId::Coalesce | FuncId::OracleDecode => {
      null::call(id, arg_li, ctx)
    }
    FuncId::OracleToChar
    | FuncId::OracleToDate
    | FuncId::OracleToTimestamp
    | FuncId::OracleToNumber
    | FuncId::Sysdate
    | FuncId::Systimestamp
    | FuncId::AddMonths
    | FuncId::MonthsBetween
    | FuncId::OracleTrunc => datetime::call(id, arg_li, ctx),
    FuncId::Instr
    | FuncId::OracleSubstr
    | FuncId::OracleRegexpLike
    | FuncId::RegexpSubstr
    | FuncId::OracleRegexpReplace => string::call(id, arg_li, ctx),
    FuncId::User | FuncId::Uid | FuncId::SysContext => session::call(id, arg_li),
    FuncId::Contains => text_search::call(id, arg_li),
    _ => Err(Error::InvalidArgument("not an Oracle built-in")),
  }
}

/// Reads one required argument.
pub(super) fn req<'a>(id: FuncId, arg_li: &[Datum<'a>], index: usize) -> Result<Datum<'a>> {
  arg(arg_li, index, id)
}
