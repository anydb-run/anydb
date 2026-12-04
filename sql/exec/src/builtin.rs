//! Bridge from the virtual system-view function evaluator to scalar execution.

use anydb_base::{OwnedDatum, PgNumeric};
use anydb_sysview::{FuncValue, MetaSource, SysContext, SysFuncEval};

use crate::error::{Error, Result};

/// Evaluates one PostgreSQL builtin through `anydb_sysview`.
pub fn eval_builtin<S: MetaSource>(
  ctx: &SysContext,
  source: &S,
  name: &str,
  arg_li: &[OwnedDatum],
) -> Result<OwnedDatum> {
  let func_arg_li: Vec<FuncValue> = arg_li.iter().map(to_func_value).collect();
  let mut eval = SysFuncEval::new(ctx, source);
  let value = eval.eval(name, &func_arg_li).map_err(Error::SysView)?;
  Ok(from_func_value(value))
}

fn to_func_value(value: &OwnedDatum) -> FuncValue {
  match value {
    OwnedDatum::Null => FuncValue::Null,
    OwnedDatum::Bool(value) => FuncValue::Bool(*value),
    OwnedDatum::Int1(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Int2(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Int4(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Int8(value) => FuncValue::Int(*value),
    OwnedDatum::Uint1(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Uint2(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Uint4(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Uint8(value) => FuncValue::Int(i64::try_from(*value).unwrap_or(i64::MAX)),
    OwnedDatum::Oid(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Float4(value) => FuncValue::Float(f64::from(*value)),
    OwnedDatum::Float8(value) => FuncValue::Float(*value),
    OwnedDatum::Text(value) => FuncValue::Text(value.to_string()),
    OwnedDatum::Numeric(value) => FuncValue::Numeric(value.to_string()),
    own => FuncValue::Text(format!("{own:?}")),
  }
}

fn from_func_value(value: FuncValue) -> OwnedDatum {
  match value {
    FuncValue::Null => OwnedDatum::Null,
    FuncValue::Bool(value) => OwnedDatum::Bool(value),
    FuncValue::Int(value) => OwnedDatum::Int8(value),
    FuncValue::Float(value) => OwnedDatum::Float8(value),
    FuncValue::Text(value) => OwnedDatum::Text(value.into()),
    FuncValue::Numeric(value) => match value.parse::<bigdecimal::BigDecimal>() {
      Ok(decimal) => OwnedDatum::Numeric(PgNumeric::finite(decimal)),
      Err(_) => OwnedDatum::Text(value.into()),
    },
  }
}
