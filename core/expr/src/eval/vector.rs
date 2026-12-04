//! `VectorFloat32` distance built-ins.

use anydb_base::Datum;
use anydb_tuple::VectorFloat32Ref;

use super::type_name;
use crate::{
  error::{Error, Result},
  func::FuncId,
};

/// Dispatches one vector built-in.
pub(crate) fn call<'a>(id: FuncId, arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  match id {
    FuncId::VecL1Distance => {
      let left = vector(arg_li, 0, id)?;
      let right = vector(arg_li, 1, id)?;
      Ok(Datum::Float8(left.l1_distance(right)?))
    }
    FuncId::VecL2Distance => {
      let left = vector(arg_li, 0, id)?;
      let right = vector(arg_li, 1, id)?;
      Ok(Datum::Float8(left.l2_distance(right)?))
    }
    FuncId::VecCosineDistance => {
      let left = vector(arg_li, 0, id)?;
      let right = vector(arg_li, 1, id)?;
      Ok(Datum::Float8(left.cosine_distance(right)?))
    }
    FuncId::VecNegativeInnerProduct => {
      let left = vector(arg_li, 0, id)?;
      let right = vector(arg_li, 1, id)?;
      Ok(Datum::Float8(left.negative_inner_product(right)?))
    }
    FuncId::VecL2Norm => Ok(Datum::Float8(vector(arg_li, 0, id)?.l2_norm())),
    FuncId::VecDims => {
      let dim = vector(arg_li, 0, id)?.dim();
      let dim = i32::try_from(dim).map_err(|_| Error::NumericOutOfRange("vector dimension"))?;
      Ok(Datum::Int4(dim))
    }
    _ => Err(Error::InvalidArgument("not a vector function")),
  }
}

/// Borrows argument `index` as a validated vector.
fn vector<'a>(arg_li: &[Datum<'a>], index: usize, id: FuncId) -> Result<VectorFloat32Ref<'a>> {
  let datum = arg_li.get(index).copied().ok_or(Error::ArgLen {
    name: id.sql_name(),
    expected: index + 1,
    actual: arg_li.len(),
  })?;
  match datum {
    Datum::Vector(raw) => Ok(VectorFloat32Ref::from_f32(raw)?),
    other => Err(Error::TypeMismatch {
      expected: "vector",
      actual: type_name(other),
    }),
  }
}
