//! `VectorFloat32` distance built-ins backed by `vec_dist` SIMD kernels with pgvector semantics.

use anydb_base::Datum;
use anydb_tuple::VectorFloat32Ref;

use super::{EvalCtx, type_name};
#[cfg(feature = "mariadb")]
use super::{func_call::arg, op::as_text};
#[cfg(feature = "mariadb")]
use crate::mariadb::vector as maria_vector;
use crate::{
  error::{ArgLenData, Error, Result, TypeMismatchData},
  func::FuncId,
};

/// Dispatches one vector built-in.
pub(crate) fn call<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  _ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match id {
    FuncId::VecL1Distance => {
      let left = vector(arg_li, 0, id)?;
      let right = vector(arg_li, 1, id)?;
      Ok(Datum::Float8(left.l1_distance(right)?))
    }
    FuncId::VecL2Distance | FuncId::VecDistanceEuclidean => {
      let left = vector(arg_li, 0, id)?;
      let right = vector(arg_li, 1, id)?;
      Ok(Datum::Float8(left.l2_distance(right)?))
    }
    FuncId::VecCosineDistance => {
      let left = vector(arg_li, 0, id)?;
      let right = vector(arg_li, 1, id)?;
      Ok(Datum::Float8(left.cosine_distance(right)?))
    }
    FuncId::VecDistanceCosine => {
      let left = vector(arg_li, 0, id)?;
      let right = vector(arg_li, 1, id)?;
      let distance = left.cosine_distance(right)?;
      // MariaDB returns NULL when cosine similarity is undefined, which is the
      // case whenever either operand is an all-zero vector.
      if distance.is_nan() {
        Ok(Datum::Null)
      } else {
        Ok(Datum::Float8(distance))
      }
    }
    FuncId::VecNegativeInnerProduct => {
      let left = vector(arg_li, 0, id)?;
      let right = vector(arg_li, 1, id)?;
      Ok(Datum::Float8(left.negative_inner_product(right)?))
    }
    FuncId::VecL2Norm => Ok(Datum::Float8(vector(arg_li, 0, id)?.l2_norm()?)),
    FuncId::VecDims => {
      let dim = vector(arg_li, 0, id)?.dim();
      let dim = i32::try_from(dim).map_err(|_| Error::NumericOutOfRange("vector dimension"))?;
      Ok(Datum::Int4(dim))
    }
    #[cfg(feature = "mariadb")]
    FuncId::VecFromText => {
      let raw = as_text(arg(arg_li, 0, id)?)?;
      maria_vector::from_text(raw, _ctx)
    }
    #[cfg(feature = "mariadb")]
    FuncId::VecToText => {
      let value_li = vector_slice(arg_li, 0, id)?;
      Ok(Datum::Text(
        _ctx.alloc_text_owned(maria_vector::to_text(value_li)),
      ))
    }
    _ => Err(Error::InvalidArgument("not a vector function")),
  }
}

/// Borrows argument `index` as a validated vector.
fn vector<'a>(arg_li: &[Datum<'a>], index: usize, id: FuncId) -> Result<VectorFloat32Ref<'a>> {
  // The single full-dimension finite check of this argument happens here.
  Ok(VectorFloat32Ref::from_f32(vector_raw(arg_li, index, id)?)?)
}

/// Borrows argument `index` as a validated `float4` slice.
#[cfg(feature = "mariadb")]
fn vector_slice<'a>(arg_li: &[Datum<'a>], index: usize, id: FuncId) -> Result<&'a [f32]> {
  let raw = vector_raw(arg_li, index, id)?;
  // Validate exactly once for callers that need the raw slice, not the view.
  VectorFloat32Ref::from_f32(raw)?;
  Ok(raw)
}

/// Borrows argument `index` as a raw `float4` slice without checking elements.
fn vector_raw<'a>(arg_li: &[Datum<'a>], index: usize, id: FuncId) -> Result<&'a [f32]> {
  let datum = arg_li
    .get(index)
    .copied()
    .ok_or(Error::ArgLen(Box::new(ArgLenData {
      name: id.sql_name(),
      expected: index + 1,
      actual: arg_li.len(),
    })))?;
  match datum {
    Datum::Vector(raw) => Ok(raw),
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "vector",
      actual: type_name(other),
    }))),
  }
}
