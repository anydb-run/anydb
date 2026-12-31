//! Distance metrics, arithmetic, normalization, quantization and ordering.

use core::{cmp::Ordering, f64::consts::PI};

use anydb_plugin_core::{SQLSTATE_INTERNAL_ERROR, args, i32, plugin_err};
use anydb_spi_plugin::{PluginErr, PluginResult};
use anydb_spi_type::{Datum, OwnedBit, OwnedDatum};
use anydb_tuple::{Error, VectorFloat32Ref};

use super::codec::{
  MAX_DIM, bounded_vec, check_same_dim, float_overflow, float_underflow, max_dim_err, min_dim_err,
  to_kernel, tuple_err,
};

/// Tag selector shared by the five distance kernels of [`fn_metric`].
#[derive(Debug, Clone, Copy)]
#[repr(u64)]
pub(super) enum Metric {
  /// `<->` Euclidean distance.
  L2 = 0,
  /// `<=>` cosine distance.
  Cosine = 1,
  /// Plain inner product.
  Inner = 2,
  /// Negated inner product behind `<#>`.
  NegativeInner = 3,
  /// `<+>` Manhattan distance.
  L1 = 4,
}

impl Metric {
  /// Decodes the dispatch tag emitted by the dispatch table.
  const fn from_tag(tag: u64) -> Option<Self> {
    Some(match tag {
      0 => Self::L2,
      1 => Self::Cosine,
      2 => Self::Inner,
      3 => Self::NegativeInner,
      4 => Self::L1,
      _ => return None,
    })
  }

  /// Applies the kernel of this metric.
  fn apply(self, left: VectorFloat32Ref<'_>, right: VectorFloat32Ref<'_>) -> Result<f64, Error> {
    match self {
      Self::L2 => left.l2_distance(right),
      Self::Cosine => left.cosine_distance(right),
      Self::Inner => left.inner_product(right),
      Self::NegativeInner => left.negative_inner_product(right),
      Self::L1 => left.l1_distance(right),
    }
  }
}

/// Element-wise arithmetic operator behind `+`, `-` and `*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u64)]
pub(super) enum ZipOp {
  /// `vector_add`.
  Add = 0,
  /// `vector_sub`.
  Sub = 1,
  /// `vector_mul`.
  Mul = 2,
}

impl ZipOp {
  /// Decodes the dispatch tag emitted by the dispatch table.
  const fn from_tag(tag: u64) -> Option<Self> {
    Some(match tag {
      0 => Self::Add,
      1 => Self::Sub,
      2 => Self::Mul,
      _ => return None,
    })
  }

  /// Combines one element pair.
  const fn combine(self, left: f32, right: f32) -> f32 {
    match self {
      Self::Add => left + right,
      Self::Sub => left - right,
      Self::Mul => left * right,
    }
  }
}

/// Ordering predicate behind the six comparison operators.
#[derive(Debug, Clone, Copy)]
#[repr(u64)]
pub(super) enum CompareOp {
  /// `vector_lt`.
  Lt = 0,
  /// `vector_le`.
  Le = 1,
  /// `vector_eq`.
  Eq = 2,
  /// `vector_ne`.
  Ne = 3,
  /// `vector_ge`.
  Ge = 4,
  /// `vector_gt`.
  Gt = 5,
}

impl CompareOp {
  /// Decodes the dispatch tag emitted by the dispatch table.
  const fn from_tag(tag: u64) -> Option<Self> {
    Some(match tag {
      0 => Self::Lt,
      1 => Self::Le,
      2 => Self::Eq,
      3 => Self::Ne,
      4 => Self::Ge,
      5 => Self::Gt,
      _ => return None,
    })
  }

  /// Whether the lexicographic ordering satisfies this predicate.
  const fn matches(self, ord: Ordering) -> bool {
    match self {
      Self::Lt => ord.is_lt(),
      Self::Le => !ord.is_gt(),
      Self::Eq => ord.is_eq(),
      Self::Ne => ord.is_ne(),
      Self::Ge => !ord.is_lt(),
      Self::Gt => ord.is_gt(),
    }
  }
}

/// Shared body of the five distance metrics, selected by the dispatch tag.
pub(super) fn fn_metric(tag: u64, arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let metric = Metric::from_tag(tag).ok_or_else(|| PluginErr::NotFound("vector".into()))?;
  let [left, right] = args::<2>(arg_li)?;
  let left = bounded_vec(left)?;
  let right = bounded_vec(right)?;
  check_same_dim(left, right)?;
  metric
    .apply(to_kernel(left)?, to_kernel(right)?)
    .map(OwnedDatum::Float8)
    .map_err(tuple_err)
}

pub(super) fn fn_vector_dims(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [value] = args::<1>(arg_li)?;
  let value = bounded_vec(value)?;
  Ok(OwnedDatum::Int4(value.len() as i32))
}

pub(super) fn fn_vector_norm(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [value] = args::<1>(arg_li)?;
  let value = bounded_vec(value)?;
  Ok(OwnedDatum::Float8(
    to_kernel(value)?.l2_norm().map_err(tuple_err)?,
  ))
}

pub(super) fn fn_l2_normalize(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [value] = args::<1>(arg_li)?;
  let value = bounded_vec(value)?;
  let norm = to_kernel(value)?.l2_norm().map_err(tuple_err)?;
  if norm == 0.0 {
    return Ok(OwnedDatum::Vector(vec![0.0_f32; value.len()].into()));
  }
  // The norm is at least the largest magnitude, so every ratio fits `float4`.
  let mut normalized = Vec::with_capacity(value.len());
  for &element in value.iter() {
    let scaled = (f64::from(element) / norm) as f32;
    // Keep `-0.0` out of stored vectors so text output stays canonical.
    normalized.push(if scaled == 0.0 { 0.0 } else { scaled });
  }
  Ok(OwnedDatum::Vector(normalized.into()))
}

/// Packs the sign bits of `value` into a `bit` string, MSB first.
pub(super) fn fn_binary_quantize(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [value] = args::<1>(arg_li)?;
  let value = bounded_vec(value)?;
  let bit_cnt = value.len();
  let mut packed = vec![0_u8; bit_cnt.div_ceil(8)];
  for (idx, &element) in value.iter().enumerate() {
    if element > 0.0 {
      packed[idx / 8] |= 1 << (7 - idx % 8);
    }
  }
  // Infallible: the payload matches `bit_cnt` and the trailing padding is zero.
  match OwnedBit::from_bits(bit_cnt as u64, &packed) {
    Ok(bit) => Ok(OwnedDatum::Bit(bit)),
    Err(_) => Err(plugin_err(
      SQLSTATE_INTERNAL_ERROR,
      "binary_quantize could not encode the bit string",
    )),
  }
}

pub(super) fn fn_subvector(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [value, start_datum, count_datum] = args::<3>(arg_li)?;
  let value = bounded_vec(value)?;
  let start = i32(start_datum)?;
  let count = i32(count_datum)?;
  if count < 1 {
    return Err(min_dim_err());
  }
  // Overflow-safe pgvector clipping: only add when the sum stays in range.
  let dim = value.len() as i32;
  let end = if start > dim - count {
    dim + 1
  } else {
    start + count
  };
  let start = start.max(1);
  let dim_out = if start > dim { 0 } else { end - start };
  if dim_out < 1 {
    return Err(min_dim_err());
  }
  let from = (start - 1) as usize;
  Ok(OwnedDatum::Vector(
    value[from..from + dim_out as usize].to_vec().into(),
  ))
}

/// Angular distance for spherical k-means, assuming unit inputs like upstream.
pub(super) fn fn_spherical_distance(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [left, right] = args::<2>(arg_li)?;
  let left = bounded_vec(left)?;
  let right = bounded_vec(right)?;
  check_same_dim(left, right)?;
  let inner = to_kernel(left)?
    .inner_product(to_kernel(right)?)
    .map_err(tuple_err)?;
  Ok(OwnedDatum::Float8(inner.clamp(-1.0, 1.0).acos() / PI))
}

/// Shared body of `vector_add`, `vector_sub` and `vector_mul`.
pub(super) fn fn_zip_vector(tag: u64, arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let op = ZipOp::from_tag(tag).ok_or_else(|| PluginErr::NotFound("vector".into()))?;
  let [left, right] = args::<2>(arg_li)?;
  let left = bounded_vec(left)?;
  let right = bounded_vec(right)?;
  check_same_dim(left, right)?;
  let mut out = Vec::with_capacity(left.len());
  for (&a, &b) in left.iter().zip(right.iter()) {
    let value = op.combine(a, b);
    if value.is_infinite() {
      return Err(float_overflow());
    }
    if op == ZipOp::Mul && value == 0.0 && a != 0.0 && b != 0.0 {
      return Err(float_underflow());
    }
    out.push(value);
  }
  Ok(OwnedDatum::Vector(out.into()))
}

pub(super) fn fn_vector_concat(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [left, right] = args::<2>(arg_li)?;
  let left = bounded_vec(left)?;
  let right = bounded_vec(right)?;
  let Some(total) = left.len().checked_add(right.len()) else {
    return Err(max_dim_err());
  };
  if total > MAX_DIM {
    return Err(max_dim_err());
  }
  let mut out = Vec::with_capacity(total);
  out.extend_from_slice(left);
  out.extend_from_slice(right);
  Ok(OwnedDatum::Vector(out.into()))
}

/// Lexicographic ordering: elements before dimensions, consistent with Postgres
/// arrays; a `NaN` element compares unequal to everything and is skipped.
fn cmp_vector(left: &[f32], right: &[f32]) -> Ordering {
  for (&a, &b) in left.iter().zip(right.iter()) {
    match a.partial_cmp(&b) {
      Some(Ordering::Equal) | None => {}
      Some(ord) => return ord,
    }
  }
  left.len().cmp(&right.len())
}

/// Shared body of the six comparison operators, selected by the dispatch tag.
pub(super) fn fn_vector_compare(tag: u64, arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let op = CompareOp::from_tag(tag).ok_or_else(|| PluginErr::NotFound("vector".into()))?;
  let [left, right] = args::<2>(arg_li)?;
  let left = bounded_vec(left)?;
  let right = bounded_vec(right)?;
  Ok(OwnedDatum::Bool(op.matches(cmp_vector(left, right))))
}

/// Btree support: `-1`, `0` or `1` following [`cmp_vector`].
pub(super) fn fn_vector_cmp(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [left, right] = args::<2>(arg_li)?;
  let left = bounded_vec(left)?;
  let right = bounded_vec(right)?;
  Ok(OwnedDatum::Int4(match cmp_vector(left, right) {
    Ordering::Less => -1,
    Ordering::Equal => 0,
    Ordering::Greater => 1,
  }))
}
