//! Checked arithmetic, bitwise, comparison, shift and support operations for
//! the `anydb_pgext` integer matrix.

use core::cmp::Ordering;

use anydb_plugin_core::{plugin_err, sqlstate::SQLSTATE_DATATYPE_MISMATCH};
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{Datum, OwnedDatum};

use super::kind::{IntKind, common_int, division_by_zero, invalid_shift, out_of_range, type_err};

/// One binary arithmetic operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum ArithOp {
  /// `+`.
  Add = 0,
  /// `-`.
  Sub = 1,
  /// `*`.
  Mul = 2,
  /// `/`.
  Div = 3,
  /// `%`.
  Rem = 4,
}

impl ArithOp {
  pub(crate) const fn from_u8(raw: u8) -> Option<Self> {
    Some(match raw {
      0 => Self::Add,
      1 => Self::Sub,
      2 => Self::Mul,
      3 => Self::Div,
      4 => Self::Rem,
      _ => return None,
    })
  }
}

/// One binary bitwise operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum BitOp {
  /// `&`.
  And = 0,
  /// `|`.
  Or = 1,
  /// `#`.
  Xor = 2,
}

impl BitOp {
  pub(crate) const fn from_u8(raw: u8) -> Option<Self> {
    Some(match raw {
      0 => Self::And,
      1 => Self::Or,
      2 => Self::Xor,
      _ => return None,
    })
  }
}

/// One comparison or ordering function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum CmpOp {
  /// `<`.
  Lt = 0,
  /// `<=`.
  Le = 1,
  /// `=`.
  Eq = 2,
  /// `<>`.
  Ne = 3,
  /// `>=`.
  Ge = 4,
  /// `>`.
  Gt = 5,
  /// Btree comparator returning `-1`, `0` or `1`.
  Cmp = 6,
}

impl CmpOp {
  pub(crate) const fn from_u8(raw: u8) -> Option<Self> {
    Some(match raw {
      0 => Self::Lt,
      1 => Self::Le,
      2 => Self::Eq,
      3 => Self::Ne,
      4 => Self::Ge,
      5 => Self::Gt,
      6 => Self::Cmp,
      _ => return None,
    })
  }
}

/// Evaluates one checked arithmetic operation in the common integer domain.
pub(crate) fn arith(
  left_kind: IntKind,
  right_kind: IntKind,
  op: ArithOp,
  left: &Datum<'_>,
  right: &Datum<'_>,
) -> PluginResult<OwnedDatum> {
  let target = common_int(left_kind, right_kind);
  if target.signed() {
    let left = left_kind.to_i128(left)?;
    let right = right_kind.to_i128(right)?;
    let value = match op {
      ArithOp::Add => left.checked_add(right).ok_or_else(out_of_range)?,
      ArithOp::Sub => left.checked_sub(right).ok_or_else(out_of_range)?,
      ArithOp::Mul => left.checked_mul(right).ok_or_else(out_of_range)?,
      ArithOp::Div => checked_div_i128(left, right)?,
      ArithOp::Rem => checked_rem_i128(left, right)?,
    };
    target.to_datum_i128(value)
  } else {
    let left = left_kind.to_u128(left)?;
    let right = right_kind.to_u128(right)?;
    let value = match op {
      ArithOp::Add => left.checked_add(right).ok_or_else(out_of_range)?,
      ArithOp::Sub => left.checked_sub(right).ok_or_else(out_of_range)?,
      ArithOp::Mul => left.checked_mul(right).ok_or_else(out_of_range)?,
      ArithOp::Div => {
        if right == 0 {
          return Err(division_by_zero());
        }
        left.checked_div(right).ok_or_else(out_of_range)?
      }
      ArithOp::Rem => {
        if right == 0 {
          return Err(division_by_zero());
        }
        left % right
      }
    };
    target.to_datum_u128(value)
  }
}

/// Checked signed division distinguishing a zero divisor.
fn checked_div_i128(left: i128, right: i128) -> PluginResult<i128> {
  if right == 0 {
    return Err(division_by_zero());
  }
  left.checked_div(right).ok_or_else(out_of_range)
}

/// Checked signed remainder; `MIN % -1` is zero, as SQL requires.
fn checked_rem_i128(left: i128, right: i128) -> PluginResult<i128> {
  if right == 0 {
    return Err(division_by_zero());
  }
  Ok(left.checked_rem(right).unwrap_or(0))
}

/// Evaluates one bitwise operation in the common integer domain.
pub(crate) fn bitwise(
  left_kind: IntKind,
  right_kind: IntKind,
  op: BitOp,
  left: &Datum<'_>,
  right: &Datum<'_>,
) -> PluginResult<OwnedDatum> {
  let target = common_int(left_kind, right_kind);
  if target == IntKind::U128 {
    let left = left_kind.bit_u128(left)?;
    let right = right_kind.bit_u128(right)?;
    let value = match op {
      BitOp::And => left & right,
      BitOp::Or => left | right,
      BitOp::Xor => left ^ right,
    };
    return target.to_datum_u128(value);
  }
  let left = target.cast_to(left)?.as_datum().to_owned();
  let right = target.cast_to(right)?.as_datum().to_owned();
  let left_ref = left.as_datum();
  let right_ref = right.as_datum();
  if target.signed() {
    let left = target.to_i128(&left_ref)?;
    let right = target.to_i128(&right_ref)?;
    let value = match op {
      BitOp::And => left & right,
      BitOp::Or => left | right,
      BitOp::Xor => left ^ right,
    };
    target.to_datum_i128(value)
  } else {
    let left = target.to_u128(&left_ref)?;
    let right = target.to_u128(&right_ref)?;
    let value = match op {
      BitOp::And => left & right,
      BitOp::Or => left | right,
      BitOp::Xor => left ^ right,
    };
    target.to_datum_u128(value)
  }
}

/// Evaluates one comparison or the btree comparator.
pub(crate) fn compare(
  left_kind: IntKind,
  op: CmpOp,
  left: &Datum<'_>,
  right: &Datum<'_>,
) -> PluginResult<OwnedDatum> {
  let ordering = left_kind.compare(left, right)?;
  Ok(match op {
    CmpOp::Lt => OwnedDatum::Bool(ordering == Ordering::Less),
    CmpOp::Le => OwnedDatum::Bool(ordering != Ordering::Greater),
    CmpOp::Eq => OwnedDatum::Bool(ordering == Ordering::Equal),
    CmpOp::Ne => OwnedDatum::Bool(ordering != Ordering::Equal),
    CmpOp::Ge => OwnedDatum::Bool(ordering != Ordering::Less),
    CmpOp::Gt => OwnedDatum::Bool(ordering == Ordering::Greater),
    CmpOp::Cmp => OwnedDatum::Int4(match ordering {
      Ordering::Less => -1,
      Ordering::Equal => 0,
      Ordering::Greater => 1,
    }),
  })
}

/// Evaluates unary negation with the extension's checked range rules.
pub(crate) fn negate(kind: IntKind, value: &Datum<'_>) -> PluginResult<OwnedDatum> {
  let value = kind.to_i128(value)?;
  let negated = value.checked_neg().ok_or_else(out_of_range)?;
  kind.to_datum_i128(negated)
}

/// Evaluates bitwise complement within the exact width of `kind`.
pub(crate) fn bit_not(kind: IntKind, value: &Datum<'_>) -> PluginResult<OwnedDatum> {
  if kind.signed() {
    let value = kind.to_i128(value)?;
    return kind.to_datum_i128(!value);
  }
  let value = kind.to_u128(value)?;
  let mask = if kind.bits() == 128 {
    u128::MAX
  } else {
    (1_u128 << kind.bits()) - 1
  };
  kind.to_datum_u128(!value & mask)
}

/// Evaluates a checked left or right shift.
pub(crate) fn shift(
  kind: IntKind,
  left_shift: bool,
  value: &Datum<'_>,
  count: &Datum<'_>,
) -> PluginResult<OwnedDatum> {
  let shift = shift_count(count)?;
  if shift >= kind.bits() {
    return Err(invalid_shift());
  }
  if kind.signed() {
    let raw = kind.to_i128(value)?;
    let result = match kind {
      IntKind::I8 => {
        let byte = raw as i8;
        if left_shift {
          i128::from(byte << shift)
        } else {
          i128::from(byte >> shift)
        }
      }
      IntKind::I128 => {
        if left_shift {
          raw << shift
        } else {
          raw >> shift
        }
      }
      _ => return Err(type_err(kind, value)),
    };
    kind.to_datum_i128(result)
  } else {
    let raw = kind.to_u128(value)?;
    let mask = if kind.bits() == 128 {
      u128::MAX
    } else {
      (1_u128 << kind.bits()) - 1
    };
    let result = if left_shift {
      (raw << shift) & mask
    } else {
      raw >> shift
    };
    kind.to_datum_u128(result)
  }
}

/// Extracts the `int4` shift count.
fn shift_count(value: &Datum<'_>) -> PluginResult<u32> {
  let raw = match value {
    Datum::Int2(v) => i32::from(*v),
    Datum::Int4(v) => *v,
    Datum::Int8(v) => i32::try_from(*v).map_err(|_| invalid_shift())?,
    _ => {
      return Err(plugin_err(
        SQLSTATE_DATATYPE_MISMATCH,
        "shift count must be int4",
      ));
    }
  };
  u32::try_from(raw).map_err(|_| invalid_shift())
}

/// Returns the smaller of two values of the same kind.
pub(crate) fn smaller(
  kind: IntKind,
  left: &Datum<'_>,
  right: &Datum<'_>,
) -> PluginResult<OwnedDatum> {
  if kind.compare(left, right)? == Ordering::Less {
    Ok(left.to_owned())
  } else {
    Ok(right.to_owned())
  }
}

/// Returns the larger of two values of the same kind.
pub(crate) fn larger(
  kind: IntKind,
  left: &Datum<'_>,
  right: &Datum<'_>,
) -> PluginResult<OwnedDatum> {
  if kind.compare(left, right)? == Ordering::Greater {
    Ok(left.to_owned())
  } else {
    Ok(right.to_owned())
  }
}

/// Folds a fixed-width integer into PostgreSQL's 32-bit hash input.
pub(crate) fn hash(kind: IntKind, value: &Datum<'_>) -> PluginResult<OwnedDatum> {
  let fold = match kind {
    IntKind::I8 => {
      let raw = match value {
        Datum::Int1(v) => *v,
        _ => return Err(type_err(kind, value)),
      };
      i32::from(raw) as u32
    }
    IntKind::U8 => match value {
      Datum::Uint1(v) => u32::from(*v),
      _ => return Err(type_err(kind, value)),
    },
    IntKind::U16 => match value {
      Datum::Uint2(v) => u32::from(*v),
      _ => return Err(type_err(kind, value)),
    },
    IntKind::U32 => match value {
      Datum::Uint4(v) => *v,
      _ => return Err(type_err(kind, value)),
    },
    IntKind::U64 => match value {
      Datum::Uint8(v) => {
        let value = *v;
        (value as u32) ^ ((value >> 32) as u32)
      }
      _ => return Err(type_err(kind, value)),
    },
    IntKind::I128 => {
      let raw = match value {
        Datum::Int128(v) => v.get(),
        _ => return Err(type_err(kind, value)),
      };
      let folded = fold_u128(raw as u128);
      if raw < 0 { !folded } else { folded }
    }
    IntKind::U128 => match value {
      Datum::Uint128(v) => fold_u128(v.get()),
      _ => return Err(type_err(kind, value)),
    },
    IntKind::Int2 | IntKind::Int4 | IntKind::Int8 => return Err(type_err(kind, value)),
  };
  Ok(OwnedDatum::Int4(ihash::hash32(&fold.to_ne_bytes()) as i32))
}

/// XOR-folds a 128-bit value into 32 bits.
fn fold_u128(value: u128) -> u32 {
  (value as u32) ^ ((value >> 32) as u32) ^ ((value >> 64) as u32) ^ ((value >> 96) as u32)
}

/// Evaluates the two-argument transition function of `sum` for one type.
pub(crate) fn sum_step(
  kind: IntKind,
  state: &Datum<'_>,
  value: &Datum<'_>,
) -> PluginResult<OwnedDatum> {
  let state_kind = if kind.signed() {
    IntKind::I128
  } else {
    IntKind::U128
  };
  if state.is_null() && value.is_null() {
    return Ok(OwnedDatum::Null);
  }
  if value.is_null() {
    return Ok(state.to_owned());
  }
  if state.is_null() {
    return state_kind.cast_to(value);
  }
  let state = state_kind.cast_to(state)?;
  let value = state_kind.cast_to(value)?;
  arith(
    state_kind,
    state_kind,
    ArithOp::Add,
    &state.as_datum(),
    &value.as_datum(),
  )
}
