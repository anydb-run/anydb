//! Built-in function dispatch.
//!
//! The match routes by category; each category module owns its semantics.
//! Strict functions collapse to `NULL` as soon as one argument is `NULL`.

use anydb_base::{Datum, PgInterval};
use uuid::Uuid;

use super::{
  EvalCtx, array, fts, json, math, ops,
  ops::{as_f64, as_i64, as_text},
  string, time, vector,
};
use crate::{
  effect::{notify_push, sleep_add},
  error::{Error, Result},
  func::FuncId,
};

/// Invokes one built-in.
pub(crate) fn call<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let tolerant = matches!(
    id,
    FuncId::Concat
      | FuncId::ConcatWs
      | FuncId::Format
      | FuncId::ArrayAnyEq
      | FuncId::ArrayPosition
      | FuncId::ArrayMake
      | FuncId::ArraySlice
      | FuncId::StringToArray
      | FuncId::ArrayToString
      | FuncId::ArrayPositions
      | FuncId::ArrayRemove
      | FuncId::ArrayAppend
      | FuncId::JsonbBuildObject
      | FuncId::JsonbBuildArray
      | FuncId::JsonbSet
      | FuncId::JsonbInsert
      | FuncId::ToJsonb
      | FuncId::ToJson
      | FuncId::Greatest
      | FuncId::Least
  );
  if !tolerant && arg_li.iter().any(|datum| datum.is_null()) {
    return Ok(Datum::Null);
  }
  match id {
    FuncId::Lower => string::lower(arg(arg_li, 0, id)?, ctx),
    FuncId::Upper => string::upper(arg(arg_li, 0, id)?, ctx),
    FuncId::Casefold => string::casefold(arg(arg_li, 0, id)?, ctx),
    FuncId::Length | FuncId::CharLength | FuncId::CharacterLength => {
      string::char_length(arg(arg_li, 0, id)?)
    }
    FuncId::OctetLength => string::octet_length(arg(arg_li, 0, id)?),
    FuncId::BitLength => string::bit_length(arg(arg_li, 0, id)?),
    FuncId::GetBit => bit_get(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?),
    FuncId::MakeInterval => make_interval(arg_li),
    FuncId::Substr | FuncId::Substring => string::substr(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
    ),
    FuncId::Position => string::position(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?),
    FuncId::Strpos => string::strpos(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?),
    FuncId::Replace => string::replace(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg(arg_li, 2, id)?,
      ctx,
    ),
    FuncId::SplitPart => string::split_part(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg(arg_li, 2, id)?,
      ctx,
    ),
    FuncId::Like => string::like(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
    ),
    FuncId::LikeInsensitive => string::ilike(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
    ),
    FuncId::Concat => string::concat(arg_li, ctx),
    FuncId::ConcatWs => string::concat_ws(arg_li, ctx),
    FuncId::Repeat => string::repeat(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?, ctx),
    FuncId::Reverse => string::reverse(arg(arg_li, 0, id)?, ctx),
    FuncId::Left => string::left(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?),
    FuncId::Right => string::right(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?),
    FuncId::Btrim | FuncId::Trim => {
      string::trim(arg(arg_li, 0, id)?, arg_li.get(1).copied(), true, true)
    }
    FuncId::Ltrim => string::trim(arg(arg_li, 0, id)?, arg_li.get(1).copied(), true, false),
    FuncId::Rtrim => string::trim(arg(arg_li, 0, id)?, arg_li.get(1).copied(), false, true),
    FuncId::Lpad => string::pad(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
      true,
      ctx,
    ),
    FuncId::Rpad => string::pad(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
      false,
      ctx,
    ),
    FuncId::StartsWith => string::starts_with(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?),
    FuncId::Ascii => string::ascii(arg(arg_li, 0, id)?),
    FuncId::Chr => string::chr(arg(arg_li, 0, id)?, ctx),
    FuncId::Format => string::format_text(arg_li, ctx),
    FuncId::ToChar => string::to_char(arg(arg_li, 0, id)?, arg_li.get(1).copied(), ctx),
    FuncId::ToHex => string::to_hex(arg(arg_li, 0, id)?, ctx),
    FuncId::Decode => string::decode(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?, ctx),
    FuncId::Encode => string::encode(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?, ctx),
    FuncId::ConvertTo => string::convert_to(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?, ctx),
    FuncId::ConvertFrom => string::convert_from(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?, ctx),
    FuncId::Sha224 => string::sha224(arg(arg_li, 0, id)?, ctx),
    FuncId::Sha256 => string::sha256(arg(arg_li, 0, id)?, ctx),
    FuncId::Sha384 => string::sha384(arg(arg_li, 0, id)?, ctx),
    FuncId::Sha512 => string::sha512(arg(arg_li, 0, id)?, ctx),
    FuncId::RegexpLike => string::regexp_like(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
      ctx,
    ),
    FuncId::RegexpMatch => string::regexp_match(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
      ctx,
    ),
    FuncId::RegexpReplace => string::regexp_replace(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg(arg_li, 2, id)?,
      arg_li.get(3).copied(),
      ctx,
    ),
    FuncId::RegexpSplitToArray => string::regexp_split_to_array(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
      ctx,
    ),
    FuncId::UuidV4 | FuncId::GenRandomUuid => Ok(Datum::Uuid(Uuid::new_v4())),
    FuncId::UuidV7 => Ok(Datum::Uuid(Uuid::now_v7())),
    FuncId::Crc32 => {
      let value = crc32fast::hash(as_text(arg(arg_li, 0, id)?)?.as_bytes());
      Ok(Datum::Int4(value as i32))
    }
    FuncId::Abs
    | FuncId::Mod
    | FuncId::Ceil
    | FuncId::Ceiling
    | FuncId::Floor
    | FuncId::Round
    | FuncId::Trunc
    | FuncId::Sqrt
    | FuncId::Power
    | FuncId::Pow
    | FuncId::Exp
    | FuncId::Ln
    | FuncId::Log
    | FuncId::Log10
    | FuncId::Sign
    | FuncId::Random
    | FuncId::WidthBucket => math::call(id, arg_li, ctx),
    FuncId::Greatest | FuncId::Least => ops::greatest_least(id == FuncId::Greatest, arg_li),
    FuncId::Now
    | FuncId::TransactionTimestamp
    | FuncId::StatementTimestamp
    | FuncId::ClockTimestamp
    | FuncId::CurrentTimestamp
    | FuncId::CurrentDate
    | FuncId::CurrentTime
    | FuncId::LocalTime
    | FuncId::LocalTimestamp
    | FuncId::DateTrunc
    | FuncId::DatePart
    | FuncId::Extract
    | FuncId::Age
    | FuncId::Timezone
    | FuncId::TimestampToTz
    | FuncId::ToTimestamp
    | FuncId::DateBin
    | FuncId::DateBinTs => time::call(id, arg_li, ctx),
    FuncId::JsonbGet
    | FuncId::JsonbGetText
    | FuncId::JsonbPathGet
    | FuncId::JsonbPathGetText
    | FuncId::JsonbContains
    | FuncId::JsonbExists
    | FuncId::JsonbTypeof
    | FuncId::JsonbArrayLength
    | FuncId::JsonbBuildObject
    | FuncId::JsonbBuildArray
    | FuncId::JsonbSet
    | FuncId::JsonbInsert
    | FuncId::JsonbStripNulls
    | FuncId::JsonbConcat
    | FuncId::ToJsonb
    | FuncId::ToJson => json::call(id, arg_li, ctx),
    FuncId::ArrayGet
    | FuncId::ArrayLength
    | FuncId::Cardinality
    | FuncId::ArrayContains
    | FuncId::ArrayContained
    | FuncId::ArrayOverlap
    | FuncId::ArrayConcat
    | FuncId::ArrayAnyEq
    | FuncId::ArrayPosition
    | FuncId::ArrayMake
    | FuncId::ArraySlice
    | FuncId::StringToArray
    | FuncId::ArrayToString
    | FuncId::ArrayPositions
    | FuncId::ArrayRemove
    | FuncId::ArrayAppend => array::call(id, arg_li, ctx),
    FuncId::VecL1Distance
    | FuncId::VecL2Distance
    | FuncId::VecCosineDistance
    | FuncId::VecNegativeInnerProduct
    | FuncId::VecL2Norm
    | FuncId::VecDims => vector::call(id, arg_li),
    FuncId::TsvectorMatch
    | FuncId::ToTsvector
    | FuncId::ToTsquery
    | FuncId::PlaintoTsquery
    | FuncId::PhrasetoTsquery
    | FuncId::WebsearchToTsquery
    | FuncId::TsRank
    | FuncId::TsRankCd
    | FuncId::Setweight
    | FuncId::Strip
    | FuncId::TsvectorConcat => fts::call(id, arg_li, ctx),
    FuncId::PgSleep => {
      sleep_add(as_f64(arg(arg_li, 0, id)?)?)?;
      Ok(Datum::Null)
    }
    FuncId::PgNotify => {
      notify_push(as_text(arg(arg_li, 0, id)?)?, as_text(arg(arg_li, 1, id)?)?)?;
      Ok(Datum::Null)
    }
    other if other.is_sys_func() => Err(Error::InvalidArgument(
      "system function requires session context",
    )),
    _ => Err(Error::InvalidArgument("unsupported scalar function")),
  }
}

/// Builds an interval from `make_interval`'s seven positional fields.
fn make_interval(arg_li: &[Datum<'_>]) -> Result<Datum<'static>> {
  let mut value_li = [0_i64; 6];
  for (index, value) in value_li.iter_mut().enumerate() {
    if let Some(datum) = arg_li.get(index)
      && !datum.is_null()
    {
      *value = as_i64(*datum)?;
    }
  }
  let secs = match arg_li.get(6) {
    Some(datum) if !datum.is_null() => as_f64(*datum)?,
    _ => 0.0,
  };
  let month = value_li[0]
    .checked_mul(12)
    .and_then(|value| value.checked_add(value_li[1]))
    .and_then(|value| i32::try_from(value).ok())
    .ok_or(Error::NumericOutOfRange("interval month"))?;
  let day = value_li[2]
    .checked_mul(7)
    .and_then(|value| value.checked_add(value_li[3]))
    .and_then(|value| i32::try_from(value).ok())
    .ok_or(Error::NumericOutOfRange("interval day"))?;
  let seconds = value_li[4] as f64 * 3600.0 + value_li[5] as f64 * 60.0 + secs;
  let micro = (seconds * 1_000_000.0).round();
  if !micro.is_finite() || micro < i64::MIN as f64 || micro > i64::MAX as f64 {
    return Err(Error::NumericOutOfRange("interval microsecond"));
  }
  Ok(Datum::Interval(PgInterval {
    month,
    day,
    micro: micro as i64,
  }))
}

/// Reads one bit of a `bit`/`varbit` value, indexing from the left.
fn bit_get(value: Datum<'_>, index: Datum<'_>) -> Result<Datum<'static>> {
  let Datum::Text(bits) = value else {
    return Err(Error::InvalidArgument("get_bit requires a bit value"));
  };
  if bits.bytes().any(|byte| !matches!(byte, b'0' | b'1')) {
    return Err(Error::InvalidArgument("get_bit requires a bit value"));
  }
  let index = match index {
    Datum::Int1(value) => i64::from(value),
    Datum::Int2(value) => i64::from(value),
    Datum::Int4(value) => i64::from(value),
    Datum::Int8(value) => value,
    Datum::Uint1(value) => i64::from(value),
    Datum::Uint2(value) => i64::from(value),
    Datum::Uint4(value) => i64::from(value),
    Datum::Oid(value) => i64::from(value),
    _ => return Err(Error::InvalidArgument("get_bit index")),
  };
  let Some(index) = usize::try_from(index).ok() else {
    return Err(Error::InvalidArgument("get_bit index"));
  };
  let Some(bit) = bits.as_bytes().get(index) else {
    return Err(Error::InvalidArgument("get_bit index out of range"));
  };
  Ok(Datum::Int4(i32::from(*bit == b'1')))
}

/// Argument at `index`.
pub(super) fn arg<'a>(arg_li: &[Datum<'a>], index: usize, id: FuncId) -> Result<Datum<'a>> {
  arg_li.get(index).copied().ok_or(Error::ArgLen {
    name: id.sql_name(),
    expected: index + 1,
    actual: arg_li.len(),
  })
}
