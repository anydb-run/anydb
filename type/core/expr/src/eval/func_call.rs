//! Built-in function dispatch.
//!
//! The match routes by category; each category module owns its semantics.
//! Strict functions collapse to `NULL` as soon as one argument is `NULL`.

use anydb_base::{Datum, SqlInterval};
use uuid::Uuid;

#[cfg(feature = "oracle")]
use super::oracle;
use super::{
  EvalCtx, array, fts, json, math, op,
  op::{as_bytea, as_f64, as_i64, as_text},
  text, time, vector,
};
#[cfg(feature = "mariadb")]
use crate::mariadb::{fts as maria_fts, json as maria_json};
use crate::{
  error::{ArgLenData, Error, Result},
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
      | FuncId::JsonBuildObject
      | FuncId::JsonbBuildArray
      | FuncId::JsonBuildArray
      | FuncId::JsonbSet
      | FuncId::JsonbInsert
      | FuncId::Greatest
      | FuncId::Least
      | FuncId::Nvl
      | FuncId::Nvl2
      | FuncId::Coalesce
      | FuncId::OracleDecode
      | FuncId::OracleRegexpLike
      | FuncId::RegexpSubstr
      | FuncId::OracleRegexpReplace
  );
  if !tolerant && arg_li.iter().any(|datum| datum.is_null()) {
    return Ok(Datum::Null);
  }
  match id {
    FuncId::Lower => text::lower(arg(arg_li, 0, id)?, ctx),
    FuncId::Upper => text::upper(arg(arg_li, 0, id)?, ctx),
    FuncId::Casefold => text::casefold(arg(arg_li, 0, id)?, ctx),
    FuncId::Length => match arg(arg_li, 0, id)? {
      Datum::Bit(bit) => {
        let bit_len =
          i32::try_from(bit.bit_len()).map_err(|_| Error::NumericOutOfRange("bit length"))?;
        Ok(Datum::Int4(bit_len))
      }
      other => text::char_length(other),
    },
    FuncId::CharLength | FuncId::CharacterLength => text::char_length(arg(arg_li, 0, id)?),
    FuncId::OctetLength => match arg(arg_li, 0, id)? {
      Datum::Bit(bit) => {
        let byte_len = i32::try_from(bit.payload().len())
          .map_err(|_| Error::NumericOutOfRange("result length"))?;
        Ok(Datum::Int4(byte_len))
      }
      Datum::MacAddr(_) => Ok(Datum::Int4(6)),
      Datum::MacAddr8(_) => Ok(Datum::Int4(8)),
      Datum::Hash16(_) => Ok(Datum::Int4(16)),
      Datum::Hash32(_) => Ok(Datum::Int4(32)),
      other => text::octet_length(other),
    },
    FuncId::BitLength => match arg(arg_li, 0, id)? {
      Datum::Bit(bit) => {
        let bit_len =
          i32::try_from(bit.bit_len()).map_err(|_| Error::NumericOutOfRange("bit length"))?;
        Ok(Datum::Int4(bit_len))
      }
      Datum::MacAddr(_) => Ok(Datum::Int4(48)),
      Datum::MacAddr8(_) => Ok(Datum::Int4(64)),
      Datum::Hash16(_) => Ok(Datum::Int4(128)),
      Datum::Hash32(_) => Ok(Datum::Int4(256)),
      other => text::bit_length(other),
    },
    FuncId::GetBit => bit_get(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?),
    FuncId::BitToInt8 => bit_to_int8(arg(arg_li, 0, id)?),
    FuncId::MakeInterval => make_interval(arg_li),
    FuncId::Substr | FuncId::Substring => text::substr(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
    ),
    FuncId::PgSubstringRegex => {
      text::pg_substring_regex(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?, ctx)
    }
    FuncId::Position => text::position(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?),
    FuncId::Strpos => text::strpos(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?),
    FuncId::Replace => text::replace(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg(arg_li, 2, id)?,
      ctx,
    ),
    FuncId::SplitPart => text::split_part(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg(arg_li, 2, id)?,
    ),
    FuncId::Like => text::like(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
    ),
    FuncId::LikeInsensitive => text::ilike(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
    ),
    FuncId::Concat => text::concat(arg_li, ctx),
    FuncId::ConcatWs => text::concat_ws(arg_li, ctx),
    FuncId::Repeat => text::repeat(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?, ctx),
    FuncId::Reverse => text::reverse(arg(arg_li, 0, id)?, ctx),
    FuncId::Left => text::left(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?),
    FuncId::Right => text::right(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?),
    FuncId::Btrim | FuncId::Trim => {
      text::trim(arg(arg_li, 0, id)?, arg_li.get(1).copied(), true, true)
    }
    FuncId::Ltrim => text::trim(arg(arg_li, 0, id)?, arg_li.get(1).copied(), true, false),
    FuncId::Rtrim => text::trim(arg(arg_li, 0, id)?, arg_li.get(1).copied(), false, true),
    FuncId::Lpad => text::pad(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
      true,
      ctx,
    ),
    FuncId::Rpad => text::pad(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
      false,
      ctx,
    ),
    FuncId::StartsWith => text::starts_with(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?),
    FuncId::Ascii => text::ascii(arg(arg_li, 0, id)?),
    FuncId::Chr => text::chr(arg(arg_li, 0, id)?, ctx),
    FuncId::Format => text::format_text(arg_li, ctx),
    FuncId::ToChar => text::to_char(arg(arg_li, 0, id)?, arg_li.get(1).copied(), ctx),
    FuncId::DateFormat => text::date_format(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?, ctx),
    FuncId::ToHex => text::to_hex(arg(arg_li, 0, id)?, ctx),
    FuncId::Decode => text::decode(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?, ctx),
    FuncId::Encode => text::encode(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?, ctx),
    FuncId::ConvertTo => text::convert_to(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?, ctx),
    FuncId::ConvertFrom => text::convert_from(arg(arg_li, 0, id)?, arg(arg_li, 1, id)?, ctx),
    FuncId::Md5 => text::md5(arg(arg_li, 0, id)?, ctx),
    FuncId::Sha224 => text::sha224(arg(arg_li, 0, id)?, ctx),
    FuncId::Sha256 => text::sha256(arg(arg_li, 0, id)?, ctx),
    FuncId::Sha384 => text::sha384(arg(arg_li, 0, id)?, ctx),
    FuncId::Sha512 => text::sha512(arg(arg_li, 0, id)?, ctx),
    FuncId::RegexpLike => text::regexp_like(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
      ctx,
    ),
    FuncId::RegexpMatch => text::regexp_match(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
      ctx,
    ),
    FuncId::RegexpReplace => text::regexp_replace(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg(arg_li, 2, id)?,
      arg_li.get(3).copied(),
      ctx,
    ),
    FuncId::RegexpSplitToArray => text::regexp_split_to_array(
      arg(arg_li, 0, id)?,
      arg(arg_li, 1, id)?,
      arg_li.get(2).copied(),
      ctx,
    ),
    FuncId::UuidV4 | FuncId::GenRandomUuid => Ok(Datum::Uuid(Uuid::new_v4())),
    FuncId::UuidV7 => Ok(Datum::Uuid(Uuid::now_v7())),
    FuncId::Crc32 => {
      let value = crc32c_simd::crc32_ieee(as_text(arg(arg_li, 0, id)?)?.as_bytes());
      Ok(Datum::Int4(value as i32))
    }
    FuncId::ByteaConcat => op::bytea_concat(
      as_bytea(arg(arg_li, 0, id)?)?,
      as_bytea(arg(arg_li, 1, id)?)?,
      ctx,
    ),
    FuncId::Abs
    | FuncId::Mod
    | FuncId::Ceil
    | FuncId::Ceiling
    | FuncId::Floor
    | FuncId::Round
    | FuncId::Trunc
    | FuncId::Sqrt
    | FuncId::Power
    | FuncId::NumericPower
    | FuncId::Pow
    | FuncId::Exp
    | FuncId::Ln
    | FuncId::Log
    | FuncId::Log10
    | FuncId::Sign
    | FuncId::Random
    | FuncId::WidthBucket => math::call(id, arg_li, ctx),
    FuncId::Greatest | FuncId::Least => op::greatest_least(id == FuncId::Greatest, arg_li),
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
    | FuncId::DateTruncTs
    | FuncId::DateTruncTz
    | FuncId::DateTruncInterval
    | FuncId::DateAdd
    | FuncId::DateSub
    | FuncId::DatePart
    | FuncId::DatePartTs
    | FuncId::Extract
    | FuncId::ExtractTs
    | FuncId::Age
    | FuncId::Timezone
    | FuncId::TimestampToTz
    | FuncId::ToTimestamp
    | FuncId::DateBin
    | FuncId::DateBinTs => time::call(id, arg_li, ctx),
    FuncId::JsonbGet
    | FuncId::JsonbGetText
    | FuncId::JsonbGetIndex
    | FuncId::JsonbGetIndexText
    | FuncId::JsonbPathGet
    | FuncId::JsonbPathGetText
    | FuncId::JsonbContains
    | FuncId::JsonbExists
    | FuncId::JsonbTypeof
    | FuncId::JsonbArrayLength
    | FuncId::JsonbBuildObject
    | FuncId::JsonBuildObject
    | FuncId::JsonbBuildArray
    | FuncId::JsonBuildArray
    | FuncId::JsonbSet
    | FuncId::JsonbInsert
    | FuncId::JsonbStripNulls
    | FuncId::JsonStripNulls
    | FuncId::JsonbConcat
    | FuncId::JsonbDelete
    | FuncId::JsonbDeleteKeys
    | FuncId::JsonbDeleteIndex
    | FuncId::JsonbDeletePath
    | FuncId::JsonbExistsAny
    | FuncId::JsonbExistsAll
    | FuncId::ToJsonb
    | FuncId::ToJson
    | FuncId::ArrayToJson
    | FuncId::JsonbArrayElements
    | FuncId::JsonbArrayElementsText
    | FuncId::JsonArrayElements
    | FuncId::JsonArrayElementsText
    | FuncId::JsonObjectKeys
    | FuncId::JsonbObjectKeys => json::call(id, arg_li, ctx),
    FuncId::GenerateSeries
    | FuncId::GenerateSubscripts
    | FuncId::ArrayGet
    | FuncId::Int2VectorGet
    | FuncId::OidVectorGet
    | FuncId::ArrayLength
    | FuncId::Cardinality
    | FuncId::ArrayContains
    | FuncId::ArrayContained
    | FuncId::ArrayOverlap
    | FuncId::ArrayConcat
    | FuncId::ArrayAnyEq
    | FuncId::ArrayAnyOp
    | FuncId::ArrayAllOp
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
    | FuncId::VecDims
    | FuncId::VecDistanceCosine
    | FuncId::VecDistanceEuclidean
    | FuncId::VecFromText
    | FuncId::VecToText => vector::call(id, arg_li, ctx),
    #[cfg(feature = "mariadb")]
    FuncId::JsonValid | FuncId::JsonType | FuncId::JsonUnquote => maria_json::call(id, arg_li, ctx),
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
    #[cfg(feature = "mariadb")]
    FuncId::MatchAgainst => maria_fts::call(id, arg_li),
    #[cfg(feature = "oracle")]
    FuncId::Nvl
    | FuncId::Nvl2
    | FuncId::Coalesce
    | FuncId::OracleDecode
    | FuncId::OracleToChar
    | FuncId::OracleToDate
    | FuncId::OracleToTimestamp
    | FuncId::OracleToNumber
    | FuncId::Sysdate
    | FuncId::Systimestamp
    | FuncId::AddMonths
    | FuncId::MonthsBetween
    | FuncId::OracleTrunc
    | FuncId::Instr
    | FuncId::OracleSubstr
    | FuncId::OracleRegexpLike
    | FuncId::RegexpSubstr
    | FuncId::OracleRegexpReplace
    | FuncId::User
    | FuncId::Uid
    | FuncId::SysContext
    | FuncId::Contains => oracle::call(id, arg_li, ctx),
    FuncId::SqlUdf(id) => ctx.call_udf(id, arg_li),
    FuncId::Sleep => {
      ctx.effect_sleep(as_f64(arg(arg_li, 0, id)?)?)?;
      Ok(Datum::Null)
    }
    FuncId::Notify => {
      ctx.effect_notify(as_text(arg(arg_li, 0, id)?)?, as_text(arg(arg_li, 1, id)?)?)?;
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
  let sec = match arg_li.get(6) {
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
  let sec_total = value_li[4] as f64 * 3600.0 + value_li[5] as f64 * 60.0 + sec;
  let micro = (sec_total * 1_000_000.0).round();
  // `i64::MAX as f64` rounds up to `2^63`, one past the last `i64`; the exact
  // exclusive upper bound is the negated `i64::MIN` cast, while the lower
  // bound itself is representable.
  if !micro.is_finite() || micro < i64::MIN as f64 || micro >= -(i64::MIN as f64) {
    return Err(Error::NumericOutOfRange("interval microsecond"));
  }
  Ok(Datum::Interval(SqlInterval {
    month,
    day,
    micro: micro as i64,
  }))
}

/// Parses a `bit`/`varbit` value as an unsigned base-2 integer.
fn bit_to_int8(value: Datum<'_>) -> Result<Datum<'static>> {
  if let Datum::Bit(bit) = value {
    let bit_len = bit.bit_len();
    if bit_len > 64 {
      return Err(Error::NumericOutOfRange("bit to int8"));
    }
    let mut acc = 0_u64;
    for idx in 0..bit_len {
      acc = (acc << 1) | u64::from(bit.bit_at(idx) == Some(true));
    }
    return Ok(Datum::Int8(acc as i64));
  }
  let Datum::Text(bit_str) = value else {
    return Err(Error::InvalidArgument(
      "bit conversion requires a bit value",
    ));
  };
  if bit_str.len() > 64 {
    return Err(Error::NumericOutOfRange("bit to int8"));
  }
  let mut acc = 0_u64;
  for byte in bit_str.bytes() {
    if !matches!(byte, b'0' | b'1') {
      return Err(Error::InvalidArgument(
        "bit conversion requires a bit value",
      ));
    }
    acc = acc
      .checked_mul(2)
      .and_then(|value| value.checked_add(u64::from(byte == b'1')))
      .ok_or(Error::NumericOutOfRange("bit to int8"))?;
  }
  // A 64-bit pattern is the two's-complement representation of the target,
  // so a set most significant bit yields a negative value.
  Ok(Datum::Int8(acc as i64))
}

/// Reads one bit of a `bit`/`varbit` value, indexing from the left.
fn bit_get(value: Datum<'_>, index: Datum<'_>) -> Result<Datum<'static>> {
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
  if let Datum::Bit(bit) = value {
    let Some(index) = u64::try_from(index).ok() else {
      return Err(Error::InvalidArgument("get_bit index"));
    };
    let Some(flag) = bit.bit_at(index) else {
      return Err(Error::InvalidArgument("get_bit index out of range"));
    };
    return Ok(Datum::Int4(i32::from(flag)));
  }
  let Datum::Text(bit_str) = value else {
    return Err(Error::InvalidArgument("get_bit requires a bit value"));
  };
  if bit_str.bytes().any(|byte| !matches!(byte, b'0' | b'1')) {
    return Err(Error::InvalidArgument("get_bit requires a bit value"));
  }
  let Some(index) = usize::try_from(index).ok() else {
    return Err(Error::InvalidArgument("get_bit index"));
  };
  let Some(bit) = bit_str.as_bytes().get(index) else {
    return Err(Error::InvalidArgument("get_bit index out of range"));
  };
  Ok(Datum::Int4(i32::from(*bit == b'1')))
}

/// Argument at `index`.
pub(super) fn arg<'a>(arg_li: &[Datum<'a>], index: usize, id: FuncId) -> Result<Datum<'a>> {
  arg_li
    .get(index)
    .copied()
    .ok_or(Error::ArgLen(Box::new(ArgLenData {
      name: id.sql_name(),
      expected: index + 1,
      actual: arg_li.len(),
    })))
}
