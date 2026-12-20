//! `tipb::SelectResponse` decoding for columnar chunk and default row encodings.

use anydb_kv_proto::tipb::{self, FieldType};
use anydb_tuple::{
  Error as TupleError, KeyDatum, MyTime, NANO_PER_MICRO, VectorFloat32Ref, decode, decode_numeric,
};
use hipstr::LocalHipByt;
use prost::Message;

use super::{
  CoprBatch, CoprValue, TP_BLOB, TP_DATE, TP_DATETIME, TP_JSON, TP_TIMESTAMP, TP_VECTOR_FLOAT32,
  columnar::CoprColumnChunk,
};
use crate::error::{KvError, KvResult};

/// Width of one four-byte fixed vector element.
const FIXED_CELL_LEN_4: usize = 4;

/// Decodes one `tipb::SelectResponse` into `out`.
///
/// `TypeChunk` decodes directly into compact columnar buffers inside
/// [`CoprBatch`], bypassing per-cell `CoprValue` boxing and double transpose.
/// `TypeDefault` decodes sequential datum rows into row-major storage.
pub fn decode_select(out: &mut CoprBatch, data: &[u8], field_li: &[FieldType]) -> KvResult<()> {
  out.set_col_cnt(field_li.len())?;
  let resp = tipb::SelectResponse::decode(data)
    .map_err(|_| KvError::Coprocessor("malformed select response"))?;
  if resp.error.is_some() {
    return Err(KvError::Coprocessor(
      "tikv select response reported an error",
    ));
  }
  let encode_type = tipb::EncodeType::try_from(resp.encode_type)
    .map_err(|_| KvError::Coprocessor("unknown select response encode type"))?;
  match encode_type {
    tipb::EncodeType::TypeChunk => {
      for chunk in resp.chunk_li {
        let (col_chunk, handle_buf, handle_off) =
          CoprColumnChunk::decode_wire_chunk(&chunk, field_li)?;
        out.append_column_chunk(col_chunk, handle_buf, handle_off)?;
      }
    }
    tipb::EncodeType::TypeDefault => {
      for chunk in resp.chunk_li {
        decode_default_chunk(out, &chunk, field_li)?;
      }
    }
    // TiFlash block encoding is never requested by this client and cannot be
    // decoded as either row or chunk layout.
    tipb::EncodeType::TypeChblock => {
      return Err(KvError::Coprocessor(
        "unsupported select response encode type",
      ));
    }
  }
  Ok(())
}

/// Decodes one `TypeDefault` chunk whose `row_data` holds datum rows.
fn decode_default_chunk(
  out: &mut CoprBatch,
  chunk: &tipb::Chunk,
  field_li: &[FieldType],
) -> KvResult<()> {
  let col_cnt = field_li.len();
  let mut cursor = chunk.row_data.as_slice();
  let mut value_li = Vec::new();
  while !cursor.is_empty() {
    let datum = decode(&mut cursor).map_err(|_| KvError::Coprocessor("malformed row datum"))?;
    let field = if col_cnt == 0 {
      None
    } else {
      field_li.get(value_li.len() % col_cnt)
    };
    value_li.push(datum_value(&datum, field)?);
  }
  if value_li.is_empty() {
    return Ok(());
  }
  if col_cnt == 0 {
    return Err(KvError::Coprocessor(
      "row datums are present without an output schema",
    ));
  }
  if !value_li.len().is_multiple_of(col_cnt) {
    return Err(KvError::Coprocessor(
      "row datum count is not a multiple of the output schema",
    ));
  }
  out.set_col_cnt(col_cnt)?;
  let row_cnt = value_li.len() / col_cnt;
  out.reserve_row_li(row_cnt, chunk.row_meta_li.len().saturating_mul(8));
  let mut value_iter = value_li.into_iter();
  for index in 0..row_cnt {
    let handle = chunk
      .row_meta_li
      .get(index)
      .map(|meta| meta.handle.to_be_bytes());
    out.push_row(
      handle.as_ref().map_or(&[][..], |handle| handle.as_slice()),
      value_iter.by_ref().take(col_cnt),
    )?;
  }
  Ok(())
}

/// Converts one decoded datum into a coprocessor value.
///
/// The output field decides whether a byte string is text or binary: TiDB
/// encodes both with the same datum codec, so only the schema separates a
/// `bytea` payload from a UTF-8 string. Temporal columns arrive as packed
/// `Time` values and are placed on the Unix timeline, while durations and
/// decimals keep their native units decoded.
fn datum_value(datum: &KeyDatum<'_>, field: Option<&FieldType>) -> KvResult<CoprValue> {
  match datum {
    KeyDatum::Null | KeyDatum::Min | KeyDatum::Max => Ok(CoprValue::Null),
    KeyDatum::Int(value) => Ok(CoprValue::Int(*value)),
    KeyDatum::Uint(value) => match field.map(|field| field.tp) {
      Some(TP_DATE) => MyTime::unpack(*value)
        .to_unix_day()
        .map(|day| CoprValue::Int(i64::from(day)))
        .map_err(|_| KvError::Coprocessor("invalid date datum")),
      Some(TP_TIMESTAMP | TP_DATETIME) => MyTime::unpack(*value)
        .to_unix_micro()
        .map(CoprValue::Int)
        .map_err(|_| KvError::Coprocessor("invalid datetime datum")),
      _ => Ok(CoprValue::Uint(*value)),
    },
    KeyDatum::Float(value) => Ok(CoprValue::Float(*value)),
    KeyDatum::Bytea(value) => match field.map(|field| field.tp) {
      // JSON travels as binary bytes like a blob, so a UTF-8 conversion would
      // corrupt it before the target type decodes it.
      Some(TP_BLOB | TP_JSON) => Ok(CoprValue::Bytea(LocalHipByt::from(&value[..]))),
      Some(TP_VECTOR_FLOAT32) => decode_vector(value),
      _ => text_value(value),
    },
    KeyDatum::Vector(vector) => Ok(vector_value(*vector)),
    KeyDatum::Decimal(value) => decode_numeric(value)
      .map(CoprValue::Decimal)
      .map_err(|_| KvError::Coprocessor("invalid decimal datum")),
    // A native JSON datum is already the binary payload, so keep its bytes and
    // let the target column type decode them.
    KeyDatum::Json(value) => Ok(CoprValue::Bytea(LocalHipByt::from(*value))),
    KeyDatum::Duration(value) => Ok(CoprValue::Int(*value / NANO_PER_MICRO)),
  }
}

/// Decodes one UTF-8 text datum, rejecting malformed bytes.
fn text_value(raw: &[u8]) -> KvResult<CoprValue> {
  String::from_utf8(raw.to_vec())
    .map(|text| CoprValue::Text(text.into()))
    .map_err(|_| KvError::Coprocessor("text datum is not valid UTF-8"))
}

/// Decodes one complete `VectorFloat32` wire payload into coprocessor elements.
fn decode_vector(raw: &[u8]) -> KvResult<CoprValue> {
  let mut slice = raw;
  let vector = VectorFloat32Ref::decode(&mut slice).map_err(vector_error)?;
  if !slice.is_empty() {
    return Err(KvError::Coprocessor("trailing bytes in vector payload"));
  }
  Ok(vector_value(vector))
}

/// Collects the validated little-endian elements of one vector.
fn vector_value(vector: VectorFloat32Ref<'_>) -> CoprValue {
  CoprValue::Vector(
    vector
      .as_raw()
      .as_chunks::<FIXED_CELL_LEN_4>()
      .0
      .iter()
      .map(|chunk| f32::from_le_bytes(*chunk))
      .collect(),
  )
}

/// Maps a tuple codec failure onto a coprocessor error.
fn vector_error(error: TupleError) -> KvError {
  match error {
    TupleError::VectorNotFinite(_) => KvError::Coprocessor("vector element is not finite"),
    _ => KvError::Coprocessor("malformed vector payload"),
  }
}
