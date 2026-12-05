//! Scalar, string, binary and optional value implementations.

use anydb_base::SqlDecimal;
use jiff::Timestamp;
use sonic_rs::Value;
use uuid::Uuid;

use super::{DecodeContext, EncodeContext, ForyDecode, ForyEncode};
use crate::{
  decimal,
  error::{Error, Result},
  schema::TypeDef,
  type_id as tid,
  wire::{
    encode_var_u64, put_bin, put_str, put_timestamp, put_var_i32, put_var_i64, put_var_u32,
    put_var_u64,
  },
};

/// Bytes reserved for the longest Fory string header.
const STR_HEADER_MAX: usize = 10;
/// Largest string length that fits the 36-bit Fory header.
const STR_LEN_MAX: usize = 1 << 34;

macro_rules! encode_fixed {
  ($ty:ty, $id:expr, $method:ident) => {
    impl ForyEncode for $ty {
      #[inline]
      fn fory_type_id() -> u32 {
        $id
      }

      #[inline]
      fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
        ctx.$method(*self);
        Ok(())
      }
    }
  };
}

macro_rules! decode_fixed {
  ($ty:ty, $id:expr, $method:ident) => {
    impl<'a> ForyDecode<'a> for $ty {
      #[inline]
      fn fory_type_id() -> u32 {
        $id
      }

      #[inline]
      fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
        ctx.reader().$method()
      }
    }
  };
}

encode_fixed!(bool, tid::BOOL, push_bool);
encode_fixed!(i8, tid::INT8, push_i8);
encode_fixed!(u8, tid::UINT8, push_u8);
encode_fixed!(i16, tid::INT16, push_i16);
encode_fixed!(u16, tid::UINT16, push_u16);
encode_fixed!(f32, tid::FLOAT32, push_f32);
encode_fixed!(f64, tid::FLOAT64, push_f64);
encode_fixed!(i128, tid::INT128, push_i128);
encode_fixed!(u128, tid::U128, push_u128);

decode_fixed!(i8, tid::INT8, read_i8);
decode_fixed!(u8, tid::UINT8, read_u8);
decode_fixed!(i16, tid::INT16, read_i16);
decode_fixed!(u16, tid::UINT16, read_u16);
decode_fixed!(f32, tid::FLOAT32, read_f32);
decode_fixed!(f64, tid::FLOAT64, read_f64);
decode_fixed!(i128, tid::INT128, read_i128);
decode_fixed!(u128, tid::U128, read_u128);

impl<'a> ForyDecode<'a> for bool {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::BOOL
  }

  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    Ok(ctx.reader().read_u8()? != 0)
  }
}

impl ForyEncode for i32 {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::VARINT32
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_var_i32(ctx.out(), *self);
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for i32 {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::VARINT32
  }

  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader().read_var_i32()
  }
}

impl ForyEncode for u32 {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::VAR_UINT32
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_var_u32(ctx.out(), *self);
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for u32 {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::VAR_UINT32
  }

  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader().read_var_u32()
  }
}

impl ForyEncode for i64 {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::VARINT64
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_var_i64(ctx.out(), *self);
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for i64 {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::VARINT64
  }

  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader().read_var_i64()
  }
}

impl ForyEncode for u64 {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::VAR_UINT64
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_var_u64(ctx.out(), *self);
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for u64 {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::VAR_UINT64
  }

  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader().read_var_u64()
  }
}

impl ForyEncode for str {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::STRING
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_str(ctx.out(), self);
    Ok(())
  }
}

impl ForyEncode for &str {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::STRING
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_str(ctx.out(), self);
    Ok(())
  }
}

impl ForyEncode for String {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::STRING
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_str(ctx.out(), self);
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for &'a str {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::STRING
  }

  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader().read_str()
  }
}

impl<'a> ForyDecode<'a> for String {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::STRING
  }

  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader().read_str().map(str::to_owned)
  }
}

impl ForyEncode for [u8] {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::BINARY
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_bin(ctx.out(), self)
  }
}

impl ForyEncode for &[u8] {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::BINARY
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_bin(ctx.out(), self)
  }
}

impl<'a> ForyDecode<'a> for &'a [u8] {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::BINARY
  }

  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader().read_bin()
  }
}

impl ForyEncode for Uuid {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::BINARY
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_bin(ctx.out(), self.as_bytes())
  }
}

impl<'a> ForyDecode<'a> for Uuid {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::BINARY
  }

  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let raw = ctx.reader().read_bin()?;
    let raw: [u8; 16] = raw
      .try_into()
      .map_err(|_| Error::Corrupt("uuid payload is not sixteen bytes"))?;
    Ok(Uuid::from_bytes(raw))
  }
}

impl ForyEncode for Timestamp {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::TIMESTAMP
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_timestamp(ctx.out(), self.as_second(), self.subsec_nanosecond());
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for Timestamp {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::TIMESTAMP
  }

  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let (sec, nano) = ctx.reader().read_timestamp()?;
    Timestamp::new(sec, nano as i32).map_err(|_| Error::Corrupt("timestamp is out of range"))
  }
}

impl ForyEncode for SqlDecimal {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::DECIMAL
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    decimal::put_numeric(ctx.out(), self)
  }
}

impl<'a> ForyDecode<'a> for SqlDecimal {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::DECIMAL
  }

  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    decimal::read_numeric(ctx.reader())
  }
}

impl ForyEncode for Value {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::STRING
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    // Reserve a worst-case header, stream the JSON body straight into the
    // output, then backfill the header and slide the body over the slack. No
    // intermediate string is allocated.
    let start = ctx.out().len();
    ctx.out().resize(start + STR_HEADER_MAX, 0);
    sonic_rs::to_writer(&mut *ctx.out(), self).map_err(|_| Error::Value("json encoding failed"))?;
    let body_start = start + STR_HEADER_MAX;
    let len = ctx.out().len() - body_start;
    if len >= STR_LEN_MAX {
      return Err(Error::Value("json text is too long"));
    }
    let mut header = [0u8; STR_HEADER_MAX];
    let header_len = encode_var_u64(&mut header, (len as u64) << 2 | 2);
    let out = ctx.out();
    if let Some(slot) = out.get_mut(start..start + header_len) {
      slot.copy_from_slice(&header[..header_len]);
    }
    out.copy_within(body_start.., start + header_len);
    out.truncate(start + header_len + len);
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for Value {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::STRING
  }

  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let text = ctx.reader().read_str()?;
    sonic_rs::from_str(text).map_err(|_| Error::Corrupt("json text is invalid"))
  }
}

impl<T: ForyEncode> ForyEncode for Option<T> {
  #[inline]
  fn fory_type_id() -> u32 {
    T::fory_type_id()
  }

  #[inline]
  fn needs_type_info() -> bool {
    T::needs_type_info()
  }

  #[inline]
  fn is_option() -> bool {
    true
  }

  #[inline]
  fn is_none(&self) -> bool {
    self.is_none()
  }

  #[inline]
  fn type_def_opt() -> Result<Option<TypeDef>> {
    T::type_def_opt()
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    self.encode_nullable(ctx, true)
  }

  fn encode_nullable(&self, ctx: &mut EncodeContext<'_>, nullable: bool) -> Result<()> {
    match self {
      Some(value) => {
        if nullable {
          ctx.out().push(tid::REF_NOT_NULL as u8);
        }
        value.encode(ctx)
      }
      None if nullable => {
        ctx.out().push(tid::REF_NULL as u8);
        Ok(())
      }
      None => Err(Error::Value("null element in a non-nullable collection")),
    }
  }
}

impl<'a, T: ForyDecode<'a>> ForyDecode<'a> for Option<T> {
  #[inline]
  fn fory_type_id() -> u32 {
    T::fory_type_id()
  }

  #[inline]
  fn needs_type_info() -> bool {
    T::needs_type_info()
  }

  #[inline]
  fn type_def_opt() -> Result<Option<TypeDef>> {
    T::type_def_opt()
  }

  #[inline]
  fn is_option() -> bool {
    true
  }

  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    Self::decode_nullable(ctx, true)
  }

  fn decode_nullable(ctx: &mut DecodeContext<'a>, nullable: bool) -> Result<Self> {
    if !nullable {
      return T::decode(ctx).map(Some);
    }
    let flag = ctx.reader().read_i8()?;
    match flag {
      tid::REF_NULL => Ok(None),
      tid::REF_NOT_NULL | tid::REF_VALUE => T::decode(ctx).map(Some),
      _ => Err(Error::Corrupt("optional reference flag is invalid")),
    }
  }

  #[inline]
  fn null_value() -> Result<Self> {
    Ok(None)
  }
}
