//! Pure Rust serialization traits and the self-describing encode/decode
//! context shared by generated models and the dynamic row codec.

use core::{hash::Hash, str};
use std::collections::BTreeMap;

use anydb_base::PgNumeric;
use ihash::HashMap;
use jiff::Timestamp;
use sonic_rs::Value;
use uuid::Uuid;

use crate::{
  decimal,
  error::{Error, Result},
  meta::{MetaRead, MetaWrite},
  schema::TypeDef,
  type_id as tid,
  wire::{
    Reader, put_bytes, put_str, put_timestamp, put_var_i32, put_var_i64, put_var_u32, put_var_u64,
  },
};

/// A value that writes its own Fory body.
pub trait ForyEncode {
  /// Wire type id written into field metadata.
  fn fory_type_id() -> u32;

  /// Whether a collection owner must write this value's type metadata once.
  #[inline]
  fn needs_type_info() -> bool {
    false
  }

  /// Whether this value is an optional wrapper.
  #[inline]
  fn is_option() -> bool {
    false
  }

  /// Whether this value is a null optional.
  #[inline]
  fn is_none(&self) -> bool {
    false
  }

  /// Static TypeDef for a collection element that needs inline metadata.
  #[inline]
  fn type_def_opt() -> Option<TypeDef> {
    None
  }

  /// Writes the value body.
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()>;

  /// Writes an element body, optionally including a null flag.
  #[inline]
  fn encode_nullable(&self, ctx: &mut EncodeContext<'_>, nullable: bool) -> Result<()> {
    let _ = nullable;
    self.encode(ctx)
  }
}

/// A value that reads its own Fory body.
pub trait ForyDecode<'a>: Sized {
  /// Whether this value is an optional wrapper.
  #[inline]
  fn is_option() -> bool {
    false
  }

  /// Reads one value body.
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self>;

  /// Reads an element body, optionally including a null flag.
  #[inline]
  fn decode_nullable(ctx: &mut DecodeContext<'a>, nullable: bool) -> Result<Self> {
    let _ = nullable;
    Self::decode(ctx)
  }

  /// Builds the value stored for an explicit null entry.
  #[inline]
  fn null_value() -> Result<Self> {
    Err(Error::Value("null value is unsupported"))
  }
}

/// A struct that describes its Fory TypeDef.
pub trait ForyTypeDef {
  /// Static TypeDef used for the first value in a stream.
  fn type_def() -> TypeDef;
}

/// Writer state for one Fory stream.
#[derive(Debug)]
pub struct EncodeContext<'a> {
  out: &'a mut Vec<u8>,
  meta: MetaWrite,
}

impl<'a> EncodeContext<'a> {
  /// Wraps an output buffer.
  pub fn new(out: &'a mut Vec<u8>) -> Self {
    Self {
      out,
      meta: MetaWrite::default(),
    }
  }

  /// Borrows the output buffer.
  pub fn out(&mut self) -> &mut Vec<u8> {
    self.out
  }

  /// Writes a complete root payload.
  pub fn write_root<T: ForyEncode + ForyTypeDef>(&mut self, value: &T) -> Result<()> {
    self.out.push(tid::HEAD_XLANG);
    self.out.push(tid::REF_NOT_NULL as u8);
    let type_def = T::type_def();
    self.meta.write_type_info(self.out, &type_def)?;
    value.encode(self)
  }

  /// Writes a nested struct with its inline type metadata.
  pub fn write_struct<T: ForyEncode + ForyTypeDef>(&mut self, value: &T) -> Result<()> {
    let type_def = T::type_def();
    self.meta.write_type_info(self.out, &type_def)?;
    value.encode(self)
  }

  /// Writes a non-null nested struct field.
  pub fn write_struct_field<T: ForyEncode + ForyTypeDef>(&mut self, value: &T) -> Result<()> {
    self.write_struct(value)
  }

  /// Writes an optional nested struct field.
  pub fn write_opt_struct_field<T: ForyEncode + ForyTypeDef>(
    &mut self,
    value: &Option<T>,
  ) -> Result<()> {
    match value {
      Some(value) => {
        self.out.push(tid::REF_NOT_NULL as u8);
        self.write_struct(value)
      }
      None => {
        self.out.push(tid::REF_NULL as u8);
        Ok(())
      }
    }
  }

  /// Writes an explicitly typed struct.
  pub fn write_type_def(&mut self, type_def: &TypeDef) -> Result<()> {
    self.meta.write_type_info(self.out, type_def)
  }

  fn push_bool(&mut self, value: bool) {
    self.out.push(u8::from(value));
  }

  fn push_i8(&mut self, value: i8) {
    self.out.push(value as u8);
  }

  fn push_u8(&mut self, value: u8) {
    self.out.push(value);
  }

  fn push_i16(&mut self, value: i16) {
    self.out.extend_from_slice(&value.to_le_bytes());
  }

  fn push_u16(&mut self, value: u16) {
    self.out.extend_from_slice(&value.to_le_bytes());
  }

  fn push_f32(&mut self, value: f32) {
    self.out.extend_from_slice(&value.to_le_bytes());
  }

  fn push_f64(&mut self, value: f64) {
    self.out.extend_from_slice(&value.to_le_bytes());
  }

  fn push_i128(&mut self, value: i128) {
    self.out.extend_from_slice(&value.to_le_bytes());
  }

  fn push_u128(&mut self, value: u128) {
    self.out.extend_from_slice(&value.to_le_bytes());
  }
}

/// Reader state for one Fory stream.
#[derive(Debug)]
pub struct DecodeContext<'a> {
  reader: Reader<'a>,
  meta: MetaRead,
}

impl<'a> DecodeContext<'a> {
  /// Wraps an encoded payload.
  pub fn new(bytes: &'a [u8]) -> Self {
    Self {
      reader: Reader::new(bytes),
      meta: MetaRead::default(),
    }
  }

  /// Borrows the underlying reader.
  pub fn reader(&mut self) -> &mut Reader<'a> {
    &mut self.reader
  }

  /// Borrows the underlying reader without creating a new cursor.
  pub fn peek_reader(&self) -> &Reader<'a> {
    &self.reader
  }

  /// Reads a complete root payload.
  pub fn read_root<T: ForyDecode<'a> + ForyTypeDef>(&mut self) -> Result<T> {
    let head = self.reader.read_u8()?;
    if head & !(tid::HEAD_XLANG | tid::HEAD_OUT_OF_BAND) != 0 {
      return Err(Error::Corrupt("root header bitmap is invalid"));
    }
    if head & tid::HEAD_OUT_OF_BAND != 0 {
      return Err(Error::Corrupt("out-of-band payloads are unsupported"));
    }
    let flag = self.reader.read_i8()?;
    if flag == tid::REF_NULL {
      return Err(Error::Corrupt("root value is null"));
    }
    if flag != tid::REF_NOT_NULL && flag != tid::REF_VALUE {
      return Err(Error::Corrupt("root reference flag is invalid"));
    }
    self.meta.read_type_info(&mut self.reader)?;
    T::decode(self)
  }

  /// Reads a nested struct with its inline type metadata.
  pub fn read_struct<T: ForyDecode<'a> + ForyTypeDef>(&mut self) -> Result<T> {
    self.meta.read_type_info(&mut self.reader)?;
    T::decode(self)
  }

  /// Reads a non-null nested struct field.
  pub fn read_struct_field<T: ForyDecode<'a> + ForyTypeDef>(&mut self) -> Result<T> {
    self.read_struct()
  }

  /// Reads an optional nested struct field.
  pub fn read_opt_struct_field<T: ForyDecode<'a> + ForyTypeDef>(&mut self) -> Result<Option<T>> {
    let flag = self.reader.read_i8()?;
    match flag {
      tid::REF_NULL => Ok(None),
      tid::REF_NOT_NULL | tid::REF_VALUE => self.read_struct().map(Some),
      _ => Err(Error::Corrupt("optional struct reference flag is invalid")),
    }
  }

  /// Consumes one inline collection element type header.
  pub fn skip_type_info(&mut self) -> Result<()> {
    self.meta.read_type_info(&mut self.reader).map(|_| ())
  }
}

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
  ($ty:ty, $method:ident) => {
    impl<'a> ForyDecode<'a> for $ty {
      #[inline]
      fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
        ctx.reader.$method()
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

decode_fixed!(i8, read_i8);
decode_fixed!(u8, read_u8);
decode_fixed!(i16, read_i16);
decode_fixed!(u16, read_u16);
decode_fixed!(f32, read_f32);
decode_fixed!(f64, read_f64);
decode_fixed!(i128, read_i128);
decode_fixed!(u128, read_u128);

impl<'a> ForyDecode<'a> for bool {
  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    Ok(ctx.reader.read_u8()? != 0)
  }
}

impl ForyEncode for i32 {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::VARINT32
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_var_i32(ctx.out, *self);
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for i32 {
  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader.read_var_i32()
  }
}

impl ForyEncode for u32 {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::VAR_UINT32
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_var_u32(ctx.out, *self);
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for u32 {
  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader.read_var_u32()
  }
}

impl ForyEncode for i64 {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::VARINT64
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_var_i64(ctx.out, *self);
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for i64 {
  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader.read_var_i64()
  }
}

impl ForyEncode for u64 {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::VAR_UINT64
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_var_u64(ctx.out, *self);
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for u64 {
  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader.read_var_u64()
  }
}

impl ForyEncode for str {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::STRING
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_str(ctx.out, self);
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
    put_str(ctx.out, self);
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
    put_str(ctx.out, self);
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for &'a str {
  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader.read_str()
  }
}

impl<'a> ForyDecode<'a> for String {
  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader.read_str().map(str::to_owned)
  }
}

impl ForyEncode for [u8] {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::BINARY
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_bytes(ctx.out, self);
    Ok(())
  }
}

impl ForyEncode for &[u8] {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::BINARY
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_bytes(ctx.out, self);
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for &'a [u8] {
  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    ctx.reader.read_bytes()
  }
}

impl ForyEncode for Uuid {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::BINARY
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    put_bytes(ctx.out, self.as_bytes());
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for Uuid {
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let bytes = ctx.reader.read_bytes()?;
    let raw: [u8; 16] = bytes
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
    put_timestamp(ctx.out, self.as_second(), self.subsec_nanosecond());
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for Timestamp {
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let (seconds, nanos) = ctx.reader.read_timestamp()?;
    Timestamp::new(seconds, nanos as i32).map_err(|_| Error::Corrupt("timestamp is out of range"))
  }
}

impl ForyEncode for PgNumeric {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::DECIMAL
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    decimal::put_numeric(ctx.out, self)
  }
}

impl<'a> ForyDecode<'a> for PgNumeric {
  #[inline]
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    decimal::read_numeric(&mut ctx.reader)
  }
}

impl ForyEncode for Value {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::STRING
  }

  #[inline]
  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    let text = sonic_rs::to_string(self).map_err(|_| Error::Value("json encoding failed"))?;
    put_str(ctx.out, &text);
    Ok(())
  }
}

impl<'a> ForyDecode<'a> for Value {
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let text = ctx.reader.read_str()?;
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
  fn type_def_opt() -> Option<TypeDef> {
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
          ctx.out.push(tid::REF_NOT_NULL as u8);
        }
        value.encode(ctx)
      }
      None if nullable => {
        ctx.out.push(tid::REF_NULL as u8);
        Ok(())
      }
      None => Err(Error::Value("null element in a non-nullable collection")),
    }
  }
}

impl<'a, T: ForyDecode<'a>> ForyDecode<'a> for Option<T> {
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
    let flag = ctx.reader.read_i8()?;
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

impl<T: ForyEncode> ForyEncode for Vec<T> {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::LIST
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    let len = u32::try_from(self.len()).map_err(|_| Error::Value("list is too long"))?;
    put_var_u32(ctx.out, len);
    if self.is_empty() {
      return Ok(());
    }
    let declared = !T::needs_type_info();
    let has_null = T::is_option() && self.iter().any(ForyEncode::is_none);
    let mut header = tid::IS_SAME_TYPE;
    if declared {
      header |= tid::DECL_ELEMENT_TYPE;
    }
    if has_null {
      header |= tid::HAS_NULL;
    }
    ctx.out.push(header);
    if !declared {
      put_collection_type::<T>(ctx)?;
    }
    for item in self {
      item.encode_nullable(ctx, has_null)?;
    }
    Ok(())
  }
}

impl<'a, T: ForyDecode<'a>> ForyDecode<'a> for Vec<T> {
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let len = ctx.reader.read_var_u32()? as usize;
    if len > MAX_CONTAINER_ITEMS {
      return Err(Error::Corrupt("list length exceeds the container limit"));
    }
    if len == 0 {
      return Ok(Vec::new());
    }
    let header = ctx.reader.read_u8()?;
    if header & tid::IS_SAME_TYPE == 0 || header & tid::TRACKING_REF != 0 {
      return Err(Error::UnsupportedType(tid::LIST));
    }
    let declared = header & tid::DECL_ELEMENT_TYPE != 0;
    let has_null = header & tid::HAS_NULL != 0;
    if has_null && !T::is_option() {
      return Err(Error::Value("nullable elements require Option"));
    }
    if !declared {
      ctx.skip_type_info()?;
    }
    let mut item_li = Vec::with_capacity(len);
    for _ in 0..len {
      item_li.push(T::decode_nullable(ctx, has_null)?);
    }
    Ok(item_li)
  }
}

impl<K: ForyEncode, V: ForyEncode> ForyEncode for BTreeMap<K, V> {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::MAP
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    encode_map_body(ctx, self.iter())
  }
}

impl<'a, K: ForyDecode<'a> + Ord, V: ForyDecode<'a>> ForyDecode<'a> for BTreeMap<K, V> {
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let len = ctx.reader.read_var_u32()? as usize;
    let mut map = BTreeMap::new();
    read_map_body(ctx, len, |key, value| {
      map.insert(key, value);
    })?;
    Ok(map)
  }
}

impl<K: ForyEncode, V: ForyEncode> ForyEncode for HashMap<K, V> {
  #[inline]
  fn fory_type_id() -> u32 {
    tid::MAP
  }

  fn encode(&self, ctx: &mut EncodeContext<'_>) -> Result<()> {
    encode_map_body(ctx, self.iter())
  }
}

impl<'a, K, V> ForyDecode<'a> for HashMap<K, V>
where
  K: ForyDecode<'a> + Hash + Eq,
  V: ForyDecode<'a>,
{
  fn decode(ctx: &mut DecodeContext<'a>) -> Result<Self> {
    let len = ctx.reader.read_var_u32()? as usize;
    let mut map = HashMap::default();
    read_map_body(ctx, len, |key, value| {
      map.insert(key, value);
    })?;
    Ok(map)
  }
}

fn put_collection_type<T: ForyEncode>(ctx: &mut EncodeContext<'_>) -> Result<()> {
  let type_def =
    T::type_def_opt().ok_or(Error::Value("collection element type metadata is missing"))?;
  ctx.write_type_def(&type_def)
}

fn encode_map_body<'a, K: ForyEncode + 'a, V: ForyEncode + 'a>(
  ctx: &mut EncodeContext<'_>,
  iter: impl Iterator<Item = (&'a K, &'a V)>,
) -> Result<()> {
  if K::is_option() {
    return Err(Error::Value("map keys cannot be optional"));
  }
  let entry_li: Vec<(&K, &V)> = iter.collect();
  let len = u32::try_from(entry_li.len()).map_err(|_| Error::Value("map is too long"))?;
  put_var_u32(ctx.out, len);
  if entry_li.is_empty() {
    return Ok(());
  }
  let key_declared = !K::needs_type_info();
  let value_declared = !V::needs_type_info();
  let value_nullable = V::is_option();
  let mut index = 0usize;
  while index < entry_li.len() {
    let Some((key, value)) = entry_li.get(index) else {
      return Err(Error::Value("map entry index is out of range"));
    };
    if value_nullable && value.is_none() {
      let mut header = tid::VALUE_NULL;
      if key_declared {
        header |= tid::DECL_KEY_TYPE;
      }
      ctx.out.push(header);
      if !key_declared {
        put_collection_type::<K>(ctx)?;
      }
      key.encode(ctx)?;
      index += 1;
      continue;
    }
    let start = index;
    let end = (start + tid::MAP_CHUNK_MAX).min(entry_li.len());
    while index < end {
      if value_nullable && entry_li[index].1.is_none() {
        break;
      }
      index += 1;
    }
    let count = index - start;
    let mut header = 0u8;
    if key_declared {
      header |= tid::DECL_KEY_TYPE;
    }
    if value_declared {
      header |= tid::DECL_VALUE_TYPE;
    }
    ctx.out.push(header);
    ctx.out.push(count as u8);
    if !key_declared {
      put_collection_type::<K>(ctx)?;
    }
    if !value_declared {
      put_collection_type::<V>(ctx)?;
    }
    for (key, value) in &entry_li[start..index] {
      key.encode(ctx)?;
      value.encode_nullable(ctx, false)?;
    }
  }
  Ok(())
}

fn read_map_body<'a, K, V>(
  ctx: &mut DecodeContext<'a>,
  len: usize,
  mut insert: impl FnMut(K, V),
) -> Result<()>
where
  K: ForyDecode<'a>,
  V: ForyDecode<'a>,
{
  if len > MAX_CONTAINER_ITEMS {
    return Err(Error::Corrupt("map length exceeds the container limit"));
  }
  let mut read = 0usize;
  while read < len {
    let header = ctx.reader.read_u8()?;
    if header & (tid::TRACKING_REF | tid::TRACKING_VALUE_REF) != 0 {
      return Err(Error::UnsupportedType(tid::MAP));
    }
    if header & tid::KEY_NULL != 0 {
      return Err(Error::Value("null map keys are unsupported"));
    }
    let key_declared = header & tid::DECL_KEY_TYPE != 0;
    let value_declared = header & tid::DECL_VALUE_TYPE != 0;
    if header & tid::VALUE_NULL != 0 {
      if !key_declared {
        ctx.skip_type_info()?;
      }
      let key = K::decode(ctx)?;
      let value = V::null_value()?;
      insert(key, value);
      read += 1;
      continue;
    }
    let chunk = usize::from(ctx.reader.read_u8()?);
    if chunk == 0 || chunk > len - read {
      return Err(Error::Corrupt("map chunk exceeds the entry count"));
    }
    if !key_declared {
      ctx.skip_type_info()?;
    }
    if !value_declared {
      ctx.skip_type_info()?;
    }
    for _ in 0..chunk {
      let key = K::decode(ctx)?;
      let value = V::decode_nullable(ctx, false)?;
      insert(key, value);
    }
    read += chunk;
  }
  Ok(())
}

const MAX_CONTAINER_ITEMS: usize = 1 << 24;
