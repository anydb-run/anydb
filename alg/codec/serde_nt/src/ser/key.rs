//! Allocation-free dictionary key writer: writes scalar keys directly into the `out` buffer without allocating a temporary `String`.

use itoa::Buffer as ItoaBuffer;
use serde::{
  Serialize,
  ser::{self, Impossible},
};
use zmij::Buffer as ZmijBuffer;

use super::{Ctx, write_dict_key};
use crate::error::{ERR_KEY_STR, Error, Result};

pub(super) struct KeyWriter<'a> {
  pub(super) out: &'a mut String,
  pub(super) depth: usize,
}

impl KeyWriter<'_> {
  #[inline]
  fn emit(self, s: &str) -> Result<(usize, Ctx)> {
    Ok(write_dict_key(self.out, self.depth, s))
  }
}

macro_rules! key_int {
  ($($method:ident => $t:ty),* $(,)?) => {
    $(
      #[inline]
      fn $method(self, v: $t) -> Result<Self::Ok> {
        let mut b = ItoaBuffer::new();
        self.emit(b.format(v))
      }
    )*
  };
}

impl ser::Serializer for KeyWriter<'_> {
  type Ok = (usize, Ctx);
  type Error = Error;
  type SerializeSeq = Impossible<(usize, Ctx), Error>;
  type SerializeTuple = Impossible<(usize, Ctx), Error>;
  type SerializeTupleStruct = Impossible<(usize, Ctx), Error>;
  type SerializeTupleVariant = Impossible<(usize, Ctx), Error>;
  type SerializeMap = Impossible<(usize, Ctx), Error>;
  type SerializeStruct = Impossible<(usize, Ctx), Error>;
  type SerializeStructVariant = Impossible<(usize, Ctx), Error>;

  fn serialize_bool(self, v: bool) -> Result<Self::Ok> {
    self.emit(if v { "true" } else { "false" })
  }

  key_int! {
    serialize_i8 => i8,
    serialize_i16 => i16,
    serialize_i32 => i32,
    serialize_i64 => i64,
    serialize_i128 => i128,
    serialize_u8 => u8,
    serialize_u16 => u16,
    serialize_u32 => u32,
    serialize_u64 => u64,
    serialize_u128 => u128,
  }

  fn serialize_f32(self, v: f32) -> Result<Self::Ok> {
    let mut b = ZmijBuffer::new();
    self.emit(b.format(v))
  }

  fn serialize_f64(self, v: f64) -> Result<Self::Ok> {
    let mut b = ZmijBuffer::new();
    self.emit(b.format(v))
  }

  fn serialize_char(self, v: char) -> Result<Self::Ok> {
    let mut buf = [0u8; 4];
    self.emit(v.encode_utf8(&mut buf))
  }

  #[inline]
  fn serialize_str(self, v: &str) -> Result<Self::Ok> {
    self.emit(v)
  }

  fn serialize_bytes(self, _: &[u8]) -> Result<Self::Ok> {
    Err(Error::msg(ERR_KEY_STR))
  }

  fn serialize_none(self) -> Result<Self::Ok> {
    self.emit("")
  }

  fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Self::Ok> {
    value.serialize(self)
  }

  fn serialize_unit(self) -> Result<Self::Ok> {
    self.emit("")
  }

  fn serialize_unit_struct(self, _: &'static str) -> Result<Self::Ok> {
    self.emit("")
  }

  fn serialize_unit_variant(self, _: &'static str, _: u32, v: &'static str) -> Result<Self::Ok> {
    self.emit(v)
  }

  fn serialize_newtype_struct<T: Serialize + ?Sized>(
    self,
    _: &'static str,
    value: &T,
  ) -> Result<Self::Ok> {
    value.serialize(self)
  }

  fn serialize_newtype_variant<T: Serialize + ?Sized>(
    self,
    _: &'static str,
    _: u32,
    _: &'static str,
    _: &T,
  ) -> Result<Self::Ok> {
    Err(Error::msg(ERR_KEY_STR))
  }

  fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq> {
    Err(Error::msg(ERR_KEY_STR))
  }

  fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple> {
    Err(Error::msg(ERR_KEY_STR))
  }

  fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self::SerializeTupleStruct> {
    Err(Error::msg(ERR_KEY_STR))
  }

  fn serialize_tuple_variant(
    self,
    _: &'static str,
    _: u32,
    _: &'static str,
    _: usize,
  ) -> Result<Self::SerializeTupleVariant> {
    Err(Error::msg(ERR_KEY_STR))
  }

  fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap> {
    Err(Error::msg(ERR_KEY_STR))
  }

  fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self::SerializeStruct> {
    Err(Error::msg(ERR_KEY_STR))
  }

  fn serialize_struct_variant(
    self,
    _: &'static str,
    _: u32,
    _: &'static str,
    _: usize,
  ) -> Result<Self::SerializeStructVariant> {
    Err(Error::msg(ERR_KEY_STR))
  }
}
