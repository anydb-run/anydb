//! Zero-copy scalar and dictionary key deserialization primitives (shared by `stream` and `val`).

use std::borrow::Cow;

use serde::de::{self, IntoDeserializer, Visitor, value::BorrowedStrDeserializer};

use crate::error::{ERR_BYTES, ERR_DICT, ERR_LIST, ERR_UNIT, Error, Result};

#[inline]
pub(super) fn parse_bool(s: &str) -> Result<bool> {
  if s.eq_ignore_ascii_case("true") || s.eq_ignore_ascii_case("yes") {
    Ok(true)
  } else if s.eq_ignore_ascii_case("false") || s.eq_ignore_ascii_case("no") {
    Ok(false)
  } else {
    Err(Error::msg(format!("cannot parse `{s}` as a bool")))
  }
}

#[inline]
pub(super) fn parse_char(s: &str) -> Result<char> {
  let mut char_li = s.chars();
  let c = char_li
    .next()
    .ok_or_else(|| Error::msg("an empty string cannot be parsed as a char"))?;
  if char_li.next().is_some() {
    return Err(Error::msg(format!("`{s}` is not a single character")));
  }
  Ok(c)
}

/// Deserializer for an already extracted single-line/multiline plain string scalar (stack-allocated `Cow`, no extra allocation)
pub(super) struct ScalarDe<'de>(pub Cow<'de, str>);

/// Dictionary key deserializer: borrows the reference instead of cloning an Owned `String`, and fully supports numeric/`bool`/`char`/enum keys
pub(super) struct KeyDe<'a, 'de: 'a>(pub &'a Cow<'de, str>);

macro_rules! scalar_numeric {
  ($($de:ident => $visit:ident => $t:ty),* $(,)?) => {
    $(
      #[inline]
      fn $de<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        let s = self.0.as_ref();
        let n: $t = s
          .trim()
          .parse()
          .map_err(|_| Error::msg(format!("cannot parse `{s}` as {}", stringify!($t))))?;
        visitor.$visit(n)
      }
    )*
  };
}

/// Generate the `Deserializer` implementation shared by [`ScalarDe`] and [`KeyDe`].
/// The only semantic fork between the two is Owned strings: scalars use `visit_string` (transfer ownership),
/// keys use `visit_str` (no cloning); all other numeric/`bool`/`char`/enum/error branches are word-for-word identical
macro_rules! scalar_deserializer {
  ($owned_visit:ident) => {
    #[inline]
    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
      match self.0 {
        Cow::Borrowed(s) => visitor.visit_borrowed_str(s),
        Cow::Owned(s) => visitor.$owned_visit(s),
      }
    }

    #[inline]
    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
      visitor.visit_bool(parse_bool(self.0.as_ref())?)
    }

    #[inline]
    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
      visitor.visit_char(parse_char(self.0.as_ref())?)
    }

    #[inline]
    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
      self.deserialize_any(visitor)
    }

    #[inline]
    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
      self.deserialize_any(visitor)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, _: V) -> Result<V::Value> {
      Err(Error::msg(ERR_BYTES))
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, _: V) -> Result<V::Value> {
      Err(Error::msg(ERR_BYTES))
    }

    #[inline]
    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
      if self.0.is_empty() {
        visitor.visit_none()
      } else {
        visitor.visit_some(self)
      }
    }

    #[inline]
    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
      if self.0.is_empty() {
        visitor.visit_unit()
      } else {
        Err(Error::msg(ERR_UNIT))
      }
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
      self,
      _: &'static str,
      visitor: V,
    ) -> Result<V::Value> {
      self.deserialize_unit(visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
      self,
      _: &'static str,
      visitor: V,
    ) -> Result<V::Value> {
      visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, _: V) -> Result<V::Value> {
      Err(Error::msg(ERR_LIST))
    }

    fn deserialize_tuple<V: Visitor<'de>>(self, _: usize, _: V) -> Result<V::Value> {
      Err(Error::msg(ERR_LIST))
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
      self,
      _: &'static str,
      _: usize,
      _: V,
    ) -> Result<V::Value> {
      Err(Error::msg(ERR_LIST))
    }

    fn deserialize_map<V: Visitor<'de>>(self, _: V) -> Result<V::Value> {
      Err(Error::msg(ERR_DICT))
    }

    fn deserialize_struct<V: Visitor<'de>>(
      self,
      _: &'static str,
      _: &'static [&'static str],
      _: V,
    ) -> Result<V::Value> {
      Err(Error::msg(ERR_DICT))
    }

    fn deserialize_enum<V: Visitor<'de>>(
      self,
      _: &'static str,
      _: &'static [&'static str],
      visitor: V,
    ) -> Result<V::Value> {
      match self.0 {
        Cow::Borrowed(b) => visitor.visit_enum(BorrowedStrDeserializer::new(b)),
        Cow::Owned(o) => visitor.visit_enum(o.as_str().into_deserializer()),
      }
    }

    #[inline]
    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
      self.deserialize_any(visitor)
    }

    #[inline]
    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
      visitor.visit_unit()
    }

    scalar_numeric! {
      deserialize_i8 => visit_i8 => i8,
      deserialize_i16 => visit_i16 => i16,
      deserialize_i32 => visit_i32 => i32,
      deserialize_i64 => visit_i64 => i64,
      deserialize_i128 => visit_i128 => i128,
      deserialize_u8 => visit_u8 => u8,
      deserialize_u16 => visit_u16 => u16,
      deserialize_u32 => visit_u32 => u32,
      deserialize_u64 => visit_u64 => u64,
      deserialize_u128 => visit_u128 => u128,
      deserialize_f32 => visit_f32 => f32,
      deserialize_f64 => visit_f64 => f64,
    }
  };
}

impl<'de> de::Deserializer<'de> for ScalarDe<'de> {
  type Error = Error;

  scalar_deserializer!(visit_string);
}

impl<'a, 'de: 'a> de::Deserializer<'de> for KeyDe<'a, 'de> {
  type Error = Error;

  scalar_deserializer!(visit_str);
}
