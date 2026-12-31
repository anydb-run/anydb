//! serde `Deserializer` for the block node at the current `depth`: dispatches on `LineKind` to a scalar / child container / inline value.

use std::borrow::Cow;

use nt_syntax::{LineKind, Seen, parse_inline};
use serde::de::{self, IntoDeserializer, Visitor, value::BorrowedStrDeserializer};

use super::{
  access::{PendingVal, StreamEnumDe, StreamMapDe, StreamSeqDe},
  scalar::ScalarDe,
  stream::StreamState,
  val::ValDe,
};
use crate::error::{
  ERR_BYTES, ERR_DICT, ERR_ENUM, ERR_ENUM_FORM, ERR_EXTRA_ELEM, ERR_LIST, ERR_STR, Error, Result,
};

/// Streaming deserializer pointing at the block node for the current `depth`
pub(super) struct NodeDe<'s, 'de> {
  pub(super) st: &'s mut StreamState<'de>,
  pub(super) depth: u32,
}

impl<'s, 'de> NodeDe<'s, 'de> {
  /// When the target expects a scalar, require the current node to be `LineKind::Str`
  fn take_scalar(self) -> Result<Cow<'de, str>> {
    let Some(tok) = self.st.lex.peek()? else {
      return Ok(Cow::Borrowed(""));
    };
    if tok.depth < self.depth {
      return Ok(Cow::Borrowed(""));
    }
    if tok.depth > self.depth {
      self.st.check_depth(self.depth)?;
    }
    match tok.kind {
      LineKind::Str(_) => Ok(self.st.lex.read_str_block(self.depth)?),
      _ => Err(Error::msg(ERR_STR)),
    }
  }
}

macro_rules! node_numeric {
  ($($de:ident),* $(,)?) => {
    $(
      fn $de<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        ScalarDe(self.take_scalar()?).$de(visitor)
      }
    )*
  };
}

impl<'s, 'de> de::Deserializer<'de> for NodeDe<'s, 'de> {
  type Error = Error;

  fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
    let Some(tok) = self.st.lex.peek()? else {
      return visitor.visit_borrowed_str("");
    };
    if tok.depth < self.depth {
      return visitor.visit_borrowed_str("");
    }
    if tok.depth > self.depth {
      self.st.check_depth(self.depth)?;
    }
    match tok.kind {
      LineKind::Str(_) => {
        ScalarDe(self.st.lex.read_str_block(self.depth)?).deserialize_any(visitor)
      }
      LineKind::List(_) | LineKind::ListDict { .. } => self.deserialize_seq(visitor),
      LineKind::Dict { .. } | LineKind::Key(_) => self.deserialize_map(visitor),
      LineKind::InlineList(raw) | LineKind::InlineDict(raw) => {
        let _ = self.st.lex.next_tok()?;
        let v = parse_inline(raw, tok.line_no)?;
        ValDe { value: &v }.deserialize_any(visitor)
      }
    }
  }

  fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
    ScalarDe(self.take_scalar()?).deserialize_bool(visitor)
  }

  fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
    ScalarDe(self.take_scalar()?).deserialize_char(visitor)
  }

  fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
    ScalarDe(self.take_scalar()?).deserialize_str(visitor)
  }

  fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
    ScalarDe(self.take_scalar()?).deserialize_string(visitor)
  }

  fn deserialize_bytes<V: Visitor<'de>>(self, _: V) -> Result<V::Value> {
    Err(Error::msg(ERR_BYTES))
  }

  fn deserialize_byte_buf<V: Visitor<'de>>(self, _: V) -> Result<V::Value> {
    Err(Error::msg(ERR_BYTES))
  }

  fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
    let Some(tok) = self.st.lex.peek()? else {
      return visitor.visit_none();
    };
    if tok.depth < self.depth {
      return visitor.visit_none();
    }
    if tok.depth > self.depth {
      self.st.check_depth(self.depth)?;
    }
    if let LineKind::Str(first) = tok.kind
      && first.is_empty()
    {
      let s = self.st.lex.read_str_block(self.depth)?;
      if s.is_empty() {
        return visitor.visit_none();
      }
      return visitor.visit_some(ScalarDe(s));
    }
    visitor.visit_some(self)
  }

  fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
    ScalarDe(self.take_scalar()?).deserialize_unit(visitor)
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

  fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
    let Some(tok) = self.st.lex.peek()? else {
      return Err(Error::msg(ERR_LIST));
    };
    if tok.depth != self.depth {
      self.st.check_depth(self.depth)?;
      return Err(Error::msg(ERR_LIST));
    }
    match tok.kind {
      LineKind::List(_) | LineKind::ListDict { .. } => {
        let mut seq = StreamSeqDe {
          st: self.st,
          depth: self.depth,
        };
        let v = visitor.visit_seq(&mut seq)?;
        // If the caller stops early (e.g. a fixed-length tuple reads fewer items), validate the remaining siblings or dangling deeper indentation
        if let Some(rem) = seq.st.lex.peek()? {
          if rem.depth > self.depth {
            seq.st.check_depth(self.depth)?;
          }
          if rem.depth == self.depth {
            return Err(Error::msg(ERR_EXTRA_ELEM));
          }
        }
        Ok(v)
      }
      LineKind::InlineList(raw) => {
        let _ = self.st.lex.next_tok()?;
        let v = parse_inline(raw, tok.line_no)?;
        ValDe { value: &v }.deserialize_seq(visitor)
      }
      _ => Err(Error::msg(ERR_LIST)),
    }
  }

  fn deserialize_tuple<V: Visitor<'de>>(self, _: usize, visitor: V) -> Result<V::Value> {
    self.deserialize_seq(visitor)
  }

  fn deserialize_tuple_struct<V: Visitor<'de>>(
    self,
    _: &'static str,
    _: usize,
    visitor: V,
  ) -> Result<V::Value> {
    self.deserialize_seq(visitor)
  }

  fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
    let Some(tok) = self.st.lex.peek()? else {
      return Err(Error::msg(ERR_DICT));
    };
    if tok.depth != self.depth {
      self.st.check_depth(self.depth)?;
      return Err(Error::msg(ERR_DICT));
    }
    match tok.kind {
      LineKind::Dict { .. } | LineKind::Key(_) => {
        let mut seen = Seen::new();
        let res = visitor.visit_map(StreamMapDe {
          st: self.st,
          depth: self.depth,
          seen: &mut seen,
          pending: PendingVal::None,
        });
        self.st.seen_pool.recycle(seen);
        res
      }
      LineKind::InlineDict(raw) => {
        let _ = self.st.lex.next_tok()?;
        let v = parse_inline(raw, tok.line_no)?;
        ValDe { value: &v }.deserialize_map(visitor)
      }
      _ => Err(Error::msg(ERR_DICT)),
    }
  }

  fn deserialize_struct<V: Visitor<'de>>(
    self,
    _: &'static str,
    _: &'static [&'static str],
    visitor: V,
  ) -> Result<V::Value> {
    self.deserialize_map(visitor)
  }

  fn deserialize_enum<V: Visitor<'de>>(
    self,
    _: &'static str,
    _: &'static [&'static str],
    visitor: V,
  ) -> Result<V::Value> {
    let Some(tok) = self.st.lex.peek()? else {
      return Err(Error::msg(ERR_ENUM_FORM));
    };
    if tok.depth != self.depth {
      self.st.check_depth(self.depth)?;
      return Err(Error::msg(ERR_ENUM_FORM));
    }
    match tok.kind {
      LineKind::Str(_) => {
        let s = self.st.lex.read_str_block(self.depth)?;
        match &s {
          Cow::Borrowed(b) => visitor.visit_enum(BorrowedStrDeserializer::new(b)),
          Cow::Owned(o) => visitor.visit_enum(o.as_str().into_deserializer()),
        }
      }
      LineKind::Dict { key, val } => {
        let _ = self.st.lex.next_tok()?;
        let v = visitor.visit_enum(StreamEnumDe {
          st: self.st,
          parent_depth: self.depth,
          variant: Cow::Borrowed(key),
          inline_val: if val.is_empty() { None } else { Some(val) },
          require_indented: false,
          line_no: tok.line_no,
        })?;
        // Single-key dictionary constraint: no second dictionary item at the same indentation, and no dangling deeper indentation
        if let Some(extra) = self.st.lex.peek()? {
          if extra.depth > self.depth {
            self.st.check_depth(self.depth)?;
          }
          if extra.depth == self.depth {
            return Err(Error::msg(ERR_ENUM));
          }
        }
        Ok(v)
      }
      LineKind::Key(_) => {
        let (variant, line_no) = self.st.lex.read_key_block(self.depth)?;
        let v = visitor.visit_enum(StreamEnumDe {
          st: self.st,
          parent_depth: self.depth,
          variant,
          inline_val: None,
          require_indented: true,
          line_no,
        })?;
        if let Some(extra) = self.st.lex.peek()? {
          if extra.depth > self.depth {
            self.st.check_depth(self.depth)?;
          }
          if extra.depth == self.depth {
            return Err(Error::msg(ERR_ENUM));
          }
        }
        Ok(v)
      }
      LineKind::InlineDict(raw) => {
        let _ = self.st.lex.next_tok()?;
        let v = parse_inline(raw, tok.line_no)?;
        ValDe { value: &v }.deserialize_enum("", &[], visitor)
      }
      _ => Err(Error::msg(ERR_ENUM_FORM)),
    }
  }

  fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
    ScalarDe(self.take_scalar()?).deserialize_identifier(visitor)
  }

  fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
    self.st.skip_value(self.depth)?;
    visitor.visit_unit()
  }

  node_numeric! {
    deserialize_i8,
    deserialize_i16,
    deserialize_i32,
    deserialize_i64,
    deserialize_i128,
    deserialize_u8,
    deserialize_u16,
    deserialize_u32,
    deserialize_u64,
    deserialize_u128,
    deserialize_f32,
    deserialize_f64,
  }
}
