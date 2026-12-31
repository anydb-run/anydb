//! serde container accessors: streaming `SeqAccess` / `MapAccess` / `VariantAccess` for lists / dictionaries / enums.

use core::mem::replace;
use std::borrow::Cow;

use nt_syntax::{
  LineKind, Seen, SyntaxError,
  consts::{EXPECTED_DICT_ITEM, EXPECTED_LIST_ITEM},
};
use serde::{
  Deserializer,
  de::{self, DeserializeSeed, Visitor},
};

use super::{
  node::NodeDe,
  scalar::{KeyDe, ScalarDe},
  stream::{StreamState, key_missing_line, multiline_key_msg},
};
use crate::error::{ERR_DICT, ERR_LIST, ERR_UNIT, Error, Result};

pub(super) struct StreamSeqDe<'s, 'de> {
  pub(super) st: &'s mut StreamState<'de>,
  pub(super) depth: u32,
}

impl<'s, 'de> de::SeqAccess<'de> for StreamSeqDe<'s, 'de> {
  type Error = Error;

  fn next_element_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<Option<T::Value>> {
    let Some(tok) = self.st.lex.peek()? else {
      return Ok(None);
    };
    if tok.depth < self.depth {
      return Ok(None);
    }
    if tok.depth > self.depth {
      self.st.check_depth(self.depth)?;
    }
    match tok.kind {
      LineKind::List(val) => {
        let _ = self.st.lex.next_tok()?;
        if !val.is_empty() {
          self.st.lex.no_indented(self.depth)?;
          return seed.deserialize(ScalarDe(Cow::Borrowed(val))).map(Some);
        }
        let Some(child) = self.st.lex.peek()?.filter(|c| c.depth > self.depth) else {
          return seed.deserialize(ScalarDe(Cow::Borrowed(""))).map(Some);
        };
        self.st.indent.enter(child.line_no)?;
        let res = seed.deserialize(NodeDe {
          st: self.st,
          depth: child.depth,
        });
        self.st.indent.leave();
        res.map(Some)
      }
      LineKind::ListDict { key, val } => {
        let _ = self.st.lex.next_tok()?;
        let depth = self
          .st
          .lex
          .push_inline_dict(self.depth, tok.line_no, key, val)?;
        self.st.indent.enter(tok.line_no)?;
        let res = seed.deserialize(NodeDe { st: self.st, depth });
        self.st.indent.leave();
        res.map(Some)
      }
      _ => Err(SyntaxError::line(tok.line_no, EXPECTED_LIST_ITEM).into()),
    }
  }
}

pub(super) enum PendingVal<'de> {
  None,
  Inline(&'de str),
  EmptyOrBlock { require_child: bool, line_no: u32 },
}

pub(super) struct StreamMapDe<'s, 'm, 'de> {
  pub(super) st: &'s mut StreamState<'de>,
  pub(super) depth: u32,
  pub(super) seen: &'m mut Seen<'de>,
  pub(super) pending: PendingVal<'de>,
}

impl<'s, 'm, 'de> de::MapAccess<'de> for StreamMapDe<'s, 'm, 'de> {
  type Error = Error;

  #[inline]
  fn next_key_seed<K: DeserializeSeed<'de>>(&mut self, seed: K) -> Result<Option<K::Value>> {
    let Some(tok) = self.st.lex.peek()? else {
      return Ok(None);
    };
    if tok.depth < self.depth {
      return Ok(None);
    }
    if tok.depth > self.depth {
      self.st.check_depth(self.depth)?;
    }
    match tok.kind {
      LineKind::Dict { key, val } => {
        let _ = self.st.lex.next_tok()?;
        if !self.seen.insert_borrowed(key, &mut self.st.seen_pool) {
          return Err(SyntaxError::dup_key(tok.line_no, key).into());
        }
        self.pending = if val.is_empty() {
          PendingVal::EmptyOrBlock {
            require_child: false,
            line_no: tok.line_no,
          }
        } else {
          PendingVal::Inline(val)
        };
        seed.deserialize(ScalarDe(Cow::Borrowed(key))).map(Some)
      }
      LineKind::Key(_) => {
        let (key, line_no) = self.st.lex.read_key_block(self.depth)?;
        if self.seen.contains(key.as_ref()) {
          return Err(SyntaxError::dup_key(line_no, key).into());
        }
        self.pending = PendingVal::EmptyOrBlock {
          require_child: true,
          line_no,
        };
        let out = match key {
          Cow::Borrowed(b) => {
            let _ = self.seen.insert_borrowed(b, &mut self.st.seen_pool);
            seed.deserialize(ScalarDe(Cow::Borrowed(b)))?
          }
          Cow::Owned(_) => {
            let out = seed.deserialize(KeyDe(&key))?;
            let _ = self.seen.insert_cow(key, &mut self.st.seen_pool);
            out
          }
        };
        Ok(Some(out))
      }
      _ => Err(SyntaxError::line(tok.line_no, EXPECTED_DICT_ITEM).into()),
    }
  }

  #[inline]
  fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value> {
    match replace(&mut self.pending, PendingVal::None) {
      PendingVal::Inline(val) => {
        self.st.lex.no_indented(self.depth)?;
        seed.deserialize(ScalarDe(Cow::Borrowed(val)))
      }
      PendingVal::EmptyOrBlock {
        require_child,
        line_no,
      } => {
        let peek = self.st.lex.peek()?;
        let at_eof = peek.is_none();
        let Some(child) = peek.filter(|c| c.depth > self.depth) else {
          if require_child {
            return Err(
              SyntaxError::line(
                key_missing_line(&self.st.lex, line_no, at_eof),
                multiline_key_msg(at_eof),
              )
              .into(),
            );
          }
          return seed.deserialize(ScalarDe(Cow::Borrowed("")));
        };
        self.st.indent.enter(child.line_no)?;
        let res = seed.deserialize(NodeDe {
          st: self.st,
          depth: child.depth,
        });
        self.st.indent.leave();
        res
      }
      PendingVal::None => Err(Error::msg("next_value called before next_key")),
    }
  }
}

pub(super) struct StreamEnumDe<'s, 'de> {
  pub(super) st: &'s mut StreamState<'de>,
  pub(super) parent_depth: u32,
  pub(super) variant: Cow<'de, str>,
  pub(super) inline_val: Option<&'de str>,
  pub(super) require_indented: bool,
  pub(super) line_no: u32,
}

impl<'s, 'de> de::EnumAccess<'de> for StreamEnumDe<'s, 'de> {
  type Error = Error;
  type Variant = StreamVariantDe<'s, 'de>;

  fn variant_seed<V: DeserializeSeed<'de>>(self, seed: V) -> Result<(V::Value, Self::Variant)> {
    let v = seed.deserialize(ScalarDe(self.variant))?;
    Ok((
      v,
      StreamVariantDe {
        st: self.st,
        parent_depth: self.parent_depth,
        inline_val: self.inline_val,
        require_indented: self.require_indented,
        line_no: self.line_no,
      },
    ))
  }
}

pub(super) struct StreamVariantDe<'s, 'de> {
  st: &'s mut StreamState<'de>,
  parent_depth: u32,
  inline_val: Option<&'de str>,
  require_indented: bool,
  line_no: u32,
}

impl<'s, 'de> de::VariantAccess<'de> for StreamVariantDe<'s, 'de> {
  type Error = Error;

  fn unit_variant(self) -> Result<()> {
    if self.inline_val.is_some() {
      self.st.lex.no_indented(self.parent_depth)?;
      return Err(Error::msg(ERR_UNIT));
    }
    let peek = self.st.lex.peek()?;
    let at_eof = peek.is_none();
    if let Some(c) = peek.filter(|c| c.depth > self.parent_depth) {
      self.st.indent.enter(c.line_no)?;
      let r: Result<()> = if matches!(c.kind, LineKind::Str(_)) {
        match self.st.lex.read_str_block(c.depth) {
          Ok(s) if s.is_empty() => Ok(()),
          Ok(_) => Err(Error::msg(ERR_UNIT)),
          Err(e) => Err(e.into()),
        }
      } else {
        self.st.skip_value(c.depth).and(Err(Error::msg(ERR_UNIT)))
      };
      self.st.indent.leave();
      r?;
    } else if self.require_indented {
      return Err(
        SyntaxError::line(
          key_missing_line(&self.st.lex, self.line_no, at_eof),
          multiline_key_msg(at_eof),
        )
        .into(),
      );
    }
    Ok(())
  }

  fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value> {
    if let Some(val) = self.inline_val {
      self.st.lex.no_indented(self.parent_depth)?;
      return seed.deserialize(ScalarDe(Cow::Borrowed(val)));
    }
    let peek = self.st.lex.peek()?;
    let at_eof = peek.is_none();
    let Some(child) = peek.filter(|c| c.depth > self.parent_depth) else {
      if self.require_indented {
        return Err(
          SyntaxError::line(
            key_missing_line(&self.st.lex, self.line_no, at_eof),
            multiline_key_msg(at_eof),
          )
          .into(),
        );
      }
      return seed.deserialize(ScalarDe(Cow::Borrowed("")));
    };
    self.st.indent.enter(child.line_no)?;
    let r = seed.deserialize(NodeDe {
      st: self.st,
      depth: child.depth,
    });
    self.st.indent.leave();
    r
  }

  fn tuple_variant<V: Visitor<'de>>(self, _: usize, visitor: V) -> Result<V::Value> {
    if self.inline_val.is_some() {
      return Err(Error::msg(ERR_LIST));
    }
    let Some(child) = self.st.lex.peek()?.filter(|c| c.depth > self.parent_depth) else {
      return Err(Error::msg(ERR_LIST));
    };
    self.st.indent.enter(child.line_no)?;
    let r = NodeDe {
      st: self.st,
      depth: child.depth,
    }
    .deserialize_seq(visitor);
    self.st.indent.leave();
    r
  }

  fn struct_variant<V: Visitor<'de>>(
    self,
    _: &'static [&'static str],
    visitor: V,
  ) -> Result<V::Value> {
    if self.inline_val.is_some() {
      return Err(Error::msg(ERR_DICT));
    }
    let Some(child) = self.st.lex.peek()?.filter(|c| c.depth > self.parent_depth) else {
      return Err(Error::msg(ERR_DICT));
    };
    self.st.indent.enter(child.line_no)?;
    let r = NodeDe {
      st: self.st,
      depth: child.depth,
    }
    .deserialize_map(visitor);
    self.st.indent.leave();
    r
  }
}
