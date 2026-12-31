//! Container serialization state: `SerializeSeq` / `SerializeMap` implementations for lists / dictionaries / tuples and struct variants.

use nt_syntax::push_indent;
use serde::{
  Serialize,
  ser::{
    SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant, SerializeTuple,
    SerializeTupleStruct, SerializeTupleVariant,
  },
};

use super::{Ctx, StreamSer, key::KeyWriter, write_dict_key};
use crate::error::{ERR_MISSING_KEY, Error, Result};

pub(super) struct StreamSeq<'a> {
  pub(super) out: &'a mut String,
  pub(super) depth: usize,
  pub(super) count: usize,
}

impl SerializeSeq for StreamSeq<'_> {
  type Ok = ();
  type Error = Error;

  #[inline]
  fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
    self.count += 1;
    push_indent(self.out, self.depth);
    self.out.push('-');
    value.serialize(StreamSer {
      out: self.out,
      depth: self.depth,
      ctx: Ctx::AfterDash,
    })
  }

  #[inline]
  fn end(self) -> Result<()> {
    if self.count == 0 {
      push_indent(self.out, self.depth);
      self.out.push_str("[]\n");
    }
    Ok(())
  }
}

impl SerializeTuple for StreamSeq<'_> {
  type Ok = ();
  type Error = Error;

  fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
    SerializeSeq::serialize_element(self, value)
  }

  fn end(self) -> Result<()> {
    SerializeSeq::end(self)
  }
}

impl SerializeTupleStruct for StreamSeq<'_> {
  type Ok = ();
  type Error = Error;

  fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
    SerializeSeq::serialize_element(self, value)
  }

  fn end(self) -> Result<()> {
    SerializeSeq::end(self)
  }
}

pub(super) struct StreamTupleVariant<'a> {
  pub(super) seq: StreamSeq<'a>,
}

impl SerializeTupleVariant for StreamTupleVariant<'_> {
  type Ok = ();
  type Error = Error;

  fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
    SerializeSeq::serialize_element(&mut self.seq, value)
  }

  fn end(self) -> Result<()> {
    SerializeSeq::end(self.seq)
  }
}

pub(super) struct StreamMap<'a> {
  pub(super) out: &'a mut String,
  pub(super) depth: usize,
  pub(super) count: usize,
  pub(super) val_target: Option<(usize, Ctx)>,
}

impl SerializeMap for StreamMap<'_> {
  type Ok = ();
  type Error = Error;

  #[inline]
  fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<()> {
    self.count += 1;
    let target = key.serialize(KeyWriter {
      out: self.out,
      depth: self.depth,
    })?;
    self.val_target = Some(target);
    Ok(())
  }

  #[inline]
  fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
    let (vd, vctx) = self
      .val_target
      .take()
      .ok_or_else(|| Error::msg(ERR_MISSING_KEY))?;
    value.serialize(StreamSer {
      out: self.out,
      depth: vd,
      ctx: vctx,
    })
  }

  #[inline]
  fn end(self) -> Result<()> {
    if self.count == 0 {
      push_indent(self.out, self.depth);
      self.out.push_str("{}\n");
    }
    Ok(())
  }
}

impl SerializeStruct for StreamMap<'_> {
  type Ok = ();
  type Error = Error;

  #[inline]
  fn serialize_field<T: Serialize + ?Sized>(&mut self, key: &'static str, value: &T) -> Result<()> {
    self.count += 1;
    let (vd, vctx) = write_dict_key(self.out, self.depth, key);
    value.serialize(StreamSer {
      out: self.out,
      depth: vd,
      ctx: vctx,
    })
  }

  #[inline]
  fn end(self) -> Result<()> {
    SerializeMap::end(self)
  }
}

pub(super) struct StreamStructVariant<'a> {
  pub(super) map: StreamMap<'a>,
}

impl SerializeStructVariant for StreamStructVariant<'_> {
  type Ok = ();
  type Error = Error;

  fn serialize_field<T: Serialize + ?Sized>(&mut self, key: &'static str, value: &T) -> Result<()> {
    SerializeStruct::serialize_field(&mut self.map, key, value)
  }

  fn end(self) -> Result<()> {
    SerializeStruct::end(self.map)
  }
}
