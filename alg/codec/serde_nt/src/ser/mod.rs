//! Streaming direct-write NestedText serializer.
//!
//! `to_string` writes a `Serialize` value into a single `String` buffer in one pass:
//! - no intermediate `Value` tree, no scalar `String` allocations;
//! - `itoa` / `zmij` write directly into a stack buffer;
//! - `String` capacity is reserved from the container `len`, greatly reducing `realloc` calls.
//!
//! Container state lives in [`coll`]; the dictionary key writer lives in [`key`].

mod coll;
mod key;
mod val;

use coll::{StreamMap, StreamSeq, StreamStructVariant, StreamTupleVariant};
use itoa::Buffer as ItoaBuffer;
use nt_syntax::{STEP, is_list_dict, push_indent};
use serde::{Serialize, ser};
pub use val::to_value;
use zmij::Buffer as ZmijBuffer;

use crate::{
  dump::{is_inline_key, multiline, write_multiline_key, write_str_block},
  error::{ERR_BYTES, Error, Result},
};

/// Serialize to NestedText text (streaming single-buffer direct write, no intermediate `Value` allocation)
pub fn to_string<T: Serialize + ?Sized>(value: &T) -> Result<String> {
  let mut out = String::new();
  value.serialize(StreamSer {
    out: &mut out,
    depth: 0,
    ctx: Ctx::Root,
  })?;
  Ok(out)
}

/// Layout position of the current scalar / container
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Ctx {
  /// Document root
  Root,
  /// List item `-` has been written (no space or newline yet); awaiting an inline single-line scalar or a newline plus indented child block
  AfterDash,
  /// Dictionary key `key:` has been written (no space or newline yet); awaiting an inline single-line scalar or a newline plus indented child block
  AfterColon,
  /// Multiline key `: k\n` has written its newline; the child value must be written as a block at `depth`
  BlockChild,
}

struct StreamSer<'a> {
  pub(super) out: &'a mut String,
  pub(super) depth: usize,
  pub(super) ctx: Ctx,
}

impl<'a> StreamSer<'a> {
  /// Emit a scalar already known to have no newline, no edge whitespace and to be pure ASCII (numbers, bool)
  #[inline]
  fn emit_clean_scalar(self, s: &str) -> Result<()> {
    match self.ctx {
      Ctx::AfterColon | Ctx::AfterDash => {
        if !s.is_empty() {
          self.out.push(' ');
          self.out.push_str(s);
        }
        self.out.push('\n');
      }
      Ctx::Root | Ctx::BlockChild => {
        push_indent(self.out, self.depth);
        if s.is_empty() {
          self.out.push_str(">\n");
        } else {
          self.out.push_str("> ");
          self.out.push_str(s);
          self.out.push('\n');
        }
      }
    }
    Ok(())
  }

  /// Emit an arbitrary string value (handles empty strings, inline form or `>` multiline blocks automatically)
  fn emit_str(self, s: &str) -> Result<()> {
    match self.ctx {
      Ctx::AfterColon | Ctx::AfterDash => {
        if s.is_empty() {
          self.out.push('\n');
        } else if !multiline(s) && !(matches!(self.ctx, Ctx::AfterDash) && is_list_dict(s)) {
          self.out.push(' ');
          self.out.push_str(s);
          self.out.push('\n');
        } else {
          self.out.push('\n');
          write_str_block(self.out, self.depth + STEP, s);
        }
      }
      Ctx::Root | Ctx::BlockChild => {
        write_str_block(self.out, self.depth, s);
      }
    }
    Ok(())
  }

  /// Close the parent tag line and compute child indentation before entering a child container (list / dictionary)
  #[inline]
  fn enter_container(&mut self) -> usize {
    match self.ctx {
      Ctx::AfterColon | Ctx::AfterDash => {
        self.out.push('\n');
        self.depth + STEP
      }
      Ctx::Root | Ctx::BlockChild => self.depth,
    }
  }
}

/// Write an arbitrary dictionary key to `out`, returning the `(depth, Ctx)` the following value should use
#[inline]
pub(super) fn write_dict_key(out: &mut String, depth: usize, raw_key: &str) -> (usize, Ctx) {
  if is_inline_key(raw_key) {
    push_indent(out, depth);
    out.push_str(raw_key);
    out.push(':');
    (depth, Ctx::AfterColon)
  } else {
    write_multiline_key(out, depth, raw_key);
    (depth + STEP, Ctx::BlockChild)
  }
}

macro_rules! stream_int {
  ($($method:ident => $t:ty),* $(,)?) => {
    $(
      #[inline]
      fn $method(self, v: $t) -> Result<Self::Ok> {
        let mut b = ItoaBuffer::new();
        self.emit_clean_scalar(b.format(v))
      }
    )*
  };
}

impl<'a> ser::Serializer for StreamSer<'a> {
  type Ok = ();
  type Error = Error;
  type SerializeSeq = coll::StreamSeq<'a>;
  type SerializeTuple = coll::StreamSeq<'a>;
  type SerializeTupleStruct = coll::StreamSeq<'a>;
  type SerializeTupleVariant = coll::StreamTupleVariant<'a>;
  type SerializeMap = coll::StreamMap<'a>;
  type SerializeStruct = coll::StreamMap<'a>;
  type SerializeStructVariant = coll::StreamStructVariant<'a>;

  #[inline]
  fn serialize_bool(self, v: bool) -> Result<()> {
    self.emit_clean_scalar(if v { "true" } else { "false" })
  }

  stream_int! {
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

  #[inline]
  fn serialize_f32(self, v: f32) -> Result<()> {
    let mut b = ZmijBuffer::new();
    self.emit_clean_scalar(b.format(v))
  }

  #[inline]
  fn serialize_f64(self, v: f64) -> Result<()> {
    let mut b = ZmijBuffer::new();
    self.emit_clean_scalar(b.format(v))
  }

  #[inline]
  fn serialize_char(self, v: char) -> Result<()> {
    let mut buf = [0u8; 4];
    self.emit_str(v.encode_utf8(&mut buf))
  }

  #[inline]
  fn serialize_str(self, v: &str) -> Result<()> {
    self.emit_str(v)
  }

  fn serialize_bytes(self, _: &[u8]) -> Result<()> {
    Err(Error::msg(ERR_BYTES))
  }

  #[inline]
  fn serialize_none(self) -> Result<()> {
    self.emit_str("")
  }

  #[inline]
  fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<()> {
    value.serialize(self)
  }

  #[inline]
  fn serialize_unit(self) -> Result<()> {
    self.emit_str("")
  }

  #[inline]
  fn serialize_unit_struct(self, _: &'static str) -> Result<()> {
    self.emit_str("")
  }

  #[inline]
  fn serialize_unit_variant(self, _: &'static str, _: u32, variant: &'static str) -> Result<()> {
    self.emit_str(variant)
  }

  #[inline]
  fn serialize_newtype_struct<T: Serialize + ?Sized>(
    self,
    _: &'static str,
    value: &T,
  ) -> Result<()> {
    value.serialize(self)
  }

  fn serialize_newtype_variant<T: Serialize + ?Sized>(
    mut self,
    _: &'static str,
    _: u32,
    variant: &'static str,
    value: &T,
  ) -> Result<()> {
    let d = self.enter_container();
    let (vd, vctx) = write_dict_key(self.out, d, variant);
    value.serialize(StreamSer {
      out: self.out,
      depth: vd,
      ctx: vctx,
    })
  }

  fn serialize_seq(mut self, len: Option<usize>) -> Result<StreamSeq<'a>> {
    let d = self.enter_container();
    if d == 0 {
      let cap = len.map_or(64, |n| if n == 0 { 3 } else { n.saturating_mul(24) });
      self.out.reserve(cap);
    }
    Ok(StreamSeq {
      out: self.out,
      depth: d,
      count: 0,
    })
  }

  fn serialize_tuple(self, len: usize) -> Result<StreamSeq<'a>> {
    self.serialize_seq(Some(len))
  }

  fn serialize_tuple_struct(self, _: &'static str, len: usize) -> Result<StreamSeq<'a>> {
    self.serialize_seq(Some(len))
  }

  fn serialize_tuple_variant(
    mut self,
    _: &'static str,
    _: u32,
    variant: &'static str,
    _: usize,
  ) -> Result<StreamTupleVariant<'a>> {
    let d = self.enter_container();
    let (vd, vctx) = write_dict_key(self.out, d, variant);
    let seq_depth = match vctx {
      Ctx::AfterColon => {
        self.out.push('\n');
        vd + STEP
      }
      _ => vd,
    };
    Ok(StreamTupleVariant {
      seq: StreamSeq {
        out: self.out,
        depth: seq_depth,
        count: 0,
      },
    })
  }

  fn serialize_map(mut self, len: Option<usize>) -> Result<StreamMap<'a>> {
    let d = self.enter_container();
    if d == 0 {
      let cap = len.map_or(128, |n| if n == 0 { 3 } else { n.saturating_mul(96) });
      self.out.reserve(cap);
    }
    Ok(StreamMap {
      out: self.out,
      depth: d,
      count: 0,
      val_target: None,
    })
  }

  fn serialize_struct(self, _: &'static str, len: usize) -> Result<StreamMap<'a>> {
    self.serialize_map(Some(len))
  }

  fn serialize_struct_variant(
    mut self,
    _: &'static str,
    _: u32,
    variant: &'static str,
    _: usize,
  ) -> Result<StreamStructVariant<'a>> {
    let d = self.enter_container();
    let (vd, vctx) = write_dict_key(self.out, d, variant);
    let map_depth = match vctx {
      Ctx::AfterColon => {
        self.out.push('\n');
        vd + STEP
      }
      _ => vd,
    };
    Ok(StreamStructVariant {
      map: StreamMap {
        out: self.out,
        depth: map_depth,
        count: 0,
        val_target: None,
      },
    })
  }
}
