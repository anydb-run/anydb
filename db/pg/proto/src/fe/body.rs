//! `Parse` and `Bind` frame bodies and zero-copy decoders.

use core::mem::{ManuallyDrop, take};

use anydb_base::Oid;
use smallvec::SmallVec;

use crate::{
  buf::{Reader, check_param_count, nullable_len, write},
  error::{ProtoError, Result},
  oid::FormatCode,
};

/// Inline capacity of the parameter OID list.
const PARAM_OID_INLINE: usize = 8;
/// Inline capacity of the parameter value list.
const PARAM_VALUE_INLINE: usize = 8;
/// Inline capacity of a format code list.
const FORMAT_INLINE: usize = 2;

/// Parameter values of one `Bind` message; `None` is SQL NULL.
pub type BindValueList<'a> = SmallVec<[Option<&'a [u8]>; PARAM_VALUE_INLINE]>;

/// `Parse` message.
///
/// `param_oid_li` stores up to eight OIDs inline, so the usual
/// statement carries no heap allocation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParseMessage<'a> {
  /// Prepared statement name, empty for the unnamed statement.
  pub statement: &'a str,
  /// SQL text.
  pub query: &'a str,
  /// Parameter type OIDs; zero means infer from the query.
  pub param_oid_li: SmallVec<[Oid; PARAM_OID_INLINE]>,
}

/// `Bind` message.
///
/// Every list keeps a typical query inline: the format lists hold two entries
/// and the parameter list eight entries without touching the allocator.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BindMessage<'a> {
  /// Portal name, empty for the unnamed portal.
  pub portal: &'a str,
  /// Prepared statement name.
  pub statement: &'a str,
  /// Formats for parameters; empty means all text.
  pub param_format_li: SmallVec<[FormatCode; FORMAT_INLINE]>,
  /// Parameter values; `None` is SQL NULL.
  pub param_li: BindValueList<'a>,
  /// Formats for result columns; empty means all text.
  pub result_format_li: SmallVec<[FormatCode; FORMAT_INLINE]>,
}

/// Parsed `Parse` payload, kept compact for the empty parameter list.
///
/// The inline OID list would make the variant dominate every decoded frame, so
/// a frame without parameters stores only the two names. The empty form also
/// keeps steady-state decoding allocation-free.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseBody<'a> {
  /// No parameter OIDs.
  Empty {
    /// Prepared statement name.
    statement: &'a str,
    /// SQL text.
    query: &'a str,
  },
  /// One or more parameter OIDs.
  Full(Box<ParseMessage<'a>>),
}

impl<'a> ParseBody<'a> {
  /// Prepared statement name.
  #[must_use]
  pub const fn statement(&self) -> &'a str {
    match self {
      Self::Empty { statement, .. } => statement,
      Self::Full(msg) => msg.statement,
    }
  }

  /// SQL text.
  #[must_use]
  pub const fn query(&self) -> &'a str {
    match self {
      Self::Empty { query, .. } => query,
      Self::Full(msg) => msg.query,
    }
  }

  /// Parameter OIDs.
  #[must_use]
  pub fn param_oid_li(&self) -> &[Oid] {
    match self {
      Self::Empty { .. } => &[],
      Self::Full(msg) => &msg.param_oid_li,
    }
  }

  pub(super) fn decode(r: &mut Reader<'a>) -> Result<Self> {
    let statement = r.cstr()?;
    let query = r.cstr()?;
    let count = check_param_count(r.u16()?, "parameter count")?;
    if count == 0 {
      r.finish()?;
      return Ok(Self::Empty { statement, query });
    }
    let mut msg = Box::new(ParseMessage {
      statement,
      query,
      param_oid_li: SmallVec::with_capacity(count.min(r.remaining() / 4)),
    });
    for _ in 0..count {
      msg.param_oid_li.push(Oid::new(r.u32()?));
    }
    r.finish()?;
    Ok(Self::Full(msg))
  }

  /// Encodes the frame body.
  pub(super) fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    match self {
      Self::Empty { statement, query } => {
        let pos = write::begin(out, Some(b'P'));
        write::cstr(out, statement)?;
        write::cstr(out, query)?;
        write::u16(out, 0);
        write::end(out, pos)
      }
      Self::Full(msg) => msg.encode(out),
    }
  }
}

impl<'a> From<ParseMessage<'a>> for ParseBody<'a> {
  fn from(msg: ParseMessage<'a>) -> Self {
    if msg.param_oid_li.is_empty() {
      Self::Empty {
        statement: msg.statement,
        query: msg.query,
      }
    } else {
      Self::Full(Box::new(msg))
    }
  }
}

/// Parsed `Bind` payload, kept compact for the empty list form.
///
/// A bind without formats or parameters stores only the two names; the full
/// message is boxed otherwise. The common prepared-statement path therefore
/// decodes without touching the allocator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BindBody<'a> {
  /// No formats and no parameters.
  Empty {
    /// Portal name.
    portal: &'a str,
    /// Prepared statement name.
    statement: &'a str,
  },
  /// At least one format or parameter.
  Full(Box<BindMessage<'a>>),
}

/// Borrowed fields of one decoded `Bind` message.
pub struct BindParts<'s, 'a> {
  /// Portal name.
  pub portal: &'a str,
  /// Prepared statement name.
  pub statement: &'a str,
  /// Parameter formats.
  pub param_format_li: &'s [FormatCode],
  /// Parameter values; `None` is SQL NULL.
  pub param_li: &'s [Option<&'a [u8]>],
  /// Result formats.
  pub result_format_li: &'s [FormatCode],
}

impl<'a> BindBody<'a> {
  /// Borrows the portal, statement, formats, values and result formats.
  #[must_use]
  pub fn parts(&self) -> BindParts<'_, 'a> {
    match self {
      Self::Empty { portal, statement } => BindParts {
        portal,
        statement,
        param_format_li: &[],
        param_li: &[],
        result_format_li: &[],
      },
      Self::Full(msg) => BindParts {
        portal: msg.portal,
        statement: msg.statement,
        param_format_li: &msg.param_format_li,
        param_li: &msg.param_li,
        result_format_li: &msg.result_format_li,
      },
    }
  }

  pub(super) fn decode(r: &mut Reader<'a>) -> Result<Self> {
    let portal = r.cstr()?;
    let statement = r.cstr()?;
    let param_fmt_cnt = check_param_count(r.u16()?, "format count")?;
    let param_cnt = if param_fmt_cnt == 0 {
      Some(check_param_count(r.u16()?, "parameter count")?)
    } else {
      None
    };
    let res_fmt_cnt = if param_cnt == Some(0) {
      Some(check_param_count(r.u16()?, "format count")?)
    } else {
      None
    };
    if res_fmt_cnt == Some(0) {
      r.finish()?;
      return Ok(Self::Empty { portal, statement });
    }
    let mut msg = Box::new(BindMessage {
      portal,
      statement,
      ..BindMessage::default()
    });
    if param_fmt_cnt != 0 {
      read_format_li_into(r, param_fmt_cnt, &mut msg.param_format_li)?;
    }
    match param_cnt {
      Some(0) => {}
      Some(cnt) => read_param_li_into(r, cnt, &mut msg.param_li)?,
      None => {
        let cnt = check_param_count(r.u16()?, "parameter count")?;
        read_param_li_into(r, cnt, &mut msg.param_li)?;
      }
    }
    match res_fmt_cnt {
      Some(cnt) => read_format_li_into(r, cnt, &mut msg.result_format_li)?,
      None => decode_format_li_into(r, &mut msg.result_format_li)?,
    }
    r.finish()?;
    Ok(Self::Full(msg))
  }

  /// Encodes the frame body.
  pub(super) fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    match self {
      Self::Empty { portal, statement } => {
        let pos = write::begin(out, Some(b'B'));
        write::cstr(out, portal)?;
        write::cstr(out, statement)?;
        write::u16(out, 0);
        write::u16(out, 0);
        write::u16(out, 0);
        write::end(out, pos)
      }
      Self::Full(msg) => msg.encode(out),
    }
  }
}

impl<'a> From<BindMessage<'a>> for BindBody<'a> {
  fn from(msg: BindMessage<'a>) -> Self {
    if msg.param_format_li.is_empty() && msg.param_li.is_empty() && msg.result_format_li.is_empty()
    {
      Self::Empty {
        portal: msg.portal,
        statement: msg.statement,
      }
    } else {
      Self::Full(Box::new(msg))
    }
  }
}

/// Decodes a `Parse` frame body directly into `dst`, reusing its inline or heap
/// `SmallVec` capacity without boxing [`ParseBody::Full`].
pub fn decode_parse_into<'a>(dst: &mut ParseMessage<'a>, body: &'a [u8]) -> Result<()> {
  let mut r = Reader::new(body);
  ParseMessage::decode_into_reader(dst, &mut r)
}

/// Decodes a `Bind` frame body directly into `dst`, reusing its inline or heap
/// `SmallVec` capacities without boxing [`BindBody::Full`].
pub fn decode_bind_into<'a>(dst: &mut BindMessage<'a>, body: &'a [u8]) -> Result<()> {
  let mut r = Reader::new(body);
  BindMessage::decode_into_reader(dst, &mut r)
}

impl<'a> ParseMessage<'a> {
  fn decode_into_reader(dst: &mut Self, r: &mut Reader<'a>) -> Result<()> {
    let statement = r.cstr()?;
    let query = r.cstr()?;
    let count = check_param_count(r.u16()?, "parameter count")?;
    // Each OID needs four bytes, so cap the reservation by the body remainder.
    dst.param_oid_li.clear();
    dst.param_oid_li.reserve(count.min(r.remaining() / 4));
    for _ in 0..count {
      dst.param_oid_li.push(Oid::new(r.u32()?));
    }
    r.finish()?;
    dst.statement = statement;
    dst.query = query;
    Ok(())
  }

  fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    let pos = write::begin(out, Some(b'P'));
    write::cstr(out, self.statement)?;
    write::cstr(out, self.query)?;
    write::u16(out, write::count_u16(self.param_oid_li.len())?);
    for oid in &self.param_oid_li {
      write::u32(out, oid.get());
    }
    write::end(out, pos)
  }
}

impl<'a> BindMessage<'a> {
  fn decode_into_reader(dst: &mut Self, r: &mut Reader<'a>) -> Result<()> {
    let portal = r.cstr()?;
    let statement = r.cstr()?;
    decode_format_li_into(r, &mut dst.param_format_li)?;
    let count = check_param_count(r.u16()?, "parameter count")?;
    read_param_li_into(r, count, &mut dst.param_li)?;
    decode_format_li_into(r, &mut dst.result_format_li)?;
    r.finish()?;
    dst.portal = portal;
    dst.statement = statement;
    Ok(())
  }

  fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    let pos = write::begin(out, Some(b'B'));
    write::cstr(out, self.portal)?;
    write::cstr(out, self.statement)?;
    encode_format_li(out, &self.param_format_li)?;
    write::u16(out, write::count_u16(self.param_li.len())?);
    for value in &self.param_li {
      match value {
        Some(raw) => {
          write::i32(
            out,
            i32::try_from(raw.len()).map_err(|_| ProtoError::TooLarge)?,
          );
          out.extend_from_slice(raw);
        }
        None => write::i32(out, -1),
      }
    }
    encode_format_li(out, &self.result_format_li)?;
    write::end(out, pos)
  }
}

fn read_param_li_into<'a>(
  r: &mut Reader<'a>,
  count: usize,
  param_li: &mut BindValueList<'a>,
) -> Result<()> {
  // Each value starts with a four byte length field.
  param_li.clear();
  param_li.reserve(count.min(r.remaining() / 4));
  for _ in 0..count {
    let value = match nullable_len(r.i32()?, "parameter length")? {
      Some(len) => Some(r.take(len)?),
      None => None,
    };
    param_li.push(value);
  }
  Ok(())
}

/// Clears `sv` and preserves its spilled heap buffer across lifetimes with a capacity bound.
#[inline]
pub fn recycle_bind_value_list<'src, 'dst>(
  sv: &mut BindValueList<'src>,
  max_cap: usize,
  trim_cap: usize,
) -> BindValueList<'dst> {
  sv.clear();
  if !sv.spilled() {
    return BindValueList::default();
  }
  let mut vec = take(sv).into_vec();
  if vec.capacity() > max_cap {
    vec.shrink_to(trim_cap);
  }
  let mut vec = ManuallyDrop::new(vec);
  let ptr = vec.as_mut_ptr().cast::<Option<&'dst [u8]>>();
  let cap = vec.capacity();
  // SAFETY: `sv.clear()` removed every element (`len == 0`) so no `'src` borrows remain,
  // and `Option<&'src [u8]>` and `Option<&'dst [u8]>` have identical size and alignment.
  let reused = unsafe { Vec::from_raw_parts(ptr, 0, cap) };
  BindValueList::from_vec(reused)
}

fn read_format_li_into(
  r: &mut Reader<'_>,
  count: usize,
  format_li: &mut SmallVec<[FormatCode; FORMAT_INLINE]>,
) -> Result<()> {
  format_li.clear();
  format_li.reserve(count.min(r.remaining() / 2));
  for _ in 0..count {
    let code = r.i16()?;
    format_li.push(FormatCode::from_i16(code).ok_or(ProtoError::BadValue("format code"))?);
  }
  Ok(())
}

/// Clears `sv` and preserves its spilled heap buffer across lifetimes with a capacity bound.
#[inline]
pub fn recycle_bind_value_list<'src, 'dst>(
  sv: &mut BindValueList<'src>,
  max_cap: usize,
  trim_cap: usize,
) -> BindValueList<'dst> {
  sv.clear();
  if !sv.spilled() {
    return BindValueList::default();
  }
  let mut vec = take(sv).into_vec();
  if vec.capacity() > max_cap {
    vec.shrink_to(trim_cap);
  }
  let mut vec = ManuallyDrop::new(vec);
  let ptr = vec.as_mut_ptr().cast::<Option<&'dst [u8]>>();
  let cap = vec.capacity();
  // SAFETY: `sv.clear()` removed every element (`len == 0`) so no `'src` borrows remain,
  // and `Option<&'src [u8]>` and `Option<&'dst [u8]>` have identical size and alignment.
  let reused = unsafe { Vec::from_raw_parts(ptr, 0, cap) };
  BindValueList::from_vec(reused)
}

fn decode_format_li_into(
  r: &mut Reader<'_>,
  format_li: &mut SmallVec<[FormatCode; FORMAT_INLINE]>,
) -> Result<()> {
  let count = check_param_count(r.u16()?, "format count")?;
  read_format_li_into(r, count, format_li)
}

fn encode_format_li(out: &mut Vec<u8>, format_li: &[FormatCode]) -> Result<()> {
  write::u16(out, write::count_u16(format_li.len())?);
  for format in format_li {
    write::i16(out, format.as_i16());
  }
  Ok(())
}

/// Clears `sv` and preserves its spilled heap buffer across lifetimes with a capacity bound.
#[inline]
pub fn recycle_bind_value_list<'src, 'dst>(
  sv: &mut BindValueList<'src>,
  max_cap: usize,
  trim_cap: usize,
) -> BindValueList<'dst> {
  sv.clear();
  if !sv.spilled() {
    return BindValueList::default();
  }
  let mut vec = take(sv).into_vec();
  if vec.capacity() > max_cap {
    vec.shrink_to(trim_cap);
  }
  let mut vec = ManuallyDrop::new(vec);
  let ptr = vec.as_mut_ptr().cast::<Option<&'dst [u8]>>();
  let cap = vec.capacity();
  // SAFETY: `sv.clear()` removed every element (`len == 0`) so no `'src` borrows remain,
  // and `Option<&'src [u8]>` and `Option<&'dst [u8]>` have identical size and alignment.
  let reused = unsafe { Vec::from_raw_parts(ptr, 0, cap) };
  BindValueList::from_vec(reused)
}
