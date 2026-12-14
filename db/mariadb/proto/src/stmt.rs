//! `COM_STMT_EXECUTE` body with the NULL bitmap and binary parameters.

use core::mem::size_of;

use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, transmute};

use crate::{
  buf::{Reader, write_u32_le},
  command::COM_STMT_EXECUTE,
  error::{Error, Result},
  type_code::{PARAM_UNSIGNED, param_is_unsigned},
  value::{BinaryValue, param_type, param_unsigned},
};

/// Fixed little-endian head of a `COM_STMT_EXECUTE` body.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct StmtExecuteHeadWire {
  stmt_id: [u8; 4],
  cursor_flag: u8,
  iteration_count: [u8; 4],
}

const _: () = assert!(size_of::<StmtExecuteHeadWire>() == 9);

/// Cursor type that returns the whole result set immediately.
pub const CURSOR_TYPE_NO_CURSOR: u8 = 0;
/// Read-only server side cursor.
pub const CURSOR_TYPE_READ_ONLY: u8 = 1;
/// Cursor that locks rows for update.
pub const CURSOR_TYPE_FOR_UPDATE: u8 = 2;
/// Scrollable cursor.
pub const CURSOR_TYPE_SCROLLABLE: u8 = 4;

/// Decoded `COM_STMT_EXECUTE` body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StmtExecute<'a> {
  /// Prepared statement id.
  pub stmt_id: u32,
  /// Cursor flag.
  pub cursor_flag: u8,
  /// Number of times to execute the statement.
  pub iteration_count: u32,
  /// Parameter count the server bound at prepare time.
  pub param_count: u16,
  /// NULL bitmap, one bit per parameter.
  pub null_bitmap: &'a [u8],
  /// Wire type entries, empty when the client reused earlier types.
  pub param_type: &'a [u8],
  /// Whether `param_type` came with this execution.
  pub new_params_bound: bool,
  /// Raw parameter value bytes.
  pub param_body: &'a [u8],
}

impl<'a> StmtExecute<'a> {
  /// Decodes the body with the parameter count known to the server.
  ///
  /// # Errors
  ///
  /// Returns an error for a truncated header, bitmap or type list.
  pub fn decode(body: &'a [u8], param_count: u16) -> Result<Self> {
    let (head, after_head) =
      StmtExecuteHeadWire::ref_from_prefix(body).map_err(|_| Error::Eof {
        need: size_of::<StmtExecuteHeadWire>(),
        got: body.len(),
      })?;
    let stmt_id = u32::from_le_bytes(head.stmt_id);
    let cursor_flag = head.cursor_flag;
    let iteration_count = u32::from_le_bytes(head.iteration_count);
    let mut r = Reader::new(after_head);
    if param_count == 0 {
      r.finish()?;
      return Ok(Self {
        stmt_id,
        cursor_flag,
        iteration_count,
        param_count,
        null_bitmap: &[],
        param_type: &[],
        new_params_bound: false,
        param_body: &[],
      });
    }
    let bitmap_len = usize::from(param_count).div_ceil(8);
    let null_bitmap = r.take(bitmap_len)?;
    let new_params_bound = r.u8()? != 0;
    let param_type = if new_params_bound {
      r.take(usize::from(param_count) * 2)?
    } else {
      &[]
    };
    Ok(Self {
      stmt_id,
      cursor_flag,
      iteration_count,
      param_count,
      null_bitmap,
      param_type,
      new_params_bound,
      param_body: r.rest(),
    })
  }

  /// Iterates over the parameters using `type_li`.
  ///
  /// Pass [`Self::param_type`] when [`Self::new_params_bound`] is set, or the
  /// type list retained from the previous execution otherwise.
  ///
  /// # Errors
  ///
  /// Returns an error when `type_li` does not hold two bytes per parameter.
  pub fn param_iter<'b>(&'b self, type_li: &'b [u8]) -> Result<StmtParamIter<'b>>
  where
    'a: 'b,
  {
    if type_li.len() != usize::from(self.param_count) * 2 {
      return Err(Error::BadValue("prepared statement type list"));
    }
    Ok(StmtParamIter {
      r: Reader::new(self.param_body),
      type_li,
      bitmap: self.null_bitmap,
      index: 0,
      count: usize::from(self.param_count),
    })
  }

  /// Encodes the body, copying the raw parameter bytes unchanged.
  ///
  /// # Errors
  ///
  /// Returns an error when the stored bitmap or type list does not match the
  /// parameter count.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    let head: [u8; size_of::<StmtExecuteHeadWire>()] = transmute!(StmtExecuteHeadWire {
      stmt_id: self.stmt_id.to_le_bytes(),
      cursor_flag: self.cursor_flag,
      iteration_count: self.iteration_count.to_le_bytes(),
    });
    out.extend_from_slice(&head);
    if self.param_count == 0 {
      return Ok(());
    }
    let bitmap_len = usize::from(self.param_count).div_ceil(8);
    if self.null_bitmap.len() != bitmap_len {
      return Err(Error::BadValue("prepared statement NULL bitmap"));
    }
    out.extend_from_slice(self.null_bitmap);
    out.push(u8::from(self.new_params_bound));
    if self.new_params_bound {
      if self.param_type.len() != usize::from(self.param_count) * 2 {
        return Err(Error::BadValue("prepared statement type list"));
      }
      out.extend_from_slice(self.param_type);
    }
    out.extend_from_slice(self.param_body);
    Ok(())
  }
}

/// Iterator over decoded `COM_STMT_EXECUTE` parameters.
#[derive(Debug, Clone)]
pub struct StmtParamIter<'a> {
  r: Reader<'a>,
  type_li: &'a [u8],
  bitmap: &'a [u8],
  index: usize,
  count: usize,
}

impl<'a> Iterator for StmtParamIter<'a> {
  type Item = Result<BinaryValue<'a>>;

  fn next(&mut self) -> Option<Self::Item> {
    if self.index >= self.count {
      return None;
    }
    let index = self.index;
    self.index += 1;
    if param_is_null(self.bitmap, index) {
      return Some(Ok(BinaryValue::Null));
    }
    let type_code = match self.type_li.get(index * 2) {
      Some(&code) => code,
      None => return Some(Err(Error::BadValue("prepared statement type list"))),
    };
    let flag = self.type_li.get(index * 2 + 1).copied().unwrap_or(0);
    Some(BinaryValue::decode(
      type_code,
      param_is_unsigned(flag),
      &mut self.r,
    ))
  }

  fn size_hint(&self) -> (usize, Option<usize>) {
    let left = self.count - self.index;
    (left, Some(left))
  }
}

impl ExactSizeIterator for StmtParamIter<'_> {}

/// Encodes a full `COM_STMT_EXECUTE` payload from typed parameters.
///
/// # Errors
///
/// Returns an error for more parameters than the protocol counts or a value
/// that cannot be encoded.
pub fn write_stmt_execute(
  out: &mut Vec<u8>,
  stmt_id: u32,
  cursor_flag: u8,
  iteration_count: u32,
  value_li: &[BinaryValue<'_>],
) -> Result<()> {
  let count = u16::try_from(value_li.len()).map_err(|_| Error::BadValue("parameter count"))?;
  out.push(COM_STMT_EXECUTE);
  write_u32_le(out, stmt_id);
  out.push(cursor_flag);
  write_u32_le(out, iteration_count);
  if count == 0 {
    return Ok(());
  }
  let bitmap_len = usize::from(count).div_ceil(8);
  let bitmap_start = out.len();
  out.resize(bitmap_start + bitmap_len, 0);
  for (index, value) in value_li.iter().enumerate() {
    if matches!(value, BinaryValue::Null)
      && let Some(byte) = out.get_mut(bitmap_start + (index >> 3))
    {
      *byte |= 1 << (index & 7);
    }
  }
  out.push(1);
  for value in value_li {
    out.push(param_type(value));
    let flag = if param_unsigned(value) {
      PARAM_UNSIGNED
    } else {
      0
    };
    out.push(flag);
  }
  for value in value_li {
    match value {
      BinaryValue::Null => {}
      _ => value.encode(param_type(value), param_unsigned(value), out)?,
    }
  }
  Ok(())
}

fn param_is_null(bitmap: &[u8], index: usize) -> bool {
  match bitmap.get(index >> 3) {
    Some(byte) => byte & (1 << (index & 7)) != 0,
    None => false,
  }
}
