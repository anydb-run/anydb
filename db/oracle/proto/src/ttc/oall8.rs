//! `OALL8` parse, bind, execute and fetch codecs.

use crate::{
  Error, Reader, Result,
  ttc::{Dty, TtcFrame, TtcFunction, TtcMsgKind, TtcRequest, TtcWriter},
};

/// Parse the statement before binding.
pub const OALL8_PARSE: u8 = 0b0000_0001;
/// Execute the statement.
pub const OALL8_EXECUTE: u8 = 0b0000_0010;
/// Fetch a row set.
pub const OALL8_FETCH: u8 = 0b0000_0100;
/// Return `RETURNING INTO` out binds.
pub const OALL8_RETURNING: u8 = 0b0000_1000;

/// Marker that distinguishes a NULL bind value from an empty one.
const NULL_VALUE_LEN: u32 = u32::MAX;

/// One bind variable of an `OALL8` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Oall8Bind<'a> {
  /// Bind name as the client spelled it.
  pub name: &'a [u8],
  /// Oracle data type.
  pub dty: Dty,
  /// Precision byte.
  pub precision: u8,
  /// Scale byte.
  pub scale: u8,
  /// Input value, or `None` for NULL and pure out binds.
  pub value: Option<&'a [u8]>,
  /// Whether the bind carries a `RETURNING INTO` value.
  pub out: bool,
}

impl<'a> Oall8Bind<'a> {
  /// Builds a NULL input bind.
  #[inline]
  #[must_use]
  pub const fn new(name: &'a [u8], dty: Dty) -> Self {
    Self {
      name,
      dty,
      precision: 0,
      scale: 0,
      value: None,
      out: false,
    }
  }

  /// Attaches an input value.
  #[inline]
  #[must_use]
  pub const fn with_value(mut self, value: &'a [u8]) -> Self {
    self.value = Some(value);
    self
  }

  /// Marks the bind as a `RETURNING INTO` out bind.
  #[inline]
  #[must_use]
  pub const fn as_out(mut self) -> Self {
    self.out = true;
    self
  }
}

/// One `OALL8` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Oall8Request<'a> {
  /// Cursor identifier.
  pub cursor_id: u16,
  /// Parse, execute, fetch and returning flags.
  pub flag: u8,
  /// Statement text.
  pub sql: &'a [u8],
  /// Bind variables in wire order.
  pub bind_li: Vec<Oall8Bind<'a>>,
  /// Maximum rows the client accepts in the response.
  pub fetch_count: u32,
}

impl<'a> Oall8Request<'a> {
  /// Builds a request that parses, executes and fetches.
  #[must_use]
  pub const fn new(cursor_id: u16, sql: &'a [u8]) -> Self {
    Self {
      cursor_id,
      flag: OALL8_PARSE | OALL8_EXECUTE | OALL8_FETCH,
      sql,
      bind_li: Vec::new(),
      fetch_count: 0,
    }
  }

  /// Whether this call carries `RETURNING INTO` out binds.
  #[inline]
  #[must_use]
  pub const fn has_returning(&self) -> bool {
    self.flag & OALL8_RETURNING != 0
  }

  /// Appends the `OALL8` frame to `out`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::TtcFrameTooLarge`] when the statement or a bind does not
  /// fit its length prefix, or the TTC framing failure.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    let bind_cnt =
      u16::try_from(self.bind_li.len()).map_err(|_| Error::TtcFrameTooLarge(self.bind_li.len()))?;
    let mut writer = TtcWriter::begin(TtcMsgKind::Function, out);
    writer.put_u8(TtcFunction::Oall8.as_u8());
    writer.put_u16(self.cursor_id);
    writer.put_u8(self.flag);
    writer.put_sized32(self.sql)?;
    writer.put_u16(bind_cnt);
    for bind in &self.bind_li {
      writer.put_sized(bind.name)?;
      writer.put_u8(bind.dty.as_u8());
      writer.put_u8(bind.precision);
      writer.put_u8(bind.scale);
      writer.put_u8(u8::from(bind.out));
      match bind.value {
        Some(value) => writer.put_sized32(value)?,
        None => writer.put_u32(NULL_VALUE_LEN),
      }
    }
    writer.put_u32(self.fetch_count);
    writer.finish()
  }

  /// Decodes one `OALL8` frame.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadFunction`] for a different opcode and the field
  /// truncation, type or trailing-length failures of the individual fields.
  pub fn decode(buf: &'a [u8]) -> Result<(Self, usize)> {
    let (request, consumed) = TtcRequest::decode(buf)?;
    if request.function != TtcFunction::Oall8 {
      return Err(Error::BadFunction(request.function.as_u8()));
    }
    let mut reader = Reader::new(request.body);
    let cursor_id = reader.get_u16()?;
    let flag = reader.get_u8()?;
    let sql = reader.get_sized32()?;
    let bind_cnt = usize::from(reader.get_u16()?);
    if bind_cnt
      .checked_mul(5)
      .is_none_or(|need| need > reader.remaining())
    {
      return Err(Error::NeedBytes {
        need: bind_cnt.saturating_mul(5),
        got: reader.remaining(),
      });
    }
    let mut bind_li = Vec::with_capacity(bind_cnt);
    for _ in 0..bind_cnt {
      let name = reader.get_sized()?;
      let raw_dty = reader.get_u8()?;
      let dty = Dty::from_u8(raw_dty).ok_or(Error::BadDty(raw_dty))?;
      let precision = reader.get_u8()?;
      let scale = reader.get_u8()?;
      let out = match reader.get_u8()? {
        0 => false,
        1 => true,
        _ => return Err(Error::BadTtcLength),
      };
      let raw_len = reader.get_u32()?;
      let value = if raw_len == NULL_VALUE_LEN {
        None
      } else {
        let len = usize::try_from(raw_len).map_err(|_| Error::BadTtcLength)?;
        Some(reader.get_bytes(len)?)
      };
      bind_li.push(Oall8Bind {
        name,
        dty,
        precision,
        scale,
        value,
        out,
      });
    }
    let fetch_count = reader.get_u32()?;
    if !reader.is_empty() {
      return Err(Error::BadTtcLength);
    }
    Ok((
      Self {
        cursor_id,
        flag,
        sql,
        bind_li,
        fetch_count,
      },
      consumed,
    ))
  }
}

/// One fetched row, every column optional to represent NULL.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Row<'a> {
  /// Column values in wire order.
  pub column_li: Vec<Option<&'a [u8]>>,
}

impl<'a> Row<'a> {
  /// Builds a row from its column values.
  #[inline]
  #[must_use]
  pub fn new(column_li: Vec<Option<&'a [u8]>>) -> Self {
    Self { column_li }
  }
}

/// Row set returned by one fetch.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RowSet<'a> {
  /// Rows in fetch order.
  pub row_li: Vec<Row<'a>>,
}

impl<'a> RowSet<'a> {
  /// Builds a row set.
  #[inline]
  #[must_use]
  pub fn new(row_li: Vec<Row<'a>>) -> Self {
    Self { row_li }
  }

  /// Appends this row set as a TTC row data message.
  ///
  /// # Errors
  ///
  /// Returns [`Error::TtcFrameTooLarge`] when a row or column count does not
  /// fit a `u16`, or the TTC framing failure.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    let row_cnt =
      u16::try_from(self.row_li.len()).map_err(|_| Error::TtcFrameTooLarge(self.row_li.len()))?;
    let mut writer = TtcWriter::begin(TtcMsgKind::RowData, out);
    writer.put_u16(row_cnt);
    for row in &self.row_li {
      let col_cnt = u16::try_from(row.column_li.len())
        .map_err(|_| Error::TtcFrameTooLarge(row.column_li.len()))?;
      writer.put_u16(col_cnt);
      for column in &row.column_li {
        match column {
          Some(value) => writer.put_sized32(value)?,
          None => writer.put_u32(NULL_VALUE_LEN),
        }
      }
    }
    writer.finish()
  }

  /// Decodes one TTC row data message.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadTtcKind`] for a different message, or a truncation or
  /// trailing-length failure.
  pub fn decode(buf: &'a [u8]) -> Result<(Self, usize)> {
    let (frame, consumed) = TtcFrame::decode(buf)?;
    if frame.kind != TtcMsgKind::RowData {
      return Err(Error::BadTtcKind(frame.kind.as_u8()));
    }
    let mut reader = Reader::new(frame.body);
    let row_cnt = usize::from(reader.get_u16()?);
    if row_cnt
      .checked_mul(2)
      .is_none_or(|need| need > reader.remaining())
    {
      return Err(Error::NeedBytes {
        need: row_cnt.saturating_mul(2),
        got: reader.remaining(),
      });
    }
    let mut row_li = Vec::with_capacity(row_cnt);
    for _ in 0..row_cnt {
      let col_cnt = usize::from(reader.get_u16()?);
      if col_cnt
        .checked_mul(4)
        .is_none_or(|need| need > reader.remaining())
      {
        return Err(Error::NeedBytes {
          need: col_cnt.saturating_mul(4),
          got: reader.remaining(),
        });
      }
      let mut column_li = Vec::with_capacity(col_cnt);
      for _ in 0..col_cnt {
        let raw_len = reader.get_u32()?;
        if raw_len == NULL_VALUE_LEN {
          column_li.push(None);
        } else {
          let len = usize::try_from(raw_len).map_err(|_| Error::BadTtcLength)?;
          column_li.push(Some(reader.get_bytes(len)?));
        }
      }
      row_li.push(Row::new(column_li));
    }
    if !reader.is_empty() {
      return Err(Error::BadTtcLength);
    }
    Ok((Self { row_li }, consumed))
  }
}
