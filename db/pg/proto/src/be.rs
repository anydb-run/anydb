//! Backend (server to client) messages.

use core::mem::size_of;
use std::borrow::Cow;

use anydb_base::{Oid, SqlType};
use anydb_pg_err::OidMap;
use itoa::Buffer;
use phf::{Map, phf_map};
use smallvec::SmallVec;

use crate::{
  buf::{
    Reader, check_field_count, check_param_count, nullable_len, tagged_len, tagged_need, write,
  },
  error::{ProtoError, Result},
  limit::{MAX_FRAME_LEN, MAX_PARAM_COUNT, MAX_SASL_METHOD},
  oid::{FormatCode, array_oid, type_len},
  sqlstate::SqlState,
  startup::{MAX_CANCEL_SECRET_LEN, MIN_CANCEL_SECRET_LEN, ProtocolVersion},
};

/// One column in a `RowDescription`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldDescription<'a> {
  /// Column name.
  pub name: &'a str,
  /// OID of the source table, or zero.
  pub table_oid: Oid,
  /// Attribute number of the source column, or zero.
  pub column_attnum: i16,
  /// Data type OID.
  pub type_oid: Oid,
  /// Type size, `-1` for variable width.
  pub type_len: i16,
  /// Type modifier, `-1` when unspecified.
  pub type_mod: i32,
  /// Wire format of the column.
  pub format: FormatCode,
}

impl<'a> FieldDescription<'a> {
  /// Describes a scalar column in the given format.
  pub const fn new(name: &'a str, sql_type: SqlType, format: FormatCode) -> Self {
    Self {
      name,
      table_oid: Oid::new(0),
      column_attnum: 0,
      type_oid: OidMap::oid(sql_type),
      type_len: type_len(sql_type),
      type_mod: -1,
      format,
    }
  }

  /// Describes a one-dimensional array column, or `None` when the element type
  /// has no array OID.
  pub fn new_array(name: &'a str, element: SqlType, format: FormatCode) -> Option<Self> {
    Some(Self {
      name,
      table_oid: Oid::new(0),
      column_attnum: 0,
      type_oid: array_oid(element)?,
      type_len: -1,
      type_mod: -1,
      format,
    })
  }
}

/// Transaction state reported by `ReadyForQuery`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TransactionStatus {
  /// Not in a transaction block.
  #[default]
  Idle,
  /// Inside a transaction block.
  InTransaction,
  /// Inside a failed transaction block.
  FailedTransaction,
}

impl TransactionStatus {
  const fn as_byte(self) -> u8 {
    match self {
      Self::Idle => b'I',
      Self::InTransaction => b'T',
      Self::FailedTransaction => b'E',
    }
  }

  fn from_byte(byte: u8) -> Result<Self> {
    match byte {
      b'I' => Ok(Self::Idle),
      b'T' => Ok(Self::InTransaction),
      b'E' => Ok(Self::FailedTransaction),
      _ => Err(ProtoError::BadValue("transaction status")),
    }
  }
}

/// Severity of an `ErrorResponse` or `NoticeResponse`.
///
/// Unknown or localized severity strings decode as [`Severity::Error`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Severity {
  /// Recoverable error.
  #[default]
  Error,
  /// Fatal error that terminates the session.
  Fatal,
  /// Panic, the server is shutting down.
  Panic,
  /// Warning.
  Warning,
  /// Notice.
  Notice,
  /// Informational message.
  Info,
  /// Log message.
  Log,
  /// Debug message.
  Debug,
  /// Debug message at level 1.
  Debug1,
  /// Debug message at level 2.
  Debug2,
  /// Debug message at level 3.
  Debug3,
  /// Debug message at level 4.
  Debug4,
  /// Debug message at level 5.
  Debug5,
}

impl Severity {
  /// Wire spelling.
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Error => "ERROR",
      Self::Fatal => "FATAL",
      Self::Panic => "PANIC",
      Self::Warning => "WARNING",
      Self::Notice => "NOTICE",
      Self::Info => "INFO",
      Self::Log => "LOG",
      Self::Debug => "DEBUG",
      Self::Debug1 => "DEBUG1",
      Self::Debug2 => "DEBUG2",
      Self::Debug3 => "DEBUG3",
      Self::Debug4 => "DEBUG4",
      Self::Debug5 => "DEBUG5",
    }
  }

  fn parse(value: &str) -> Self {
    // PostgreSQL reports debug levels as `DEBUG1` through `DEBUG5`.
    SEVERITY_MAP.get(value).copied().unwrap_or_else(|| {
      if value.starts_with("DEBUG") {
        Self::Debug
      } else {
        Self::Error
      }
    })
  }
}

static SEVERITY_MAP: Map<&'static str, Severity> = phf_map! {
  "ERROR" => Severity::Error,
  "FATAL" => Severity::Fatal,
  "PANIC" => Severity::Panic,
  "WARNING" => Severity::Warning,
  "NOTICE" => Severity::Notice,
  "INFO" => Severity::Info,
  "LOG" => Severity::Log,
  "DEBUG" => Severity::Debug,
  "DEBUG1" => Severity::Debug1,
  "DEBUG2" => Severity::Debug2,
  "DEBUG3" => Severity::Debug3,
  "DEBUG4" => Severity::Debug4,
  "DEBUG5" => Severity::Debug5,
};

/// Fields carried by `ErrorResponse` and `NoticeResponse`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorResponse<'a> {
  /// Localized and non-localized severity.
  pub severity: Severity,
  /// SQLSTATE code.
  pub sqlstate: SqlState,
  /// Primary message.
  pub message: &'a str,
  /// Detail line.
  pub detail: Option<&'a str>,
  /// Hint line.
  pub hint: Option<&'a str>,
  /// One-based character position in the query.
  pub position: Option<u32>,
  /// One-based position in the internal query.
  pub internal_position: Option<u32>,
  /// Internal query text.
  pub internal_query: Option<&'a str>,
  /// Context in which the error occurred.
  pub where_ctx: Option<&'a str>,
  /// Schema name.
  pub schema: Option<&'a str>,
  /// Table name.
  pub table: Option<&'a str>,
  /// Column name.
  pub column: Option<&'a str>,
  /// Data type name.
  pub data_type: Option<&'a str>,
  /// Constraint name.
  pub constraint: Option<&'a str>,
  /// Source file name.
  pub file: Option<&'a str>,
  /// Source line number.
  pub line: Option<u32>,
  /// Source routine name.
  pub routine: Option<&'a str>,
}

impl Default for ErrorResponse<'_> {
  fn default() -> Self {
    Self {
      severity: Severity::Error,
      sqlstate: SqlState::INTERNAL_ERROR,
      message: "",
      detail: None,
      hint: None,
      position: None,
      internal_position: None,
      internal_query: None,
      where_ctx: None,
      schema: None,
      table: None,
      column: None,
      data_type: None,
      constraint: None,
      file: None,
      line: None,
      routine: None,
    }
  }
}

impl<'a> ErrorResponse<'a> {
  /// Builds a response with a severity, SQLSTATE and message.
  pub const fn new(severity: Severity, sqlstate: SqlState, message: &'a str) -> Self {
    Self {
      severity,
      sqlstate,
      message,
      detail: None,
      hint: None,
      position: None,
      internal_position: None,
      internal_query: None,
      where_ctx: None,
      schema: None,
      table: None,
      column: None,
      data_type: None,
      constraint: None,
      file: None,
      line: None,
      routine: None,
    }
  }

  /// Builds an `ERROR` response.
  #[inline]
  pub const fn error(sqlstate: SqlState, message: &'a str) -> Self {
    Self::new(Severity::Error, sqlstate, message)
  }

  fn decode(r: &mut Reader<'a>) -> Result<Self> {
    let mut response = Self::default();
    // `V` is the non-localized severity and takes precedence over the
    // localized `S`, which PostgreSQL may send in any field order.
    let mut saw_non_localized = false;
    loop {
      let field = r.u8()?;
      if field == 0 {
        break;
      }
      let value = r.cstr()?;
      match field {
        b'V' => {
          response.severity = Severity::parse(value);
          saw_non_localized = true;
        }
        b'S' if !saw_non_localized => response.severity = Severity::parse(value),
        b'C' => response.sqlstate = SqlState::try_from(value.as_bytes())?,
        b'M' => response.message = value,
        b'D' => response.detail = Some(value),
        b'H' => response.hint = Some(value),
        b'P' => response.position = parse_u32_field(value, "error position")?,
        b'p' => response.internal_position = parse_u32_field(value, "internal position")?,
        b'q' => response.internal_query = Some(value),
        b'W' => response.where_ctx = Some(value),
        b's' => response.schema = Some(value),
        b't' => response.table = Some(value),
        b'c' => response.column = Some(value),
        b'd' => response.data_type = Some(value),
        b'n' => response.constraint = Some(value),
        b'F' => response.file = Some(value),
        b'L' => response.line = parse_u32_field(value, "error line")?,
        b'R' => response.routine = Some(value),
        _ => {}
      }
    }
    r.finish()?;
    Ok(response)
  }

  fn encode(&self, out: &mut Vec<u8>, tag: u8) -> Result<()> {
    let pos = write::begin(out, Some(tag));
    write::u8(out, b'S');
    write::cstr(out, self.severity.as_str())?;
    write::u8(out, b'V');
    write::cstr(out, self.severity.as_str())?;
    write::u8(out, b'C');
    write::cstr_raw(out, self.sqlstate.as_bytes())?;
    write::u8(out, b'M');
    write::cstr(out, self.message)?;
    encode_opt_str(out, b'D', self.detail)?;
    encode_opt_str(out, b'H', self.hint)?;
    encode_opt_u32(out, b'P', self.position);
    encode_opt_u32(out, b'p', self.internal_position);
    encode_opt_str(out, b'q', self.internal_query)?;
    encode_opt_str(out, b'W', self.where_ctx)?;
    encode_opt_str(out, b's', self.schema)?;
    encode_opt_str(out, b't', self.table)?;
    encode_opt_str(out, b'c', self.column)?;
    encode_opt_str(out, b'd', self.data_type)?;
    encode_opt_str(out, b'n', self.constraint)?;
    encode_opt_str(out, b'F', self.file)?;
    encode_opt_u32(out, b'L', self.line);
    encode_opt_str(out, b'R', self.routine)?;
    out.push(0);
    write::end(out, pos)
  }
}

fn parse_u32_field(value: &str, what: &'static str) -> Result<Option<u32>> {
  value
    .parse::<u32>()
    .map(Some)
    .map_err(|_| ProtoError::BadValue(what))
}

fn encode_opt_str(out: &mut Vec<u8>, tag: u8, value: Option<&str>) -> Result<()> {
  if let Some(value) = value {
    write::u8(out, tag);
    write::cstr(out, value)?;
  }
  Ok(())
}

fn encode_opt_u32(out: &mut Vec<u8>, tag: u8, value: Option<u32>) {
  if let Some(value) = value {
    write::u8(out, tag);
    out.extend_from_slice(Buffer::new().format(value).as_bytes());
    out.push(0);
  }
}

/// COPY direction response payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyResponse<'a> {
  /// Whether COPY data uses the binary format.
  pub binary: bool,
  /// Per-column format codes.
  pub column_format_li: Cow<'a, [FormatCode]>,
}

impl<'a> CopyResponse<'a> {
  fn decode(r: &mut Reader<'a>) -> Result<Self> {
    let binary = match r.u8()? {
      0 => false,
      1 => true,
      _ => return Err(ProtoError::BadValue("copy format")),
    };
    let count = check_field_count(r.i16()?, "copy column count")?;
    let mut column_format_li = Vec::with_capacity(count.min(r.remaining() / 2));
    for _ in 0..count {
      let code = r.i16()?;
      column_format_li.push(FormatCode::from_i16(code).ok_or(ProtoError::BadValue("format code"))?);
    }
    r.finish()?;
    Ok(Self {
      binary,
      column_format_li: Cow::Owned(column_format_li),
    })
  }

  fn encode(&self, out: &mut Vec<u8>, tag: u8) -> Result<()> {
    let pos = write::begin(out, Some(tag));
    write::u8(out, u8::from(self.binary));
    write::i16(out, write::count_i16(self.column_format_li.len())?);
    for format in self.column_format_li.iter() {
      write::i16(out, format.as_i16());
    }
    write::end(out, pos)
  }
}

/// One result row: `None` is SQL NULL.
pub type DataRowFieldList<'a> = Cow<'a, [Option<&'a [u8]>]>;

/// A decoded backend message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeMessage<'a> {
  /// Authentication succeeded.
  AuthenticationOk,
  /// Client must send a cleartext password.
  AuthenticationCleartextPassword,
  /// Client must send an MD5 hashed password using this salt.
  AuthenticationMd5Password {
    /// Four byte salt.
    salt: [u8; 4],
  },
  /// Client must choose one of the SASL mechanisms.
  AuthenticationSasl {
    /// Advertised mechanisms.
    method_li: Cow<'a, [&'a str]>,
  },
  /// SASL continued; the client must answer.
  AuthenticationSaslContinue {
    /// Mechanism specific challenge.
    data: &'a [u8],
  },
  /// SASL finished; the server proved its identity.
  AuthenticationSaslFinal {
    /// Mechanism specific verifier.
    data: &'a [u8],
  },
  /// Run-time parameter value.
  ParameterStatus {
    /// Parameter name.
    name: &'a str,
    /// Parameter value.
    value: &'a str,
  },
  /// Process id and cancellation secret.
  BackendKeyData {
    /// Backend process id.
    process_id: i32,
    /// Cancellation secret; protocol 3.0 sends four bytes and protocol 3.2 up
    /// to 256. The inline capacity keeps the common 32-bit secret allocation
    /// free.
    secret: SmallVec<[u8; 4]>,
  },
  /// End of a query cycle.
  ReadyForQuery {
    /// Transaction state.
    status: TransactionStatus,
  },
  /// Result set column metadata.
  RowDescription(Cow<'a, [FieldDescription<'a>]>),
  /// One result row; `None` is SQL NULL.
  DataRow(DataRowFieldList<'a>),
  /// Command completion tag, e.g. `SELECT 1`.
  CommandComplete {
    /// Completion tag.
    tag: &'a str,
  },
  /// Empty query string.
  EmptyQueryResponse,
  /// Error report.
  ///
  /// Boxed so this cold-path payload does not inflate every `BeMessage` value.
  ErrorResponse(Box<ErrorResponse<'a>>),
  /// Non-fatal notice.
  NoticeResponse(Box<ErrorResponse<'a>>),
  /// Parse completed.
  ParseComplete,
  /// Bind completed.
  BindComplete,
  /// Close completed.
  CloseComplete,
  /// Parameter type OIDs of a prepared statement.
  ParameterDescription(Cow<'a, [Oid]>),
  /// Statement returns no rows.
  NoData,
  /// Portal returned its row limit.
  PortalSuspended,
  /// Protocol version negotiation result.
  NegotiateProtocolVersion {
    /// Newest minor version supported for the requested major version.
    version: ProtocolVersion,
    /// Options the server does not recognize.
    unrecognized_option_li: Cow<'a, [&'a str]>,
  },
  /// Asynchronous LISTEN/NOTIFY notification.
  NotificationResponse {
    /// Notifying backend process id.
    process_id: i32,
    /// Channel name.
    channel: &'a str,
    /// Payload.
    payload: &'a str,
  },
  /// Start of a COPY FROM STDIN stream.
  CopyInResponse(CopyResponse<'a>),
  /// Start of a COPY TO STDOUT stream.
  CopyOutResponse(CopyResponse<'a>),
  /// Start of a bidirectional replication stream.
  CopyBothResponse(CopyResponse<'a>),
  /// COPY data payload.
  CopyData(&'a [u8]),
  /// COPY finished successfully.
  CopyDone,
  /// COPY failed with a server message.
  CopyFail {
    /// Failure reason.
    message: &'a str,
  },
}

/// The cold `ErrorResponse` payload is boxed, so the hot variants are not
/// inflated by it.
const _: () = assert!(size_of::<BeMessage<'static>>() <= 40);

impl<'a> BeMessage<'a> {
  /// Decodes one message from the front of `input`.
  ///
  /// Returns `Ok(None)` without consuming input when the frame is incomplete.
  pub fn parse(input: &mut &'a [u8]) -> Result<Option<Self>> {
    let Some(total) = tagged_len(input, MAX_FRAME_LEN)? else {
      return Ok(None);
    };
    let message = Self::parse_frame(&input[..total])?;
    *input = &input[total..];
    Ok(Some(message))
  }

  /// Decodes exactly one complete frame including its tag and length.
  #[inline]
  pub fn parse_frame(frame: &'a [u8]) -> Result<Self> {
    Self::parse_frame_with_limit(frame, MAX_FRAME_LEN)
  }

  /// Decodes one complete frame under a caller supplied byte limit.
  pub fn parse_frame_with_limit(frame: &'a [u8], max_frame_len: usize) -> Result<Self> {
    let Some(total) = tagged_need(frame, max_frame_len)? else {
      return Err(ProtoError::Eof {
        need: 5,
        got: frame.len(),
      });
    };
    if frame.len() < total {
      return Err(ProtoError::Eof {
        need: total,
        got: frame.len(),
      });
    }
    if total != frame.len() {
      return Err(ProtoError::Trailing(frame.len() - total));
    }
    Self::parse_body(frame[0], &frame[5..])
  }

  /// Decodes one message body already split from its tag byte.
  #[inline]
  pub fn parse_body(tag: u8, body: &'a [u8]) -> Result<Self> {
    Self::decode(tag, body)
  }

  /// Builds a protocol 3.0 `BackendKeyData` from a 32-bit secret without
  /// touching the heap.
  pub fn backend_key_data_v3(process_id: i32, secret_key: i32) -> Self {
    Self::BackendKeyData {
      process_id,
      secret: SmallVec::from_slice(&secret_key.to_be_bytes()),
    }
  }

  fn decode(tag: u8, body: &'a [u8]) -> Result<Self> {
    let mut r = Reader::new(body);
    let message = match tag {
      b'R' => decode_authentication(&mut r)?,
      b'S' => {
        let name = r.cstr()?;
        let value = r.cstr()?;
        r.finish()?;
        Self::ParameterStatus { name, value }
      }
      b'K' => {
        let process_id = r.i32()?;
        let secret = r.take(r.remaining())?;
        if !(MIN_CANCEL_SECRET_LEN..=MAX_CANCEL_SECRET_LEN).contains(&secret.len()) {
          return Err(ProtoError::BadValue("backend key secret"));
        }
        Self::BackendKeyData {
          process_id,
          secret: SmallVec::from_slice(secret),
        }
      }
      b'Z' => {
        let status = TransactionStatus::from_byte(r.u8()?)?;
        r.finish()?;
        Self::ReadyForQuery { status }
      }
      b'T' => Self::RowDescription(decode_row_description(&mut r)?),
      b'D' => Self::DataRow(decode_data_row(&mut r)?),
      b'C' => {
        let tag = r.cstr()?;
        r.finish()?;
        Self::CommandComplete { tag }
      }
      b'I' => {
        r.finish()?;
        Self::EmptyQueryResponse
      }
      b'E' => Self::ErrorResponse(Box::new(ErrorResponse::decode(&mut r)?)),
      b'N' => Self::NoticeResponse(Box::new(ErrorResponse::decode(&mut r)?)),
      b'1' => {
        r.finish()?;
        Self::ParseComplete
      }
      b'2' => {
        r.finish()?;
        Self::BindComplete
      }
      b'3' => {
        r.finish()?;
        Self::CloseComplete
      }
      b't' => Self::ParameterDescription(decode_parameter_description(&mut r)?),
      b'n' => {
        r.finish()?;
        Self::NoData
      }
      b's' => {
        r.finish()?;
        Self::PortalSuspended
      }
      b'v' => {
        let version = ProtocolVersion::from_u32(r.u32()?);
        let count = r.i32()?;
        let count = usize::try_from(count)
          .map_err(|_| ProtoError::BadNumber("option count", i64::from(count)))?;
        if count > MAX_PARAM_COUNT {
          return Err(ProtoError::LengthLimit {
            what: "option count",
            len: count,
          });
        }
        // Each option needs at least one NUL byte; cap the reservation by the
        // remaining body to keep a malformed count from over-allocating.
        let mut unrecognized_option_li = Vec::with_capacity(count.min(r.remaining()));
        for _ in 0..count {
          unrecognized_option_li.push(r.cstr()?);
        }
        r.finish()?;
        Self::NegotiateProtocolVersion {
          version,
          unrecognized_option_li: Cow::Owned(unrecognized_option_li),
        }
      }
      b'A' => {
        let process_id = r.i32()?;
        let channel = r.cstr()?;
        let payload = r.cstr()?;
        r.finish()?;
        Self::NotificationResponse {
          process_id,
          channel,
          payload,
        }
      }
      b'G' => Self::CopyInResponse(CopyResponse::decode(&mut r)?),
      b'H' => Self::CopyOutResponse(CopyResponse::decode(&mut r)?),
      b'W' => Self::CopyBothResponse(CopyResponse::decode(&mut r)?),
      b'd' => Self::CopyData(body),
      b'c' => {
        r.finish()?;
        Self::CopyDone
      }
      b'f' => {
        let message = r.cstr()?;
        r.finish()?;
        Self::CopyFail { message }
      }
      _ => return Err(ProtoError::UnknownTag(tag)),
    };
    Ok(message)
  }

  /// Appends the encoded frame to `out`.
  ///
  /// On failure the buffer is truncated back to its starting length, so a
  /// partially written frame never reaches the caller's write queue.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    let start = out.len();
    let res = self.encode_inner(out);
    if res.is_err() {
      out.truncate(start);
    }
    res
  }

  fn encode_inner(&self, out: &mut Vec<u8>) -> Result<()> {
    match self {
      Self::AuthenticationOk => encode_auth(out, 0),
      Self::AuthenticationCleartextPassword => encode_auth(out, 3),
      Self::AuthenticationMd5Password { salt } => {
        let pos = write::begin(out, Some(b'R'));
        write::i32(out, 5);
        out.extend_from_slice(salt);
        write::end(out, pos)
      }
      Self::AuthenticationSasl { method_li } => {
        let pos = write::begin(out, Some(b'R'));
        write::i32(out, 10);
        for method in method_li.iter() {
          if method.is_empty() {
            return Err(ProtoError::BadValue("SASL method"));
          }
          write::cstr(out, method)?;
        }
        out.push(0);
        write::end(out, pos)
      }
      Self::AuthenticationSaslContinue { data } => encode_auth_data(out, 11, data),
      Self::AuthenticationSaslFinal { data } => encode_auth_data(out, 12, data),
      Self::ParameterStatus { name, value } => {
        let pos = write::begin(out, Some(b'S'));
        write::cstr(out, name)?;
        write::cstr(out, value)?;
        write::end(out, pos)
      }
      Self::BackendKeyData { process_id, secret } => {
        if !(MIN_CANCEL_SECRET_LEN..=MAX_CANCEL_SECRET_LEN).contains(&secret.len()) {
          return Err(ProtoError::BadValue("backend key secret"));
        }
        let pos = write::begin(out, Some(b'K'));
        write::i32(out, *process_id);
        out.extend_from_slice(secret);
        write::end(out, pos)
      }
      Self::ReadyForQuery { status } => {
        let pos = write::begin(out, Some(b'Z'));
        write::u8(out, status.as_byte());
        write::end(out, pos)
      }
      Self::RowDescription(field_li) => {
        let pos = write::begin(out, Some(b'T'));
        write::i16(out, write::count_i16(field_li.len())?);
        for field in field_li.iter() {
          write::cstr(out, field.name)?;
          write::u32(out, field.table_oid.get());
          write::i16(out, field.column_attnum);
          write::u32(out, field.type_oid.get());
          write::i16(out, field.type_len);
          write::i32(out, field.type_mod);
          write::i16(out, field.format.as_i16());
        }
        write::end(out, pos)
      }
      Self::DataRow(column_li) => {
        let pos = write::begin(out, Some(b'D'));
        write::i16(out, write::count_i16(column_li.len())?);
        for column in column_li.iter() {
          match column {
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
        write::end(out, pos)
      }
      Self::CommandComplete { tag } => {
        let pos = write::begin(out, Some(b'C'));
        write::cstr(out, tag)?;
        write::end(out, pos)
      }
      Self::EmptyQueryResponse => write::empty(out, b'I'),
      Self::ErrorResponse(response) => response.encode(out, b'E'),
      Self::NoticeResponse(response) => response.encode(out, b'N'),
      Self::ParseComplete => write::empty(out, b'1'),
      Self::BindComplete => write::empty(out, b'2'),
      Self::CloseComplete => write::empty(out, b'3'),
      Self::ParameterDescription(oid_li) => {
        let pos = write::begin(out, Some(b't'));
        write::u16(out, write::count_u16(oid_li.len())?);
        for oid in oid_li.iter() {
          write::u32(out, oid.get());
        }
        write::end(out, pos)
      }
      Self::NoData => write::empty(out, b'n'),
      Self::PortalSuspended => write::empty(out, b's'),
      Self::NegotiateProtocolVersion {
        version,
        unrecognized_option_li,
      } => {
        let pos = write::begin(out, Some(b'v'));
        write::u32(out, version.as_u32());
        write::i32(
          out,
          i32::try_from(unrecognized_option_li.len()).map_err(|_| ProtoError::TooLarge)?,
        );
        for option in unrecognized_option_li.iter() {
          write::cstr(out, option)?;
        }
        write::end(out, pos)
      }
      Self::NotificationResponse {
        process_id,
        channel,
        payload,
      } => {
        let pos = write::begin(out, Some(b'A'));
        write::i32(out, *process_id);
        write::cstr(out, channel)?;
        write::cstr(out, payload)?;
        write::end(out, pos)
      }
      Self::CopyInResponse(response) => response.encode(out, b'G'),
      Self::CopyOutResponse(response) => response.encode(out, b'H'),
      Self::CopyBothResponse(response) => response.encode(out, b'W'),
      Self::CopyData(data) => {
        let pos = write::begin(out, Some(b'd'));
        out.extend_from_slice(data);
        write::end(out, pos)
      }
      Self::CopyDone => write::empty(out, b'c'),
      Self::CopyFail { message } => {
        let pos = write::begin(out, Some(b'f'));
        write::cstr(out, message)?;
        write::end(out, pos)
      }
    }
  }
}

fn decode_authentication<'a>(r: &mut Reader<'a>) -> Result<BeMessage<'a>> {
  let code = r.i32()?;
  let message = match code {
    0 => {
      r.finish()?;
      BeMessage::AuthenticationOk
    }
    3 => {
      r.finish()?;
      BeMessage::AuthenticationCleartextPassword
    }
    5 => {
      let salt = r.array::<4>()?;
      r.finish()?;
      BeMessage::AuthenticationMd5Password { salt }
    }
    10 => {
      let mut method_li = Vec::new();
      loop {
        let method = r.cstr()?;
        if method.is_empty() {
          break;
        }
        if method_li.len() >= MAX_SASL_METHOD {
          return Err(ProtoError::LengthLimit {
            what: "SASL method count",
            len: method_li.len() + 1,
          });
        }
        method_li.push(method);
      }
      r.finish()?;
      BeMessage::AuthenticationSasl {
        method_li: Cow::Owned(method_li),
      }
    }
    11 | 12 => {
      let data = r.take(r.remaining())?;
      if code == 11 {
        BeMessage::AuthenticationSaslContinue { data }
      } else {
        BeMessage::AuthenticationSaslFinal { data }
      }
    }
    code => return Err(ProtoError::AuthCode(code)),
  };
  Ok(message)
}

fn decode_row_description<'a>(r: &mut Reader<'a>) -> Result<Cow<'a, [FieldDescription<'a>]>> {
  let count = check_field_count(r.i16()?, "field count")?;
  let mut field_li = Vec::with_capacity(count.min(r.remaining() / 18));
  for _ in 0..count {
    let name = r.cstr()?;
    let table_oid = Oid::new(r.u32()?);
    let column_attnum = r.i16()?;
    let type_oid = Oid::new(r.u32()?);
    let type_len = r.i16()?;
    let type_mod = r.i32()?;
    let format = FormatCode::from_i16(r.i16()?).ok_or(ProtoError::BadValue("format code"))?;
    field_li.push(FieldDescription {
      name,
      table_oid,
      column_attnum,
      type_oid,
      type_len,
      type_mod,
      format,
    });
  }
  r.finish()?;
  Ok(Cow::Owned(field_li))
}

fn decode_data_row<'a>(r: &mut Reader<'a>) -> Result<DataRowFieldList<'a>> {
  let count = check_field_count(r.i16()?, "column count")?;
  let mut column_li = Vec::with_capacity(count.min(r.remaining() / 4));
  for _ in 0..count {
    let value = match nullable_len(r.i32()?, "column length")? {
      Some(len) => Some(r.take(len)?),
      None => None,
    };
    column_li.push(value);
  }
  r.finish()?;
  Ok(Cow::Owned(column_li))
}

fn decode_parameter_description<'a>(r: &mut Reader<'a>) -> Result<Cow<'a, [Oid]>> {
  let count = check_param_count(r.u16()?, "parameter count")?;
  let mut oid_li = Vec::with_capacity(count.min(r.remaining() / 4));
  for _ in 0..count {
    oid_li.push(Oid::new(r.u32()?));
  }
  r.finish()?;
  Ok(Cow::Owned(oid_li))
}

fn encode_auth(out: &mut Vec<u8>, code: i32) -> Result<()> {
  let pos = write::begin(out, Some(b'R'));
  write::i32(out, code);
  write::end(out, pos)
}

fn encode_auth_data(out: &mut Vec<u8>, code: i32, data: &[u8]) -> Result<()> {
  let pos = write::begin(out, Some(b'R'));
  write::i32(out, code);
  out.extend_from_slice(data);
  write::end(out, pos)
}
