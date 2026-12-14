/// Write-buffer budget that triggers one pipelined flush.
const COPY_FLUSH_BYTE: usize = 16 * 1024 * 1024;
/// Row cap that also forces a flush when rows are tiny.
const COPY_FLUSH_ROW_CNT: usize = 4096;

use crate::dml::PartialUniqueProbe;

/// Wire format of one `COPY` stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyFormat {
  /// PostgreSQL text format.
  Text,
  /// Comma-separated values.
  Csv,
  /// PostgreSQL binary format.
  Binary,
}

impl CopyFormat {
  fn delimiter(self) -> u8 {
    match self {
      Self::Csv => b',',
      Self::Text | Self::Binary => b'\t',
    }
  }
}

/// Result of one `COPY FROM` command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopyReport {
  /// Rows accepted.
  pub row_cnt: u64,
  /// Whether the pipelined path was used.
  pub pipelined: bool,
  /// Pipelined flushes performed.
  pub flush_cnt: u64,
}

/// Static schema of one `COPY FROM` target.
#[derive(Clone, Debug)]
pub struct CopyCfg {
  /// Columns present in each input row.
  pub col_li: Vec<ColId>,
  /// Types of those columns.
  pub col_ty: Vec<SqlType>,
  /// Full table column order.
  pub table_col_li: Vec<ColId>,
  /// Primary-key columns in key order (composite keys included).
  pub pk_col_li: Vec<ColId>,
  /// Predicate re-evaluated against the freshly locked row (EPQ).
  pub where_pred: Option<Predicate>,
}

/// `COPY FROM` executor.
///
/// The payload is not owned by the operator: `run` borrows the caller's buffer
/// and streams it one row at a time, so a large `COPY` never keeps a second
/// copy of the input alive for the duration of the statement.
pub struct CopyFromExec<B: KvClient = TiKvClient> {
  store: TableStore,
  txn: Rc<Mutex<SqlTxn<B>>>,
  cfg: CopyCfg,
  format: CopyFormat,
  check: Option<Predicate>,
}

impl<B: KvClient> CopyFromExec<B> {
  /// Creates a `COPY FROM` executor.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    cfg: CopyCfg,
    format: CopyFormat,
  ) -> Self {
    Self {
      store,
      txn,
      cfg,
      format,
      check: None,
    }
  }

  /// Attaches an RLS `WITH CHECK` predicate enforced for every copied row.
  pub fn with_check(mut self, check: Predicate) -> Self {
    self.check = Some(check);
    self
  }

  /// Parses and inserts every input row.
  ///
  /// The parser yields one row at a time, so a large `COPY` never materializes
  /// the whole relation first. The pipelined `flush_chunk` path is used only
  /// when the transaction is optimistic, lock-free and savepoint-free; a
  /// pessimistic `BEGIN` falls back to bounded local batches. Omitted columns
  /// resolve their defaults through the same unified host evaluation as
  /// `INSERT`, so a textual default never reaches storage as raw SQL.
  pub async fn run<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    data: &[u8],
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
  ) -> Result<CopyReport> {
    let pipelined = {
      let txn = ctx.race(self.txn.lock()).await?;
      txn.can_pipeline()
    };
    let mut report = CopyReport { row_cnt: 0, pipelined, flush_cnt: 0 };
    let projection = self.store.full_projection();
    let probe_li = compile_probe_li(&self.store, &projection)?;
    let mut parser = CopyParser::new(data, self.format, &self.cfg.col_ty)?;
    let mut pending = 0usize;
    let mut pending_byte = 0usize;
    while let Some(input_row) = parser.next_row_final()? {
      ctx.checkpoint().await?;
      let value_li: Vec<(ColId, OwnedDatum)> = self.cfg.col_li.iter().copied().zip(input_row).collect();
      let full_row = self.full_row(&value_li, host).await?;
      for (col_id, val) in self.cfg.table_col_li.iter().zip(&full_row) {
        let Some(col) = self.store.meta().column(*col_id) else {
          continue;
        };
        if !col.dropped && col.not_null && val.is_null() {
          return Err(Error::Invalid(
            "null value in column violates not-null constraint",
          ));
        }
      }
      if let Some(check) = &self.check
        && !eval_pred_row(ctx, check, &full_row).await?
      {
        return Err(Error::PolicyViolation);
      }
      let handle = self.handle_of(&full_row)?;
      let store_value_li: Vec<(ColId, OwnedDatum)> =
        self.cfg.table_col_li.iter().cloned().zip(full_row.iter().cloned()).collect();
      {
        let mut txn = ctx.race(self.txn.lock()).await?;
        // Pessimistic and READ COMMITTED transactions lock the target row
        // before mutating so concurrent compute nodes cannot race the probe.
        if !txn.can_pipeline() {
          let mut key_li = vec![self.store.row_key(&handle)];
          key_li.extend(unique_probe_key_li(&probe_li, &projection, &full_row)?);
          ctx
            .race(txn.lock_key_li(&key_li, LockStrength::Update, LockWait::Block))
            .await?
            .map_err(Error::from)?;
        }
        if fresh_row(&self.store, &mut txn, &handle, &projection, ctx)
          .await?
          .is_some()
        {
          return Err(Error::DuplicateKey);
        }
        if unique_conflict(
          &self.store,
          &mut txn,
          ConflictProbe {
            probe_li: &probe_li,
            own_handle: None,
            row: (&full_row, &projection),
            // The pessimistic path already locked the primary key and every
            // unique probe key above, so the probe only reads them.
            locked: !pipelined,
            prefetch: None,
            arbiter: ArbiterFilter::All,
          },
          ctx,
        )
        .await?
        .is_some()
        {
          return Err(Error::DuplicateKey);
        }
        // A text-predicate unique index keeps no compiled entry above, so the
        // host scans it before the write.
        let probe: PartialUniqueProbe<'_> =
          (&self.store, &projection, &full_row, None, None, &[]);
        if host.find_partial_unique(&mut txn, probe).await?.is_some() {
          return Err(Error::DuplicateKey);
        }
        self
          .store
          .insert(&mut txn, &handle, &store_value_li)
          .map_err(Error::from)?;
      }
      report.row_cnt = report.row_cnt.saturating_add(1);
      pending += 1;
      pending_byte = pending_byte.saturating_add(copy_row_byte(&full_row));
      // A wide row reaches the write buffer budget far earlier than 1024 rows,
      // so the flush is driven by bytes and only falls back to a row cap.
      if pending_byte >= COPY_FLUSH_BYTE || pending >= COPY_FLUSH_ROW_CNT {
        if pipelined {
          let mut txn = ctx.race(self.txn.lock()).await?;
          ctx.race(txn.flush_chunk()).await?.map_err(Error::from)?;
          report.flush_cnt = report.flush_cnt.saturating_add(1);
        }
        pending = 0;
        pending_byte = 0;
      }
    }
    if pipelined && pending > 0 {
      let mut txn = ctx.race(self.txn.lock()).await?;
      ctx.race(txn.flush_chunk()).await?.map_err(Error::from)?;
      report.flush_cnt = report.flush_cnt.saturating_add(1);
    }
    Ok(report)
  }

  async fn full_row<H: DmlHostSpi<B>>(
    &self,
    value_li: &[(ColId, OwnedDatum)],
    host: &mut H,
  ) -> Result<DataRow> {
    let mut out = Vec::with_capacity(self.cfg.table_col_li.len());
    for col in &self.cfg.table_col_li {
      let value = match value_li.iter().rev().find(|(supplied, _)| supplied == col) {
        Some((_, value)) => value.clone(),
        None => {
          let stored = self
            .store
            .meta()
            .column(*col)
            .and_then(|meta| meta.default_val.clone());
          eval_default_cell(host, &self.store, *col, stored.as_ref()).await?
        }
      };
      out.push(value);
    }
    Ok(out)
  }

  fn handle_of(&self, full_row: &[OwnedDatum]) -> Result<Handle> {
    handle_of_row(
      &self.store,
      &self.cfg.table_col_li,
      full_row,
      &self.cfg.pk_col_li,
    )
  }
}

/// Rejects `COPY <virtual relation> FROM` for read-only system objects.
///
/// The provider classifies the object, so this crate never assumes an OID
/// layout or names a protocol-specific authentication type. `reject_write`
/// carries the session's read-only diagnostic.
pub fn reject_copy_from_system<P: SysViewHostSpi>(
  oid: u32,
  relation: &str,
  reject_write: impl FnOnce(&str) -> Result<()>,
) -> Result<()> {
  if P::is_readonly_system_id(oid) {
    return reject_write(relation);
  }
  Ok(())
}

/// Parses one `COPY FROM` payload into rows.
pub fn parse_copy(data: &[u8], format: CopyFormat, col_ty: &[SqlType]) -> Result<Vec<DataRow>> {
  let mut parser = CopyParser::new(data, format, col_ty)?;
  let mut out = Vec::new();
  while let Some(row) = parser.next_row_final()? {
    out.push(row);
  }
  Ok(out)
}

/// One parsed field, distinguishing a SQL NULL token from the literal text.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CopyField {
  /// An unquoted/unescaped NULL token.
  Null,
  /// The raw unescaped bytes. UTF-8 is validated when the field is consumed,
  /// so a `bytea` target accepts binary octal escapes such as `\377`.
  Value(Vec<u8>),
}

/// Incremental text/CSV parser.
///
/// CSV fields may be quoted, contain the delimiter and span several lines;
/// `""` inside a quoted field is one literal double quote. A NULL token is an
/// unescaped `\N` in text mode or an unquoted empty field in CSV mode.
///
/// The parser is exposed so a session can feed a `COPY FROM STDIN` stream as
/// it arrives instead of buffering the whole payload first.
pub struct CopyParser<'a> {
  data: &'a [u8],
  pos: usize,
  format: CopyFormat,
  /// Field delimiter parsed from the `COPY` options.
  delimiter: u8,
  col_ty: &'a [SqlType],
}

impl<'a> CopyParser<'a> {
  /// Creates a parser over one input buffer.
  pub fn new(data: &'a [u8], format: CopyFormat, col_ty: &'a [SqlType]) -> Result<Self> {
    if format == CopyFormat::Binary {
      return Err(Error::Unsupported("binary COPY FROM"));
    }
    Ok(Self {
      data,
      pos: 0,
      format,
      delimiter: format.delimiter(),
      col_ty,
    })
  }

  /// Overrides the field delimiter parsed from the `COPY` options.
  #[must_use]
  pub fn with_delimiter(mut self, delimiter: u8) -> Self {
    self.delimiter = delimiter;
    self
  }

  /// Bytes consumed so far.
  #[inline]
  pub const fn consumed(&self) -> usize {
    self.pos
  }

  /// Returns the next complete record and leaves a partial trailing record
  /// unconsumed.
  pub fn next_row(&mut self) -> Result<Option<DataRow>> {
    self.step(false)
  }

  /// Returns the next record, accepting the end of the buffer as a terminator.
  ///
  /// The caller uses this once the peer signalled `CopyDone`, so a final row
  /// without a trailing newline is still decoded.
  pub fn next_row_final(&mut self) -> Result<Option<DataRow>> {
    self.step(true)
  }

  fn step(&mut self, final_chunk: bool) -> Result<Option<DataRow>> {
    while self.data.get(self.pos) == Some(&b'\n') {
      self.pos += 1;
    }
    if self.pos >= self.data.len() {
      return Ok(None);
    }
    let rest = &self.data[self.pos..];
    let ends_stream = match rest.get(2) {
      None => final_chunk,
      Some(b'\n') => true,
      Some(b'\r') => final_chunk || rest.get(3) == Some(&b'\n'),
      _ => false,
    };
    if rest.starts_with(b"\\.") && ends_stream {
      // `\.` on its own line terminates the stream.
      self.pos = self.data.len();
      return Ok(None);
    }
    if !final_chunk && !self.has_record_end() {
      return Ok(None);
    }
    let field_li = match self.format {
      CopyFormat::Csv => {
        let (field_li, open_quote) = self.csv_row()?;
        // Reaching the end of the buffer inside a quoted field means the
        // client closed the stream before the record was complete.
        if open_quote {
          return Err(Error::Invalid("unterminated CSV quoted field"));
        }
        field_li
      }
      CopyFormat::Text => self.text_row()?,
      CopyFormat::Binary => return Err(Error::Unsupported("binary COPY FROM")),
    };
    if field_li.len() != self.col_ty.len() {
      return Err(Error::Invalid(
        "COPY field count does not match the column list",
      ));
    }
    let mut row = Vec::with_capacity(self.col_ty.len());
    for (field, ty) in field_li.into_iter().zip(self.col_ty) {
      row.push(parse_field(field, *ty)?);
    }
    Ok(Some(row))
  }

  /// Whether the unchecked tail contains an unquoted record terminator.
  fn has_record_end(&self) -> bool {
    if self.format == CopyFormat::Text {
      return self.data[self.pos..].contains(&b'\n');
    }
    let delimiter = self.delimiter;
    let mut quoted = false;
    let mut field_empty = true;
    let mut was_quoted = false;
    let mut idx = self.pos;
    while let Some(&byte) = self.data.get(idx) {
      if quoted {
        if byte == b'"' {
          if self.data.get(idx + 1) == Some(&b'"') {
            idx += 1;
          } else {
            quoted = false;
          }
        }
      } else {
        match byte {
          b'"' if field_empty && !was_quoted => {
            quoted = true;
            was_quoted = true;
          }
          b'\n' => return true,
          value if value == delimiter => {
            field_empty = true;
            was_quoted = false;
          }
          _ => field_empty = false,
        }
      }
      idx += 1;
    }
    false
  }

  fn text_row(&mut self) -> Result<Vec<CopyField>> {
    let delimiter = self.delimiter;
    let mut field_li = Vec::new();
    let mut field: Vec<u8> = Vec::new();
    let mut has_content = false;
    let mut null_field = false;
    while let Some(byte) = self.data.get(self.pos).copied() {
      self.pos += 1;
      match byte {
        b'\n' => {
          field_li.push(finish_text_field(&mut field, null_field));
          return Ok(field_li);
        }
        b'\r' => {}
        b'\\' => {
          let Some(next) = self.data.get(self.pos).copied() else {
            field.push(b'\\');
            has_content = true;
            continue;
          };
          let after = self.data.get(self.pos + 1).copied();
          let at_field_end = after.is_none()
            || after == Some(delimiter)
            || after == Some(b'\n')
            || after == Some(b'\r');
          if next == b'N' && !has_content && at_field_end {
            self.pos += 1;
            null_field = true;
            continue;
          }
          self.pos += 1;
          match next {
            b'n' => field.push(b'\n'),
            b'r' => field.push(b'\r'),
            b't' => field.push(b'\t'),
            b'b' => field.push(8),
            b'f' => field.push(12),
            b'v' => field.push(11),
            b'\\' => field.push(b'\\'),
            // PostgreSQL text `COPY` accepts one or two hexadecimal digits.
            b'x' => {
              let mut value = 0_u8;
              let mut digit_cnt = 0_usize;
              while digit_cnt < 2 {
                let Some(&raw) = self.data.get(self.pos) else {
                  break;
                };
                let Some(digit) = hex_digit(raw) else {
                  break;
                };
                value = (value << 4) | digit;
                self.pos += 1;
                digit_cnt += 1;
              }
              // A bare `\x` with no digit is the literal character.
              field.push(if digit_cnt == 0 { b'x' } else { value });
            }
            // One to three octal digits encode one byte.
            value @ b'0'..=b'7' => {
              let mut byte = u32::from(value - b'0');
              let mut digit_cnt = 1_usize;
              while digit_cnt < 3 {
                let Some(&raw) = self.data.get(self.pos) else {
                  break;
                };
                if !(b'0'..=b'7').contains(&raw) {
                  break;
                }
                byte = (byte << 3) | u32::from(raw - b'0');
                self.pos += 1;
                digit_cnt += 1;
              }
              // PostgreSQL truncates an out-of-range code to one byte.
              field.push((byte & 0xff) as u8);
            }
            other => field.push(other),
          }
          has_content = true;
          null_field = false;
        }
        value if value == delimiter => {
          field_li.push(finish_text_field(&mut field, null_field));
          has_content = false;
          null_field = false;
        }
        value => {
          field.push(value);
          has_content = true;
          null_field = false;
        }
      }
    }
    if !has_content && field.is_empty() && field_li.is_empty() && !null_field {
      return Ok(Vec::new());
    }
    field_li.push(finish_text_field(&mut field, null_field));
    Ok(field_li)
  }

  /// Parses one CSV record.
  ///
  /// The returned flag reports whether the buffer ended inside a quoted field,
  /// so the caller can reject an unterminated record. A closed quote only
  /// accepts a delimiter, CR/LF or the end of the buffer.
  fn csv_row(&mut self) -> Result<(Vec<CopyField>, bool)> {
    let delimiter = self.delimiter;
    let mut field_li = Vec::new();
    let mut field: Vec<u8> = Vec::new();
    let mut quoted = false;
    let mut was_quoted = false;
    let mut after_quote = false;
    while let Some(byte) = self.data.get(self.pos).copied() {
      self.pos += 1;
      if quoted {
        match byte {
          b'"' => {
            if self.data.get(self.pos) == Some(&b'"') {
              self.pos += 1;
              field.push(b'"');
            } else {
              quoted = false;
              after_quote = true;
            }
          }
          value => field.push(value),
        }
        continue;
      }
      if after_quote {
        match byte {
          b'\n' => {
            field_li.push(finish_csv_field(&mut field, was_quoted));
            return Ok((field_li, false));
          }
          b'\r' => {}
          value if value == delimiter => {
            field_li.push(finish_csv_field(&mut field, was_quoted));
            was_quoted = false;
            after_quote = false;
          }
          _ => {
            return Err(Error::Invalid("CSV field has data after the closing quote"));
          }
        }
        continue;
      }
      match byte {
        b'"' if field.is_empty() && !was_quoted => {
          quoted = true;
          was_quoted = true;
        }
        b'\n' => {
          field_li.push(finish_csv_field(&mut field, was_quoted));
          return Ok((field_li, false));
        }
        b'\r' => {}
        value if value == delimiter => {
          field_li.push(finish_csv_field(&mut field, was_quoted));
          was_quoted = false;
        }
        value => field.push(value),
      }
    }
    field_li.push(finish_csv_field(&mut field, was_quoted));
    Ok((field_li, quoted))
  }
}

fn finish_text_field(field: &mut Vec<u8>, null_field: bool) -> CopyField {
  if null_field {
    field.clear();
    return CopyField::Null;
  }
  CopyField::Value(mem_take(field))
}

fn finish_csv_field(field: &mut Vec<u8>, was_quoted: bool) -> CopyField {
  if field.is_empty() && !was_quoted {
    return CopyField::Null;
  }
  CopyField::Value(mem_take(field))
}

fn parse_field(field: CopyField, ty: SqlType) -> Result<OwnedDatum> {
  let raw = match field {
    CopyField::Null => return Ok(OwnedDatum::Null),
    CopyField::Value(raw) => raw,
  };
  if ty == SqlType::Bytea {
    // Binary payloads skip the strict text validation entirely.
    return Ok(OwnedDatum::Bytea(parse_copy_bytea(&raw)?.into()));
  }
  // Every remaining type interprets the field as text.
  let field = String::from_utf8(raw).map_err(|_| Error::Invalid("COPY payload is not UTF-8"))?;
  if let Some(elem_ty) = ty.array_element() {
    return Ok(OwnedDatum::Array(
      SqlArray::parse_pg_text(elem_ty, field.as_bytes())
        .map_err(|_| Error::Invalid("COPY array value is invalid"))?,
    ));
  }
  Ok(match ty {
    SqlType::Bool => OwnedDatum::Bool(parse_copy_bool(&field)?),
    SqlType::Int1 => OwnedDatum::Int1(parse_copy_int(&field, "i8")?),
    SqlType::Uint1 => OwnedDatum::Uint1(parse_copy_int(&field, "u8")?),
    SqlType::Int2 => OwnedDatum::Int2(parse_copy_int(&field, "int2")?),
    SqlType::Uint2 => OwnedDatum::Uint2(parse_copy_int(&field, "u16")?),
    SqlType::Int4 => OwnedDatum::Int4(parse_copy_int(&field, "int4")?),
    SqlType::Uint4 => OwnedDatum::Uint4(parse_copy_int(&field, "u32")?),
    SqlType::Int8 => OwnedDatum::Int8(parse_copy_int(&field, "int8")?),
    SqlType::Uint8 => OwnedDatum::Uint8(parse_copy_int(&field, "u64")?),
    SqlType::Int128 => OwnedDatum::Int128(parse_copy_int::<i128>(&field, "i128")?.into()),
    SqlType::Uint128 => OwnedDatum::Uint128(parse_copy_int::<u128>(&field, "u128")?.into()),
    SqlType::Oid => OwnedDatum::Oid(parse_copy_int(&field, "oid")?),
    SqlType::Float4 => OwnedDatum::Float4(parse_copy_float(&field, "float4")?),
    SqlType::Float8 => OwnedDatum::Float8(parse_copy_float(&field, "float8")?),
    SqlType::Numeric | SqlType::Money => match field.parse::<bigdecimal::BigDecimal>() {
      Ok(decimal) => OwnedDatum::Numeric(SqlDecimal::finite(decimal)),
      Err(_) => return Err(Error::Invalid("COPY numeric value is invalid")),
    },
    SqlType::Vector => parse_copy_vector(&field)?,
    SqlType::Jsonb => {
      let doc = JsonbDoc::from_json_str(&field)
        .map_err(|_| Error::Invalid("COPY jsonb value is invalid"))?;
      OwnedDatum::Jsonb(doc)
    }
    // `json` keeps the original text; wrapping it in the binary `jsonb` form
    // would silently change the declared type and its duplicate-key hex_raw.
    SqlType::Json => OwnedDatum::Text(field.into()),
    SqlType::Uuid => OwnedDatum::Uuid(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY uuid value is invalid"))?,
    ),
    SqlType::Inet | SqlType::Cidr => OwnedDatum::Inet(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY inet value is invalid"))?,
    ),
    SqlType::Date => OwnedDatum::Date(parse_copy_date(&field)?),
    SqlType::Time => OwnedDatum::Time(parse_copy_time(&field)?),
    SqlType::TimeTz => {
      let (micro, offset) = parse_copy_time_tz(&field)?;
      OwnedDatum::TimeTz(micro, offset)
    }
    SqlType::Timestamp | SqlType::TimestampTz => OwnedDatum::Timestamp(
      Timestamp::from_microsecond(parse_copy_timestamp(&field)?)
        .map_err(|_| Error::Invalid("COPY timestamp is out of range"))?,
    ),
    SqlType::Interval => OwnedDatum::Interval(parse_copy_interval(&field)?),
    _ => OwnedDatum::Text(field.into()),
  })
}

fn parse_copy_bool(field: &str) -> Result<bool> {
  match field.to_ascii_lowercase().as_str() {
    "t" | "true" | "on" | "yes" | "1" => Ok(true),
    "f" | "false" | "off" | "no" | "0" => Ok(false),
    _ => Err(Error::Invalid("COPY bool value is invalid")),
  }
}

fn parse_copy_int<T: FromStr>(field: &str, name: &'static str) -> Result<T> {
  field.trim_ascii().parse().map_err(|_| {
    Error::Invalid(match name {
      "i8" => "COPY i8 value is invalid",
      "u8" => "COPY u8 value is invalid",
      "int2" => "COPY int2 value is invalid",
      "u16" => "COPY u16 value is invalid",
      "int4" => "COPY int4 value is invalid",
      "u32" => "COPY u32 value is invalid",
      "int8" => "COPY int8 value is invalid",
      "u64" => "COPY u64 value is invalid",
      "i128" => "COPY i128 value is invalid",
      "u128" => "COPY u128 value is invalid",
      _ => "COPY oid value is invalid",
    })
  })
}

fn parse_copy_float<T: FromStr>(field: &str, name: &'static str) -> Result<T> {
  let value = field.trim_ascii().parse().map_err(|_| {
    Error::Invalid(match name {
      "float4" => "COPY float4 value is invalid",
      _ => "COPY float8 value is invalid",
    })
  })?;
  Ok(value)
}

fn parse_copy_vector(field: &str) -> Result<OwnedDatum> {
  let inner = field
    .trim_ascii()
    .strip_prefix('[')
    .and_then(|rest| rest.strip_suffix(']'))
    .ok_or(Error::Invalid("COPY vector value is invalid"))?;
  if inner.trim_ascii().is_empty() {
    return Ok(OwnedDatum::Vector(Vec::new()));
  }
  let mut out = Vec::new();
  for part in inner.split(',') {
    let val = part
      .trim_ascii()
      .parse::<f32>()
      .map_err(|_| Error::Invalid("COPY vector element is invalid"))?;
    if !val.is_finite() {
      return Err(Error::Invalid("COPY vector element must be finite"));
    }
    out.push(if val == 0.0 { 0.0 } else { val });
  }
  Ok(OwnedDatum::Vector(out))
}

/// Decodes PostgreSQL `bytea` bytes, including the `\x` hex form.
///
/// Non-hex payloads keep their raw bytes, so octal escapes already decoded by
/// the text parser reach the column without a UTF-8 round trip.
fn parse_copy_bytea(field: &[u8]) -> Result<Vec<u8>> {
  if let Some(hex) = field.strip_prefix(b"\\x") {
    if hex.len() % 2 != 0 {
      return Err(Error::Invalid("COPY bytea hex length is odd"));
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for pair in hex.as_chunks::<2>().0 {
      let high = hex_digit(pair[0]).ok_or(Error::Invalid("COPY bytea hex digit is invalid"))?;
      let low = hex_digit(pair[1]).ok_or(Error::Invalid("COPY bytea hex digit is invalid"))?;
      out.push(high << 4 | low);
    }
    return Ok(out);
  }
  Ok(field.to_vec())
}

const fn hex_digit(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

fn parse_copy_date(text: &str) -> Result<i32> {
  parse_copy_date_day(text).ok_or(Error::Invalid("COPY date value is invalid"))
}

fn parse_copy_time(text: &str) -> Result<i64> {
  parse_copy_time_micro(text).ok_or(Error::Invalid("COPY time value is invalid"))
}

fn parse_copy_time_tz(text: &str) -> Result<(i64, i32)> {
  let (body, offset) = split_copy_offset(text).unwrap_or((text, 0));
  let micro = parse_copy_time_micro(body).ok_or(Error::Invalid("COPY timetz value is invalid"))?;
  Ok((micro, offset))
}

fn parse_copy_timestamp(text: &str) -> Result<i64> {
  let split = text
    .find(['T', ' '])
    .ok_or(Error::Invalid("COPY timestamp value is invalid"))?;
  let day = i64::from(
    parse_copy_date_day(&text[..split]).ok_or(Error::Invalid("COPY timestamp value is invalid"))?,
  );
  if day == i64::from(i32::MAX) || day == i64::from(i32::MIN) {
    return Err(Error::Invalid("COPY timestamp is infinite"));
  }
  let rest = text[split + 1..].trim();
  let (body, offset) = split_copy_offset(rest).unwrap_or((rest, 0));
  let time =
    parse_copy_time_micro(body).ok_or(Error::Invalid("COPY timestamp value is invalid"))?;
  day
    .checked_mul(86_400_000_000)
    .and_then(|value| value.checked_add(time))
    .and_then(|value| value.checked_sub(i64::from(offset).checked_mul(1_000_000)?))
    .ok_or(Error::Invalid("COPY timestamp is out of range"))
}
