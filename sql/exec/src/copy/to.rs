/// `COPY TO` operator: formats the child pipeline one chunk at a time.
///
/// Each output row carries the formatted frame of one input chunk, so a front
/// end can stream a large relation without the executor ever materializing the
/// whole table or its formatted text at once.
pub struct CopyToExec {
  input: Box<PhysExec>,
  format: CopyFormat,
  delimiter: u8,
  null_str: String,
  out_ty: Vec<SqlType>,
  /// Declared types of the input columns, needed to render `timestamptz` in
  /// the session zone.
  col_ty_li: Vec<SqlType>,
  done: bool,
}

impl CopyToExec {
  /// Creates a `COPY TO` operator over one child pipeline.
  pub fn new(input: Box<PhysExec>, format: CopyFormat) -> Self {
    Self {
      col_ty_li: input.schema().to_vec(),
      input,
      format,
      delimiter: format.delimiter(),
      null_str: default_null_str(format).to_owned(),
      out_ty: vec![SqlType::Text],
      done: false,
    }
  }

  /// Overrides the field delimiter.
  #[must_use]
  pub fn with_delimiter(mut self, delimiter: u8) -> Self {
    self.delimiter = delimiter;
    self
  }

  /// Overrides the token written for a SQL `NULL`.
  #[must_use]
  pub fn with_null_str(mut self, null_str: impl Into<String>) -> Self {
    self.null_str = null_str.into();
    self
  }
}

/// Default `NULL` token of one wire format.
const fn default_null_str(format: CopyFormat) -> &'static str {
  match format {
    CopyFormat::Csv => "",
    CopyFormat::Text | CopyFormat::Binary => "\\N",
  }
}

impl CopyToExec {
  /// Pulls one child chunk and returns its formatted payload.
  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    if self.format == CopyFormat::Binary {
      return Err(Error::Invalid("COPY TO BINARY is not supported"));
    }
    loop {
      let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
        self.done = true;
        return Ok(None);
      };
      let row_li = chunk.into_row_li();
      if row_li.is_empty() {
        continue;
      }
      let time_zone = ctx
        .effect()
        .and_then(|effect| effect.borrow().time_zone());
      let mut payload = String::new();
      for row in &row_li {
        let cfg = CopyRowCfg {
          format: self.format,
          delimiter: char::from(self.delimiter),
          null_str: &self.null_str,
          col_ty_li: &self.col_ty_li,
          time_zone: time_zone.as_ref(),
        };
        format_copy_row(row, &cfg, &mut payload);
      }
      ensure_work_mem(payload.len(), ctx.work_mem)?;
      return Ok(Some(DataChunk::from_row_li(
        self.out_ty.clone(),
        vec![vec![OwnedDatum::Text(payload.into())]],
      )?));
    }
  }
}

impl ExecutorMeta for CopyToExec {
  fn name(&self) -> &'static str {
    "CopyTo"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Formats rows as PostgreSQL `COPY TO` text.
///
/// Every non-text datum goes through the canonical PostgreSQL text
/// representation and then field escaping, so `numeric`, `bytea`, temporal and
/// boolean values never leak a debug rendering.
pub fn copy_to_text(row_li: &[DataRow], delimiter: char) -> String {
  let mut out = String::new();
  for row in row_li {
    format_copy_row(
      row,
      &CopyRowCfg {
        format: CopyFormat::Text,
        delimiter,
        null_str: "\\N",
        col_ty_li: &[],
        time_zone: None,
      },
      &mut out,
    );
  }
  out
}

/// Formats each row as one `\n`-terminated PostgreSQL `COPY TO` text frame.
pub fn copy_to_text_row_li(row_li: &[DataRow], delimiter: char) -> Vec<Vec<u8>> {
  let mut out = Vec::with_capacity(row_li.len());
  for row in row_li {
    let mut line = String::new();
    format_copy_row(
      row,
      &CopyRowCfg {
        format: CopyFormat::Text,
        delimiter,
        null_str: "\\N",
        col_ty_li: &[],
        time_zone: None,
      },
      &mut line,
    );
    out.push(line.into_bytes());
  }
  out
}

/// Renders one cell, honoring the session zone for `timestamptz`.
fn copy_cell_text(value: &OwnedDatum, ty: Option<&SqlType>, zone: Option<&TimeZone>) -> String {
  if let (Some(SqlType::TimestampTz), OwnedDatum::Timestamp(stamp)) = (ty, value) {
    return timestamptz_text(*stamp, zone);
  }
  datum_text(value)
}

/// `timestamptz` output as `YYYY-MM-DD HH:MM:SS[.ffffff]±HH[:MM[:SS]]`.
fn timestamptz_text(stamp: Timestamp, zone: Option<&TimeZone>) -> String {
  let offset = zone.map_or(0, |zone| zone.to_offset(stamp).seconds());
  let local_micro = stamp
    .as_microsecond()
    .saturating_add(i64::from(offset).saturating_mul(1_000_000));
  let micro = Timestamp::from_microsecond(local_micro)
    .map_or(stamp.as_microsecond(), |local| local.as_microsecond());
  let day = i32::try_from(micro.div_euclid(MICRO_PER_DAY)).unwrap_or_default();
  let rem = micro.rem_euclid(MICRO_PER_DAY);
  let mut out = String::with_capacity(32);
  let _ = write_date(&mut out, day);
  out.push(' ');
  let _ = write_time(&mut out, rem);
  push_copy_offset(&mut out, offset);
  out
}

/// Appends one numeric UTC offset, such as `+08` or `-05:30`.
fn push_copy_offset(out: &mut String, offset: i32) {
  let sign = if offset < 0 { '-' } else { '+' };
  let abs = offset.unsigned_abs();
  let hour = abs / 3_600;
  let minute = (abs % 3_600) / 60;
  let sec = abs % 60;
  let _ = write!(out, "{sign}{hour:02}");
  if minute != 0 || sec != 0 {
    let _ = write!(out, ":{minute:02}");
  }
  if sec != 0 {
    let _ = write!(out, ":{sec:02}");
  }
}

/// Per-statement text formatting settings shared by every row.
struct CopyRowCfg<'a> {
  format: CopyFormat,
  delimiter: char,
  null_str: &'a str,
  col_ty_li: &'a [SqlType],
  time_zone: Option<&'a TimeZone>,
}

/// Formats one row into `out` using the selected wire format.
fn format_copy_row(row: &[OwnedDatum], cfg: &CopyRowCfg<'_>, out: &mut String) {
  match cfg.format {
    CopyFormat::Csv => format_copy_csv_row(row, cfg, out),
    CopyFormat::Text | CopyFormat::Binary => format_copy_text_row(row, cfg, out),
  }
}

/// Formats one row as PostgreSQL text format.
fn format_copy_text_row(row: &[OwnedDatum], cfg: &CopyRowCfg<'_>, out: &mut String) {
  for (index, value) in row.iter().enumerate() {
    if index != 0 {
      out.push(cfg.delimiter);
    }
    if value.is_null() {
      out.push_str(cfg.null_str);
      continue;
    }
    let text = copy_cell_text(value, cfg.col_ty_li.get(index), cfg.time_zone);
    for ch in text.chars() {
      match ch {
        '\\' => out.push_str("\\\\"),
        '\n' => out.push_str("\\n"),
        '\r' => out.push_str("\\r"),
        '\t' => out.push_str("\\t"),
        value if value == cfg.delimiter => {
          out.push('\\');
          out.push(value);
        }
        value => out.push(value),
      }
    }
  }
  out.push('\n');
}

/// Formats one row as RFC 4180 CSV.
///
/// A field is quoted when it contains the delimiter, a double quote, `\r`,
/// `\n`, or exactly matches the configured `NULL` token. Embedded double
/// quotes are doubled, and a SQL `NULL` is emitted as the raw marker.
fn format_copy_csv_row(row: &[OwnedDatum], cfg: &CopyRowCfg<'_>, out: &mut String) {
  for (index, value) in row.iter().enumerate() {
    if index != 0 {
      out.push(cfg.delimiter);
    }
    if value.is_null() {
      out.push_str(cfg.null_str);
      continue;
    }
    let text = copy_cell_text(value, cfg.col_ty_li.get(index), cfg.time_zone);
    let needs_quote = text == cfg.null_str
      || text
        .chars()
        .any(|ch| ch == cfg.delimiter || ch == '"' || ch == '\r' || ch == '\n');
    if !needs_quote {
      out.push_str(text.as_str());
      continue;
    }
    out.push('"');
    for ch in text.chars() {
      if ch == '"' {
        out.push_str("\"\"");
      } else {
        out.push(ch);
      }
    }
    out.push('"');
  }
  out.push('\n');
}
