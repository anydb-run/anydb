/// `COPY TO` operator: formats the child pipeline one chunk at a time.
///
/// Each output row carries the formatted frame of one input chunk, so a front
/// end can stream a large relation without the executor ever materializing the
/// whole table or its formatted text at once.
pub struct CopyToExec<B: KvClient = KvBackend> {
  input: Box<PhysExec<B>>,
  format: CopyFormat,
  delimiter: u8,
  null_str: String,
  out_ty: Vec<SqlType>,
  done: bool,
}

impl<B: KvClient> CopyToExec<B> {
  /// Creates a `COPY TO` operator over one child pipeline.
  pub fn new(input: Box<PhysExec<B>>, format: CopyFormat) -> Self {
    Self {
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

impl<B: KvClient> CopyToExec<B> {
  /// Pulls one child chunk and returns its formatted payload.
  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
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
      let mut payload = String::new();
      for row in &row_li {
        format_copy_row(
          row,
          self.format,
          char::from(self.delimiter),
          &self.null_str,
          &mut payload,
        );
      }
      ensure_work_mem(payload.len(), ctx.work_mem)?;
      return Ok(Some(DataChunk::from_row_li(
        self.out_ty.clone(),
        vec![vec![OwnedDatum::Text(payload.into())]],
      )?));
    }
  }
}

impl<B: KvClient> ExecutorMeta for CopyToExec<B> {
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
    format_copy_row(row, CopyFormat::Text, delimiter, "\\N", &mut out);
  }
  out
}

/// Formats each row as one `\n`-terminated PostgreSQL `COPY TO` text frame.
pub fn copy_to_text_row_li(row_li: &[DataRow], delimiter: char) -> Vec<Vec<u8>> {
  let mut out = Vec::with_capacity(row_li.len());
  for row in row_li {
    let mut line = String::new();
    format_copy_row(row, CopyFormat::Text, delimiter, "\\N", &mut line);
    out.push(line.into_bytes());
  }
  out
}

/// Formats one row into `out` using the selected wire format.
fn format_copy_row(
  row: &[OwnedDatum],
  format: CopyFormat,
  delimiter: char,
  null_str: &str,
  out: &mut String,
) {
  match format {
    CopyFormat::Csv => format_copy_csv_row(row, delimiter, null_str, out),
    CopyFormat::Text | CopyFormat::Binary => {
      format_copy_text_row(row, delimiter, null_str, out);
    }
  }
}

/// Formats one row as PostgreSQL text format.
fn format_copy_text_row(row: &[OwnedDatum], delimiter: char, null_str: &str, out: &mut String) {
  for (index, value) in row.iter().enumerate() {
    if index != 0 {
      out.push(delimiter);
    }
    if value.is_null() {
      out.push_str(null_str);
      continue;
    }
    let text = datum_text(value);
    for ch in text.chars() {
      match ch {
        '\\' => out.push_str("\\\\"),
        '\n' => out.push_str("\\n"),
        '\r' => out.push_str("\\r"),
        '\t' => out.push_str("\\t"),
        value if value == delimiter => {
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
fn format_copy_csv_row(row: &[OwnedDatum], delimiter: char, null_str: &str, out: &mut String) {
  for (index, value) in row.iter().enumerate() {
    if index != 0 {
      out.push(delimiter);
    }
    if value.is_null() {
      out.push_str(null_str);
      continue;
    }
    let text = datum_text(value);
    let needs_quote = text == null_str
      || text
        .chars()
        .any(|ch| ch == delimiter || ch == '"' || ch == '\r' || ch == '\n');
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
