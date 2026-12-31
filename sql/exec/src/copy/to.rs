use pg_copy_wire::{write_csv_field, write_text_field};

/// `COPY TO` operator: formats the child pipeline one row at a time.
///
/// Each output row carries the formatted frame of one input row, so a front
/// end can stream a large relation without the executor ever materializing
/// the whole table or its formatted text at once. Every frame is charged
/// against `work_mem` as it is formatted instead of after the fact.
pub struct CopyToExec<B: KvStore> {
  input: Box<PhysExec<B>>,
  config: CopyConfig,
  header_name_li: Vec<String>,
  header_pending: bool,
  out_ty: Vec<SqlType>,
  /// Declared types of the input columns, needed to render `timestamptz` in
  /// the session zone.
  col_ty_li: Vec<SqlType>,
  done: bool,
}

impl<B: KvStore> CopyToExec<B> {
  /// Creates a `COPY TO` operator over one child pipeline.
  pub fn new(input: Box<PhysExec<B>>, format: CopyFormat) -> Self {
    Self {
      col_ty_li: input.schema().to_vec(),
      input,
      config: CopyConfig::new(format),
      header_name_li: Vec::new(),
      header_pending: false,
      out_ty: vec![SqlType::Text],
      done: false,
    }
  }

  /// Replaces the default `COPY` format options.
  #[must_use]
  pub fn with_config(mut self, config: CopyConfig) -> Self {
    self.header_pending = config.header;
    self.config = config;
    self
  }

  /// Supplies the column names written by `HEADER`.
  #[must_use]
  pub fn with_header_name_li(mut self, name_li: Vec<String>) -> Self {
    self.header_name_li = name_li;
    self
  }
}

impl<B: KvStore> CopyToExec<B> {
  /// Restarts the input payload.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.done = false;
    self.header_pending = self.config.header;
    Ok(())
  }

  /// Pulls one child chunk and returns its formatted payload.
  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    if self.config.format == CopyFormat::Binary {
      return Err(Error::Invalid("COPY TO BINARY is not supported"));
    }
    if self.header_pending {
      self.header_pending = false;
      let row: Vec<OwnedDatum> = self
        .header_name_li
        .iter()
        .map(|name| OwnedDatum::Text(name.clone().into()))
        .collect();
      let cfg = CopyRowCfg {
        format: self.config.format,
        delimiter: self.config.delimiter,
        null_str: self.config.null_str.as_str(),
        quote: self.config.quote,
        escape: self.config.escape,
        col_ty_li: &[],
        time_zone: None,
      };
      let mut payload = Vec::new();
      format_copy_row(&row, &cfg, &mut payload);
      let payload = copy_bytes_text(payload);
      ensure_work_mem(payload.len(), ctx.work_mem)?;
      let mut out = DataChunk::with_lane_capacity(self.out_ty.clone(), 1);
      out.push_row(vec![OwnedDatum::Text(payload.into())])?;
      return Ok(Some(out));
    }
    loop {
      let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
        self.done = true;
        return Ok(None);
      };
      if chunk.is_empty() {
        continue;
      }
      let time_zone = ctx.effect().and_then(|effect| effect.borrow().time_zone());
      let cfg = CopyRowCfg {
        format: self.config.format,
        delimiter: self.config.delimiter,
        null_str: self.config.null_str.as_str(),
        quote: self.config.quote,
        escape: self.config.escape,
        col_ty_li: &self.col_ty_li,
        time_zone: time_zone.as_ref(),
      };
      // One output row per input row: the formatted frames stay bounded and
      // each is charged against `work_mem` before it joins the batch.
      let mut out = DataChunk::with_lane_capacity(self.out_ty.clone(), chunk.row_len());
      for row in chunk.row_iter() {
        let mut payload = Vec::new();
        format_copy_row(&row, &cfg, &mut payload);
        let payload = copy_bytes_text(payload);
        ensure_work_mem(payload.len(), ctx.work_mem)?;
        out.push_row(vec![OwnedDatum::Text(payload.into())])?;
      }
      return Ok(Some(out));
    }
  }
}

impl<B: KvStore> ExecutorMeta for CopyToExec<B> {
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
  copy_to_text_tz(row_li, delimiter, None)
}

/// Formats rows as PostgreSQL `COPY TO` text under a session time zone.
pub fn copy_to_text_tz(
  row_li: &[DataRow],
  delimiter: char,
  time_zone: Option<&TimeZone>,
) -> String {
  let mut out = Vec::new();
  let config = CopyConfig::new(CopyFormat::Text);
  if delimiter.is_ascii() {
    let cfg = CopyRowCfg {
      format: CopyFormat::Text,
      delimiter: delimiter as u8,
      null_str: config.null_str.as_str(),
      quote: config.quote,
      escape: config.escape,
      col_ty_li: &[],
      time_zone,
    };
    for row in row_li {
      format_copy_row(row, &cfg, &mut out);
    }
  } else {
    for row in row_li {
      format_copy_text_char_row(
        row,
        delimiter,
        config.null_str.as_str(),
        time_zone,
        &mut out,
      );
    }
  }
  copy_bytes_text(out)
}

/// Formats each row as one `\n`-terminated PostgreSQL `COPY TO` text frame.
pub fn copy_to_text_row_li(row_li: &[DataRow], delimiter: char) -> Vec<Vec<u8>> {
  let mut out = Vec::with_capacity(row_li.len());
  let config = CopyConfig::new(CopyFormat::Text);
  if delimiter.is_ascii() {
    let cfg = CopyRowCfg {
      format: CopyFormat::Text,
      delimiter: delimiter as u8,
      null_str: config.null_str.as_str(),
      quote: config.quote,
      escape: config.escape,
      col_ty_li: &[],
      time_zone: None,
    };
    for row in row_li {
      let mut line = Vec::new();
      format_copy_row(row, &cfg, &mut line);
      out.push(line);
    }
  } else {
    for row in row_li {
      let mut line = Vec::new();
      format_copy_text_char_row(row, delimiter, config.null_str.as_str(), None, &mut line);
      out.push(line);
    }
  }
  out
}

/// Renders one cell, honoring the session zone for `timestamptz` scalars and
/// arrays whose elements carry a `timestamptz` value.
fn copy_cell_text(value: &OwnedDatum, ty: Option<&SqlType>, zone: Option<&TimeZone>) -> String {
  match (ty, value) {
    (Some(SqlType::TimestampTz), OwnedDatum::Timestamp(stamp)) => timestamptz_text(*stamp, zone),
    (_, OwnedDatum::Array(array)) => {
      let array = array.as_ref();
      if array.elem_type() == SqlType::TimestampTz || matches!(ty, Some(SqlType::TimestampTzArray))
      {
        timestamptz_array_text(array, zone)
      } else {
        datum_text(value)
      }
    }
    _ => datum_text(value),
  }
}

/// `timestamptz[]` output as nested PostgreSQL array literals.
fn timestamptz_array_text(array: SqlArrayRef<'_>, zone: Option<&TimeZone>) -> String {
  let ndim = array.ndim();
  if ndim == 0 || array.is_empty() {
    return String::from("{}");
  }
  let mut out = String::with_capacity(array.len().saturating_mul(32).saturating_add(4));
  let mut flat_idx = 0_usize;
  write_array_dim_text(&array, 0, ndim, &mut flat_idx, zone, &mut out);
  out
}

/// Writes one dimension, recursing into nested braces.
fn write_array_dim_text(
  array: &SqlArrayRef<'_>,
  dim: usize,
  ndim: usize,
  flat_idx: &mut usize,
  zone: Option<&TimeZone>,
  out: &mut String,
) {
  out.push('{');
  let len = array
    .dim_len(dim)
    .and_then(|value| usize::try_from(value).ok())
    .unwrap_or(0);
  for idx in 0..len {
    if idx != 0 {
      out.push(',');
    }
    if dim.saturating_add(1) == ndim {
      write_array_elem_text(array, *flat_idx, zone, out);
      *flat_idx = flat_idx.saturating_add(1);
    } else {
      write_array_dim_text(array, dim.saturating_add(1), ndim, flat_idx, zone, out);
    }
  }
  out.push('}');
}

/// Writes one array element with PostgreSQL array-literal quoting.
fn write_array_elem_text(
  array: &SqlArrayRef<'_>,
  idx: usize,
  zone: Option<&TimeZone>,
  out: &mut String,
) {
  let Some(value) = array.get_owned(idx) else {
    out.push_str("NULL");
    return;
  };
  let text = match value {
    OwnedDatum::Null => {
      out.push_str("NULL");
      return;
    }
    OwnedDatum::Timestamp(stamp) => timestamptz_text(stamp, zone),
    other => datum_text(&other),
  };
  push_array_elem_text(&text, out);
}

/// Appends one array element, quoting it when the literal syntax requires it.
fn push_array_elem_text(elem: &str, out: &mut String) {
  let needs_quote = elem.is_empty()
    || elem.eq_ignore_ascii_case("NULL")
    || elem
      .chars()
      .any(|ch| matches!(ch, '{' | '}' | ',' | '"' | '\\') || ch.is_whitespace());
  if !needs_quote {
    out.push_str(elem);
    return;
  }
  out.push('"');
  for ch in elem.chars() {
    if ch == '"' || ch == '\\' {
      out.push('\\');
    }
    out.push(ch);
  }
  out.push('"');
}

/// `timestamptz` output as `YYYY-MM-DD HH:MM:SS[.ffffff][+|-]HH[:MM[:SS]]`.
fn timestamptz_text(stamp: Timestamp, zone: Option<&TimeZone>) -> String {
  let offset = zone.map_or(0, |zone| zone.to_offset(stamp).seconds());
  let local_micro = stamp
    .as_microsecond()
    .saturating_add(i64::from(offset).saturating_mul(1_000_000));
  let micro = Timestamp::from_microsecond(local_micro)
    .map_or(stamp.as_microsecond(), |local| local.as_microsecond());
  // Any i64 microsecond value divided by one day stays inside the i32 day range.
  let day = micro.div_euclid(MICRO_PER_DAY) as i32;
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
  delimiter: u8,
  null_str: &'a str,
  quote: u8,
  escape: u8,
  col_ty_li: &'a [SqlType],
  time_zone: Option<&'a TimeZone>,
}

/// Formats one PostgreSQL text row using a non-ASCII Unicode delimiter.
fn format_copy_text_char_row(
  row: &[OwnedDatum],
  delimiter: char,
  null_str: &str,
  time_zone: Option<&TimeZone>,
  out: &mut Vec<u8>,
) {
  let mut delim_buf = [0_u8; 4];
  let delim = delimiter.encode_utf8(&mut delim_buf).as_bytes();
  for (index, value) in row.iter().enumerate() {
    if index != 0 {
      out.extend_from_slice(delim);
    }
    if value.is_null() {
      out.extend_from_slice(null_str.as_bytes());
      continue;
    }
    let text = copy_cell_text(value, None, time_zone);
    for ch in text.chars() {
      match ch {
        '\\' => out.extend_from_slice(br"\\"),
        '\n' => out.extend_from_slice(br"\n"),
        '\r' => out.extend_from_slice(br"\r"),
        '\t' => out.extend_from_slice(br"\t"),
        '\x08' => out.extend_from_slice(br"\b"),
        '\x0b' => out.extend_from_slice(br"\v"),
        '\x0c' => out.extend_from_slice(br"\f"),
        value if value == delimiter => {
          out.push(b'\\');
          out.extend_from_slice(delim);
        }
        value => {
          let mut buf = [0_u8; 4];
          out.extend_from_slice(value.encode_utf8(&mut buf).as_bytes());
        }
      }
    }
  }
  out.push(b'\n');
}

/// Formats one row into `out` using the selected wire format.
fn format_copy_row(row: &[OwnedDatum], cfg: &CopyRowCfg<'_>, out: &mut Vec<u8>) {
  let opt = cfg.text_opt();
  for (index, value) in row.iter().enumerate() {
    if index != 0 {
      out.push(opt.delimiter);
    }
    let cell = if value.is_null() {
      None
    } else {
      Some(copy_cell_text(
        value,
        cfg.col_ty_li.get(index),
        cfg.time_zone,
      ))
    };
    let field = cell.as_deref().map(str::as_bytes);
    if opt.csv {
      write_csv_field(field, &opt, out);
    } else {
      write_text_field(field, &opt, out);
    }
  }
  out.push(b'\n');
}

/// Converts formatted wire bytes back into a `String`.
///
/// Every rendered cell is UTF-8 and every format option is one ASCII byte, so
/// the buffer is always valid UTF-8; the fallback only guards the type
/// conversion without panicking.
fn copy_bytes_text(bytes: Vec<u8>) -> String {
  match String::from_utf8(bytes) {
    Ok(text) => text,
    Err(err) => String::from_utf8_lossy(err.as_bytes()).into_owned(),
  }
}

impl CopyRowCfg<'_> {
  /// Builds the `pg_copy_wire` options matching this row configuration.
  fn text_opt(&self) -> TextCopyOpt<'_> {
    TextCopyOpt {
      csv: self.format == CopyFormat::Csv,
      delimiter: self.delimiter,
      null_bytes: self.null_str.as_bytes(),
      quote: self.quote,
      escape: self.escape,
      header: false,
    }
  }
}
