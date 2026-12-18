use core::cell::Cell;
use std::borrow::Cow;

use anydb_catalog::GeneratedKind;
use anydb_plan::ir::CopyConfig;
pub use anydb_plan::ir::CopyFormat;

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

impl CopyCfg {
  /// Decoded byte ceiling of one streaming `COPY` batch.
  pub const BATCH_BYTE: usize = 16 * 1024 * 1024;
  /// Row ceiling of one streaming `COPY` batch.
  pub const BATCH_ROW_CNT: usize = 4096;
}

/// `COPY FROM` executor.
///
/// Format parsing lives in [`CopyParser`] and row execution delegates to the
/// shared [`InsertExec`] path, so defaults, generated columns, constraints
/// and unique probes have one implementation for `COPY` and `INSERT`.
pub struct CopyFromExec<B: KvClient = TiKvClient> {
  store: TableStore,
  txn: Rc<Mutex<SqlTxn<B>>>,
  cfg: CopyCfg,
  config: CopyConfig,
  check: Option<Predicate>,
  flush: bool,
  /// Whether an earlier batch of this executor was flushed to the pipeline.
  flushed_any: Cell<bool>,
  /// Whether the overlay may still hold prewrite assertions.
  assertion_pending: Cell<bool>,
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
      config: CopyConfig::new(format),
      check: None,
      flush: true,
      flushed_any: Cell::new(false),
      assertion_pending: Cell::new(false),
    }
  }

  /// Replaces the default `COPY` format options.
  #[must_use]
  pub fn with_config(mut self, config: CopyConfig) -> Self {
    self.config = config;
    self
  }

  /// Attaches an RLS `WITH CHECK` predicate enforced for every copied row.
  pub fn with_check(mut self, check: Predicate) -> Self {
    self.check = Some(check);
    self
  }

  /// Enables or disables pipelined chunk flushes after each batch.
  ///
  /// An explicit transaction keeps its chunks in the transaction overlay so a
  /// later range scan still observes the copied rows.
  #[must_use]
  pub fn with_flush(mut self, flush: bool) -> Self {
    self.flush = flush;
    self
  }

  /// Parses and inserts every input row.
  ///
  /// The parser yields one row at a time and each bounded batch goes through
  /// [`Self::run_batch`], so a large `COPY` never materializes the whole
  /// relation first.
  pub async fn run<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    data: &[u8],
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
  ) -> Result<CopyReport> {
    let mut report = CopyReport {
      row_cnt: 0,
      pipelined: false,
      flush_cnt: 0,
    };
    let mut parser = CopyParser::new(&self.config, &self.cfg.col_ty)?;
    let mut pos = 0;
    let mut batch = Vec::new();
    let mut batch_byte = 0_usize;
    while let Some(row) = parser.next_row_final(data, &mut pos)? {
      batch_byte = batch_byte.saturating_add(copy_row_byte(&row));
      batch.push(row);
      if batch_byte >= CopyCfg::BATCH_BYTE || batch.len() >= CopyCfg::BATCH_ROW_CNT {
        report.row_cnt = report.row_cnt.saturating_add(batch.len() as u64);
        if self
          .run_batch(mem_take(&mut batch), None, false, ctx, host)
          .await?
        {
          report.flush_cnt = report.flush_cnt.saturating_add(1);
        }
        batch_byte = 0;
      }
    }
    if !batch.is_empty() {
      report.row_cnt = report.row_cnt.saturating_add(batch.len() as u64);
      if self.run_batch(batch, None, false, ctx, host).await? {
        report.flush_cnt = report.flush_cnt.saturating_add(1);
      }
    }
    report.pipelined = report.flush_cnt > 0;
    Ok(report)
  }

  /// Whether one batch will be flushed after insertion.
  pub fn pipeline_batch(&self, txn: &SqlTxn<B>, row_cnt: usize, force_probe: bool) -> bool {
    self.flush && (row_cnt > 1 || force_probe) && txn.can_pipeline()
  }

  /// Inserts one decoded batch through the shared `INSERT` operator.
  ///
  /// The production `COPY FROM STDIN` worker calls this for every decoded
  /// batch; the transaction is flushed per batch when pipelined writes are
  /// legal so resident writes stay bounded. Returns whether the batch was
  /// flushed into the storage pipeline.
  pub async fn run_batch<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &self,
    row_li: Vec<DataRow>,
    auto_id: Option<DeferredAutoId<B>>,
    force_probe: bool,
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
  ) -> Result<bool> {
    self
      .run_row_li(row_li, auto_id, force_probe, ctx, host)
      .await
  }

  async fn run_row_li<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &self,
    row_li: Vec<DataRow>,
    auto_id: Option<DeferredAutoId<B>>,
    force_probe: bool,
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
  ) -> Result<bool> {
    if row_li.is_empty() {
      return Ok(false);
    }
    let row_cnt = row_li.len();
    // A single-row batch after an earlier flushed batch must resolve its
    // conflicts remotely, matching the production tail-batch path.
    let probe_force = force_probe || (row_cnt == 1 && self.flushed_any.get());
    // The rows are already materialized by the bounded decoder; installing
    // them directly avoids the extra `ValuesExec` row and column copies.
    let input = Box::new(PhysExec::Values(ValuesExec::new(Vec::new(), Vec::new())));
    let cfg = InsertCfg {
      col_li: self.cfg.col_li.clone(),
      table_col_li: self.cfg.table_col_li.clone(),
      pk_col_li: self.cfg.pk_col_li.clone(),
      out_ty: Vec::new(),
      where_pred: self.cfg.where_pred.clone(),
    };
    let store =
      TableStore::new(self.store.meta().clone(), self.store.handle_col()).map_err(Error::from)?;
    let mut exec = InsertExec::new(store, Rc::clone(&self.txn), input, cfg)?
      .with_source_row_li(row_li)
      .with_force_probe(probe_force);
    if let Some(check) = &self.check {
      exec = exec.with_check(check.clone());
    }
    if let Some(auto_id) = auto_id {
      exec = exec.with_auto_id(auto_id);
    }
    while exec.next_chunk_with_host(ctx, host).await?.is_some() {}
    let unprobed = exec.has_unprobed_write();
    let nested_write = host.has_before_insert_trigger()
      || self
        .store
        .meta()
        .column_li
        .iter()
        .any(|column| column.default_val.is_some() || column.attgenerated != GeneratedKind::None);
    let need_assertion_check = self.assertion_pending.get() || nested_write;
    let pipelined = {
      let txn = ctx.race(self.txn.lock()).await?;
      !unprobed && self.pipeline_batch(&txn, row_cnt, probe_force)
    };
    if pipelined {
      let mut txn = ctx.race(self.txn.lock()).await?;
      // `flush_chunk` hands the whole transaction overlay to the storage
      // pipeline, where the flush RPC ignores assertions. A batch that ran a
      // remote probe already checked its own row and unique assertions; an
      // earlier unflushed batch, a trigger or a default can leave assertions
      // that only this overlay check sees before the flush discards them.
      if need_assertion_check {
        ctx
          .race(txn.verify_pending_assertion())
          .await?
          .map_err(Error::from)?;
      }
      ctx.race(txn.flush_chunk()).await?.map_err(Error::from)?;
      self.flushed_any.set(true);
      self.assertion_pending.set(false);
    } else {
      self.assertion_pending.set(true);
    }
    Ok(pipelined)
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
  let config = CopyConfig::new(format);
  let mut parser = CopyParser::new(&config, col_ty)?;
  let mut pos = 0;
  let mut out = Vec::new();
  while let Some(row) = parser.next_row_final(data, &mut pos)? {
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

/// Incremental text/CSV parser state.
///
/// CSV fields may be quoted, contain the delimiter and span several lines;
/// a doubled quote (or escape plus quote) is one literal quote. A NULL token
/// is the configured `NULL` string in text mode or an unquoted field equal to
/// it in CSV mode.
///
/// The state holds no input buffer, so a streaming session reuses one
/// instance across every `CopyData` payload instead of rebuilding it.
pub struct CopyParser<'a> {
  config: Cow<'a, CopyConfig>,
  col_ty: Cow<'a, [SqlType]>,
  header_done: bool,
  force_null_flag_li: Vec<bool>,
  force_not_null_flag_li: Vec<bool>,
}

/// Unchecked cursor over one input buffer.
struct CopyCursor<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> CopyParser<'a> {
  /// Creates parser state borrowing its format options and column types.
  pub fn new(config: &'a CopyConfig, col_ty: &'a [SqlType]) -> Result<Self> {
    if config.format == CopyFormat::Binary {
      return Err(Error::Unsupported("binary COPY FROM"));
    }
    Ok(Self::build(Cow::Borrowed(config), Cow::Borrowed(col_ty)))
  }

  /// Creates parser state owning its options and column types.
  ///
  /// The `COPY FROM STDIN` decoder keeps one owned instance alive across
  /// every inbound `CopyData` payload.
  pub fn owned(config: CopyConfig, col_ty: Vec<SqlType>) -> Self {
    Self::build(Cow::Owned(config), Cow::Owned(col_ty))
  }

  fn build(config: Cow<'a, CopyConfig>, col_ty: Cow<'a, [SqlType]>) -> Self {
    let force_null_flag_li = force_flag_li(&config.force_null_idx_li, col_ty.len());
    let force_not_null_flag_li = force_flag_li(&config.force_not_null_idx_li, col_ty.len());
    Self {
      config,
      col_ty,
      header_done: false,
      force_null_flag_li,
      force_not_null_flag_li,
    }
  }

  /// Wire format parsed by this instance.
  #[inline]
  pub fn format(&self) -> CopyFormat {
    self.config.format
  }

  /// Target column types in input order.
  #[inline]
  pub fn col_ty(&self) -> &[SqlType] {
    &self.col_ty
  }

  /// Returns the next complete record and leaves a partial trailing record
  /// unconsumed.
  pub fn next_row(&mut self, data: &[u8], pos: &mut usize) -> Result<Option<DataRow>> {
    let mut cursor = CopyCursor { data, pos: *pos };
    let row = self.step(&mut cursor, false)?;
    *pos = cursor.pos;
    Ok(row)
  }

  /// Returns the next record, accepting the end of the buffer as a terminator.
  ///
  /// The caller uses this once the peer signalled `CopyDone`, so a final row
  /// without a trailing newline is still decoded.
  pub fn next_row_final(&mut self, data: &[u8], pos: &mut usize) -> Result<Option<DataRow>> {
    let mut cursor = CopyCursor { data, pos: *pos };
    let row = self.step(&mut cursor, true)?;
    *pos = cursor.pos;
    Ok(row)
  }

  fn step(&mut self, cursor: &mut CopyCursor<'_>, final_chunk: bool) -> Result<Option<DataRow>> {
    loop {
      while cursor.data.get(cursor.pos) == Some(&b'\n') {
        cursor.pos += 1;
      }
      if cursor.pos >= cursor.data.len() {
        return Ok(None);
      }
      let rest = &cursor.data[cursor.pos..];
      let ends_stream = match rest.get(2) {
        None => final_chunk,
        Some(b'\n') => true,
        Some(b'\r') => final_chunk || rest.get(3) == Some(&b'\n'),
        _ => false,
      };
      if rest.starts_with(b"\\.") && ends_stream {
        // `\.` on its own line terminates the stream.
        cursor.pos = cursor.data.len();
        return Ok(None);
      }
      if !final_chunk && !self.has_record_end(cursor) {
        return Ok(None);
      }
      let field_li = match self.config.format {
        CopyFormat::Csv => {
          let (field_li, open_quote) = self.csv_row(cursor)?;
          // Reaching the end of the buffer inside a quoted field means the
          // client closed the stream before the record was complete.
          if open_quote {
            return Err(Error::Invalid("unterminated CSV quoted field"));
          }
          field_li
        }
        CopyFormat::Text => self.text_row(cursor)?,
        CopyFormat::Binary => return Err(Error::Unsupported("binary COPY FROM")),
      };
      if self.config.header && !self.header_done {
        self.header_done = true;
        continue;
      }
      if field_li.len() != self.col_ty.len() {
        return Err(Error::Invalid(
          "COPY field count does not match the column list",
        ));
      }
      let mut row = Vec::with_capacity(self.col_ty.len());
      for (field, ty) in field_li.into_iter().zip(self.col_ty.iter()) {
        row.push(parse_field(field, *ty)?);
      }
      return Ok(Some(row));
    }
  }

  /// Whether the unchecked tail contains an unquoted record terminator.
  fn has_record_end(&self, cursor: &CopyCursor<'_>) -> bool {
    if self.config.format == CopyFormat::Text {
      return cursor.data[cursor.pos..].contains(&b'\n');
    }
    let delimiter = self.config.delimiter;
    let quote = self.config.quote;
    let escape = self.config.escape;
    let mut quoted = false;
    let mut field_empty = true;
    let mut was_quoted = false;
    let mut idx = cursor.pos;
    while let Some(&byte) = cursor.data.get(idx) {
      if quoted {
        if byte == escape && escape != quote {
          if matches!(cursor.data.get(idx + 1), Some(&next) if next == quote || next == escape) {
            idx += 1;
          }
        } else if byte == quote {
          if escape == quote && cursor.data.get(idx + 1) == Some(&quote) {
            idx += 1;
          } else {
            quoted = false;
          }
        }
      } else {
        match byte {
          value if value == quote && field_empty && !was_quoted => {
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

  fn text_row(&self, cursor: &mut CopyCursor<'_>) -> Result<Vec<CopyField>> {
    let delimiter = self.config.delimiter;
    let null_str = self.config.null_str.as_str().as_bytes();
    let mut field_li = Vec::new();
    let mut field: Vec<u8> = Vec::new();
    let mut field_start = cursor.pos;
    loop {
      let Some(byte) = cursor.data.get(cursor.pos).copied() else {
        if field_li.is_empty() && cursor.pos == field_start {
          return Ok(field_li);
        }
        let is_null = text_raw_eq(&cursor.data[field_start..cursor.pos], null_str);
        field_li.push(finish_text_field(&mut field, is_null));
        return Ok(field_li);
      };
      cursor.pos += 1;
      match byte {
        b'\n' => {
          let is_null = text_raw_eq(&cursor.data[field_start..cursor.pos - 1], null_str);
          field_li.push(finish_text_field(&mut field, is_null));
          return Ok(field_li);
        }
        b'\r' => {}
        b'\\' => {
          let Some(next) = cursor.data.get(cursor.pos).copied() else {
            field.push(b'\\');
            continue;
          };
          cursor.pos += 1;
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
                let Some(&raw) = cursor.data.get(cursor.pos) else {
                  break;
                };
                let Some(digit) = hex_digit(raw) else {
                  break;
                };
                value = (value << 4) | digit;
                cursor.pos += 1;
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
                let Some(&raw) = cursor.data.get(cursor.pos) else {
                  break;
                };
                if !(b'0'..=b'7').contains(&raw) {
                  break;
                }
                byte = (byte << 3) | u32::from(raw - b'0');
                cursor.pos += 1;
                digit_cnt += 1;
              }
              // PostgreSQL truncates an out-of-range code to one byte.
              field.push((byte & 0xff) as u8);
            }
            other => field.push(other),
          }
        }
        value if value == delimiter => {
          let is_null = text_raw_eq(&cursor.data[field_start..cursor.pos - 1], null_str);
          field_li.push(finish_text_field(&mut field, is_null));
          field_start = cursor.pos;
        }
        value => field.push(value),
      }
    }
  }

  /// Parses one CSV record.
  ///
  /// The returned flag reports whether the buffer ended inside a quoted field,
  /// so the caller can reject an unterminated record. A closed quote only
  /// accepts a delimiter, CR/LF or the end of the buffer.
  fn csv_row(&self, cursor: &mut CopyCursor<'_>) -> Result<(Vec<CopyField>, bool)> {
    let delimiter = self.config.delimiter;
    let quote = self.config.quote;
    let escape = self.config.escape;
    let mut field_li = Vec::new();
    let mut field: Vec<u8> = Vec::new();
    let mut quoted = false;
    let mut was_quoted = false;
    let mut after_quote = false;
    let mut col_idx = 0_usize;
    loop {
      let Some(byte) = cursor.data.get(cursor.pos).copied() else {
        field_li.push(self.finish_csv_field(&mut field, was_quoted, col_idx));
        return Ok((field_li, quoted));
      };
      cursor.pos += 1;
      if quoted {
        if byte == escape && escape != quote {
          match cursor.data.get(cursor.pos).copied() {
            Some(next) if next == quote || next == escape => {
              cursor.pos += 1;
              field.push(next);
            }
            _ => field.push(byte),
          }
        } else if byte == quote {
          if escape == quote && cursor.data.get(cursor.pos) == Some(&quote) {
            cursor.pos += 1;
            field.push(quote);
          } else {
            quoted = false;
            after_quote = true;
          }
        } else {
          field.push(byte);
        }
        continue;
      }
      if after_quote {
        match byte {
          b'\n' => {
            field_li.push(self.finish_csv_field(&mut field, was_quoted, col_idx));
            return Ok((field_li, false));
          }
          b'\r' => {}
          value if value == delimiter => {
            field_li.push(self.finish_csv_field(&mut field, was_quoted, col_idx));
            col_idx += 1;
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
        value if value == quote && field.is_empty() && !was_quoted => {
          quoted = true;
          was_quoted = true;
        }
        b'\n' => {
          field_li.push(self.finish_csv_field(&mut field, was_quoted, col_idx));
          return Ok((field_li, false));
        }
        b'\r' => {}
        value if value == delimiter => {
          field_li.push(self.finish_csv_field(&mut field, was_quoted, col_idx));
          col_idx += 1;
          was_quoted = false;
        }
        value => field.push(value),
      }
    }
  }

  fn finish_csv_field(&self, field: &mut Vec<u8>, was_quoted: bool, col_idx: usize) -> CopyField {
    let is_null = field.as_slice() == self.config.null_str.as_str().as_bytes();
    let force_null = matches!(self.force_null_flag_li.get(col_idx), Some(&true));
    let force_not_null = matches!(self.force_not_null_flag_li.get(col_idx), Some(&true));
    let null = if was_quoted {
      is_null && force_null
    } else {
      is_null && !force_not_null
    };
    if null {
      field.clear();
      return CopyField::Null;
    }
    CopyField::Value(mem_take(field))
  }
}

/// Builds the boolean column lookup table of one `FORCE_*` option.
fn force_flag_li(idx_li: &[u32], col_cnt: usize) -> Vec<bool> {
  let mut len = col_cnt;
  for &idx in idx_li {
    if let Ok(idx) = usize::try_from(idx) {
      len = len.max(idx.saturating_add(1));
    }
  }
  let mut flag_li = vec![false; len];
  for &idx in idx_li {
    if let Ok(idx) = usize::try_from(idx)
      && let Some(flag) = flag_li.get_mut(idx)
    {
      *flag = true;
    }
  }
  flag_li
}

fn finish_text_field(field: &mut Vec<u8>, is_null: bool) -> CopyField {
  if is_null {
    field.clear();
    return CopyField::Null;
  }
  CopyField::Value(mem_take(field))
}

/// Compares one raw text field to the `NULL` token ignoring CR, which the
/// text parser strips as a line-ending byte.
fn text_raw_eq(raw: &[u8], null_str: &[u8]) -> bool {
  if raw.len() == null_str.len() {
    return raw == null_str;
  }
  if raw.len() < null_str.len() || !raw.contains(&b'\r') {
    return false;
  }
  raw
    .iter()
    .copied()
    .filter(|&byte| byte != b'\r')
    .eq(null_str.iter().copied())
}
