use core::cell::Cell;
use std::borrow::Cow;

use anydb_catalog::GeneratedKind;
use anydb_plan::ir::{CopyConfig, CopyFormat};
use pg_copy_wire::{TextCopyDecoder, TextCopyOpt, TextRowBuf};
use record_boundary::Scanner;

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
pub struct CopyFromExec<B: KvStore> {
  store: TableStore,
  txn: SqlTxnHandle<B>,
  cfg: CopyCfg,
  config: CopyConfig,
  check: Option<Predicate>,
  flush: bool,
  /// Whether an earlier batch of this executor was flushed to the pipeline.
  flushed_any: Cell<bool>,
  /// Whether the overlay may still hold prewrite assertions.
  assertion_pending: Cell<bool>,
}

impl<B: KvStore> CopyFromExec<B> {
  /// Creates a `COPY FROM` executor.
  pub fn new(store: TableStore, txn: SqlTxnHandle<B>, cfg: CopyCfg, format: CopyFormat) -> Self {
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
    let mut exec = InsertExec::new(store, self.txn.clone(), input, cfg)?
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
      ctx.checkpoint().await?;
      let txn = self.txn.lease().map_err(Error::from)?;
      !unprobed && self.pipeline_batch(&txn, row_cnt, probe_force)
    };
    if pipelined {
      ctx.checkpoint().await?;
      let mut txn = self.txn.lease().map_err(Error::from)?;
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

/// Incremental text/CSV parser state.
///
/// Framing, escaping, `NULL` handling and `FORCE_NULL`/`FORCE_NOT_NULL`
/// semantics are delegated to [`pg_copy_wire`]. The state holds no input
/// buffer, so a streaming session reuses one instance across every
/// `CopyData` payload instead of rebuilding it.
pub struct CopyParser<'a> {
  config: Cow<'a, CopyConfig>,
  col_ty: Cow<'a, [SqlType]>,
  header_done: bool,
  ended: bool,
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
    Self {
      config,
      col_ty,
      header_done: false,
      ended: false,
    }
  }

  /// Wire format parsed by this instance.
  #[inline]
  pub fn format(&self) -> CopyFormat {
    self.config.format
  }

  /// Whether a standalone backslash-dot record ended this stream.
  pub const fn ended(&self) -> bool {
    self.ended
  }

  /// Target column types in input order.
  #[inline]
  pub fn col_ty(&self) -> &[SqlType] {
    &self.col_ty
  }

  /// Returns the next complete record and leaves a partial trailing record
  /// unconsumed.
  pub fn next_row(&mut self, data: &[u8], pos: &mut usize) -> Result<Option<DataRow>> {
    self.step(data, pos, false)
  }

  /// Returns the next record, accepting the end of the buffer as a terminator.
  ///
  /// The caller uses this once the peer signalled `CopyDone`, so a final row
  /// without a trailing newline is still decoded.
  pub fn next_row_final(&mut self, data: &[u8], pos: &mut usize) -> Result<Option<DataRow>> {
    self.step(data, pos, true)
  }

  fn step(&mut self, data: &[u8], pos: &mut usize, final_chunk: bool) -> Result<Option<DataRow>> {
    if self.ended {
      *pos = data.len();
      return Ok(None);
    }
    if self.config.format == CopyFormat::Binary {
      return Err(Error::Unsupported("binary COPY FROM"));
    }
    loop {
      while data.get(*pos) == Some(&b'\n') {
        *pos += 1;
      }
      if *pos >= data.len() {
        return Ok(None);
      }
      let rest = &data[*pos..];
      if self.config.format == CopyFormat::Csv && self.csv_end_marker(rest, final_chunk) {
        self.ended = true;
        *pos = data.len();
        return Ok(None);
      }
      let mut decoder = self.decoder();
      let mut row_buf = TextRowBuf::new();
      let got = if final_chunk {
        decoder.next_record_final_buf_into(rest, &mut row_buf)
      } else {
        decoder.next_record_buf_into(rest, &mut row_buf)
      }
      .map_err(copy_wire_error)?;
      if decoder.ended() {
        self.ended = true;
        *pos = data.len();
        return Ok(None);
      }
      if !got {
        return Ok(None);
      }
      *pos += decoder.consumed();
      if self.config.header && !self.header_done {
        self.header_done = true;
        continue;
      }
      if row_buf.len() != self.col_ty.len() {
        return Err(Error::Invalid(
          "COPY field count does not match the column list",
        ));
      }
      let mut row = Vec::with_capacity(self.col_ty.len());
      for (idx, ty) in self.col_ty.iter().enumerate() {
        row.push(parse_field(row_buf.field(idx), *ty)?);
      }
      return Ok(Some(row));
    }
  }

  /// Construct a scanner for text or CSV. Binary COPY uses length-prefixed fields.
  pub fn record_scanner(config: &CopyConfig) -> Option<Scanner> {
    match config.format {
      CopyFormat::Text => Some(Scanner::text(b'\\')),
      CopyFormat::Csv => Some(Scanner::csv(config.delimiter, config.quote, config.escape)),
      CopyFormat::Binary => None,
    }
  }

  /// Builds the `pg_copy_wire` decoder for the configured text or CSV dialect.
  fn decoder(&self) -> TextCopyDecoder {
    let opt = TextCopyOpt {
      csv: self.config.format == CopyFormat::Csv,
      delimiter: self.config.delimiter,
      null_bytes: self.config.null_str.as_str().as_bytes(),
      quote: self.config.quote,
      escape: self.config.escape,
      header: false,
    };
    let mut decoder = TextCopyDecoder::new(opt);
    if !self.config.force_null_idx_li.is_empty() {
      decoder = decoder.with_force_null(&self.config.force_null_idx_li);
    }
    if !self.config.force_not_null_idx_li.is_empty() {
      decoder = decoder.with_force_not_null(&self.config.force_not_null_idx_li);
    }
    decoder
  }

  /// Whether the CSV record at `rest` is a standalone `\.` end marker.
  ///
  /// [`pg_copy_wire::TextCopyDecoder`] recognizes the marker in text mode only;
  /// CSV keeps the legacy executor behavior of ending the stream on it too.
  fn csv_end_marker(&self, rest: &[u8], final_chunk: bool) -> bool {
    if !rest.starts_with(b"\\.") {
      return false;
    }
    let mut scanner = Scanner::csv(self.config.delimiter, self.config.quote, self.config.escape);
    let end = match scanner.feed(rest) {
      Some(end) => end,
      None if final_chunk => rest.len(),
      None => return false,
    };
    let record = &rest[..end];
    let body = if let Some(stripped) = record.strip_suffix(b"\n") {
      stripped
    } else {
      record
    };
    body == b"\\." || body == b"\\.\r"
  }
}

/// Maps a `pg_copy_wire` decode failure to an executor error.
fn copy_wire_error(err: pg_copy_wire::Error) -> Error {
  Error::Invalid(match err {
    pg_copy_wire::Error::UnterminatedQuote => "unterminated CSV quoted field",
    pg_copy_wire::Error::DataAfterClosingQuote => "CSV field has data after the closing quote",
    _ => "COPY record is invalid",
  })
}
