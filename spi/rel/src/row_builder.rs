//! Reusable row builder for self-contained and schema-validated SPI rows.

use anydb_spi_type::{ColId, ColSchema, Datum, RowKeyAad};

use crate::{
  codec::{PendingSelfCol, SelfRowFinalizeSpec, finalize_self_contained_row},
  codec_wire::{
    FLAG_DENSE_IDS, ROW_VERSION, TAG_NULL, append_row_trailer, default_row_aad, write_compact_datum,
  },
  error::{RelErr, RelResult},
};

/// Reusable encoder target for [`crate::RelRow`].
pub struct RowBuilder<'a> {
  buf: &'a mut Vec<u8>,
  start_off: usize,
  expected: usize,
  schema: &'static [ColSchema],
  cols: Vec<PendingSelfCol>,
  has_null: bool,
  dense_ids: bool,
  max_id: u32,
  aad: RowKeyAad<'a>,
  begin_err: Option<RelErr>,
}

impl<'a> RowBuilder<'a> {
  /// Wraps a mutable byte buffer.
  #[inline]
  pub fn new(buf: &'a mut Vec<u8>) -> Self {
    Self::new_with_aad(buf, default_row_aad())
  }

  /// Wraps a mutable byte buffer with an explicit AAD bound by the checksum trailer.
  #[inline]
  pub fn new_with_aad(buf: &'a mut Vec<u8>, aad: RowKeyAad<'a>) -> Self {
    Self {
      buf,
      start_off: 0,
      expected: 0,
      schema: &[],
      cols: Vec::new(),
      has_null: false,
      dense_ids: true,
      max_id: 0,
      aad,
      begin_err: None,
    }
  }

  /// Starts one compact O(1) self-contained row with `col_count` columns.
  #[inline]
  pub fn start_row(&mut self, col_count: u32) {
    self.begin_err = self.begin(col_count as usize, &[]).err();
  }

  /// Starts one compact O(1) self-contained row and propagates trailer errors.
  #[inline]
  pub fn try_start_row(&mut self, col_count: u32) -> RelResult<()> {
    self.begin(col_count as usize, &[])
  }

  /// Starts a static row with validation driven by the column declarations.
  #[inline]
  pub fn start_schema(&mut self, schema: &'static [ColSchema]) {
    self.begin_err = self.begin(schema.len(), schema).err();
  }

  /// Starts a static row with schema validation and propagates trailer errors.
  #[inline]
  pub fn try_start_schema(&mut self, schema: &'static [ColSchema]) -> RelResult<()> {
    self.begin(schema.len(), schema)
  }

  /// Returns any deferred initialization error from [`Self::start_row`] or [`Self::start_schema`].
  #[inline]
  pub fn finish(&mut self) -> RelResult<()> {
    if let Some(err) = self.begin_err.take() {
      return Err(err);
    }
    Ok(())
  }

  fn begin(&mut self, col_count: usize, schema: &'static [ColSchema]) -> RelResult<()> {
    self.start_off = self.buf.len();
    self.schema = schema;
    self.expected = col_count;
    self.cols.clear();
    self.cols.reserve(self.expected);
    self.has_null = false;
    self.dense_ids = true;
    self.max_id = 0;
    self.begin_err = None;
    if col_count == 0 {
      self.buf.push(ROW_VERSION | FLAG_DENSE_IDS);
      self.buf.push(0);
      if let Err(err) = append_row_trailer(self.buf, self.start_off, self.aad) {
        self.buf.truncate(self.start_off);
        return Err(err.into());
      }
    } else {
      self.buf.reserve(4 + self.expected * 12);
    }
    Ok(())
  }

  /// Appends one `(ColId, Datum)` pair in compact O(1) row format.
  ///
  /// Rolls back any bytes written for this column if encoding fails.
  #[inline]
  pub fn push_col(&mut self, col_id: ColId, datum: Datum<'_>) -> RelResult<()> {
    if let Some(err) = self.begin_err.take() {
      return Err(err);
    }
    if !self.schema.is_empty() {
      let col = self
        .schema
        .get(self.cols.len())
        .filter(|col| col.col_id == col_id)
        .ok_or_else(|| RelErr::TypeMismatch("static row column order mismatch".into()))?;
      col.validate_value(datum)?;
    }
    let val_start = self.buf.len();
    let tag = match write_compact_datum(self.buf, datum) {
      Ok(tag) => tag,
      Err(err) => {
        self.buf.truncate(val_start);
        return Err(err.into());
      }
    };
    let raw_id = col_id.get();
    if raw_id as usize != self.cols.len() + 1 {
      self.dense_ids = false;
    }
    self.max_id = self.max_id.max(raw_id);
    if tag == TAG_NULL {
      self.has_null = true;
    }
    self.cols.push(PendingSelfCol {
      col_id: raw_id,
      tag,
      end_off: self.buf.len() - self.start_off,
    });
    if self.cols.len() == self.expected
      && let Err(err) = finalize_self_contained_row(
        self.buf,
        SelfRowFinalizeSpec::new(
          self.start_off,
          &self.cols,
          self.has_null,
          self.dense_ids,
          self.max_id,
          self.aad,
        ),
      )
    {
      self.buf.truncate(self.start_off);
      return Err(err.into());
    }
    Ok(())
  }

  /// Truncates the backing byte buffer to `len` (used to discard partial rows on failure).
  #[inline]
  pub fn truncate(&mut self, len: usize) {
    self.buf.truncate(len);
  }

  /// Mutable access to the backing byte buffer.
  #[inline]
  pub fn as_mut_vec(&mut self) -> &mut Vec<u8> {
    self.buf
  }

  /// Borrows the encoded bytes built so far.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    self.buf.as_slice()
  }

  /// Current byte length.
  #[inline]
  pub fn len(&self) -> usize {
    self.buf.len()
  }

  /// Whether no bytes have been written.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.buf.is_empty()
  }
}
