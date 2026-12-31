//! Static description of one index and its key/value codec.
//!
//! Unique integer handles store eight raw big-endian bytes, unique common
//! handles store the versioned clustered value, and non-unique entries append
//! `[INT_TAG, handle]` (or the common memcomparable handle) to the key.
//! PostgreSQL `NULLS DISTINCT` is implemented with `any_col_is_null`: any
//! `NULL` key column demotes the entry to non-unique and appends the handle,
//! while `NULLS NOT DISTINCT` keeps the
//! strict key and enforces uniqueness across `NULL` groups.

#[cfg(not(feature = "expr-index"))]
use core::convert::Infallible;

use anydb_base::{ColId, Datum, HandleKind, IndexId, KeyRange, OrgId};
use anydb_catalog::{IndexKeyAttr, IndexMeta};
use anydb_spi_rel::IndexState;
use anydb_tuple::{CLUSTERED_NON_UNIQUE_INDEX_VALUE, NON_UNIQUE_INDEX_VALUE};

#[cfg(feature = "expr-index")]
use crate::expr::ExprPlan;
use crate::{
  error::{Error, Result},
  key::{
    Handle, HandleRef, IndexEntry, IndexKeyBuf, LOCAL_INCLUDE_TAG,
    LOCAL_UNIQUE_INCLUDE_COMMON_HEAD_LEN, LOCAL_UNIQUE_INCLUDE_INT_HEAD_LEN,
    LOCAL_UNIQUE_INCLUDE_TAG, ScalarValue, decode_covering_key_into, decode_covering_value_into,
    decode_index_tail, decode_index_tail_ref, decode_key_datum_li, decode_value_datum_li,
    encode_key_col_into, encode_unique_value, encode_value_datum, parse_entry_value, skip_key_cols,
    validate_include_value, validate_index_tail,
  },
  row::RowView,
  spec_layout::{IndexLayoutState, opt_datum_same_repr},
};

/// Decoded view of one entry, enough for an index-only local scan.
#[derive(Debug, Clone, PartialEq)]
pub struct DecodedIndexEntry {
  /// Decoded key columns.
  pub key_li: Vec<ScalarValue>,
  /// Decoded `INCLUDE` columns in declaration order.
  pub include_li: Vec<ScalarValue>,
  /// Physical handle.
  pub handle: Handle,
}

/// Everything maintenance needs to know about one index.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexSpec {
  /// Immutable validated identity, prefix and range.
  layout: IndexLayoutState,
  /// Table row-handle form, used to decode the handle tail of an entry.
  handle_kind: HandleKind,
  /// Key columns, used when no expression key is present.
  pub key_col_li: Vec<ColId>,
  /// Optional collation and operator class qualifiers aligned with
  /// `key_col_li`; empty when every key column uses its default.
  pub key_attr_li: Vec<IndexKeyAttr>,
  /// Non-key `INCLUDE` columns.
  pub include_col_li: Vec<ColId>,
  /// Whether the index enforces uniqueness.
  pub unique: bool,
  /// Whether `NULL` compares equal inside the unique constraint.
  pub nulls_not_distinct: bool,
  /// Online lifecycle state.
  pub state: IndexState,
  /// Compiled partial predicate.
  #[cfg(feature = "expr-index")]
  pub pred: Option<ExprPlan>,
  /// Compiled expression key.
  #[cfg(feature = "expr-index")]
  pub expr: Option<ExprPlan>,
}

impl Eq for IndexSpec {}

impl IndexSpec {
  /// Builds a plain index with no predicate and no expression.
  pub fn new(org_id: OrgId, phys_table_id: i64, index_id: IndexId, key_col_li: Vec<ColId>) -> Self {
    Self {
      layout: IndexLayoutState::new(org_id, phys_table_id, index_id),
      handle_kind: HandleKind::IntHandle,
      key_col_li,
      key_attr_li: Vec::new(),
      include_col_li: Vec::new(),
      unique: false,
      nulls_not_distinct: false,
      state: IndexState::Public,
      #[cfg(feature = "expr-index")]
      pred: None,
      #[cfg(feature = "expr-index")]
      expr: None,
    }
  }

  /// Org owning the table.
  #[inline]
  pub const fn org_id(&self) -> OrgId {
    self.layout.org_id()
  }

  /// Physical table id.
  #[inline]
  pub const fn phys_table_id(&self) -> i64 {
    self.layout.phys_table_id()
  }

  /// Index identifier.
  #[inline]
  pub const fn index_id(&self) -> IndexId {
    self.layout.index_id()
  }

  /// Table row-handle form.
  #[inline]
  pub const fn handle_kind(&self) -> HandleKind {
    self.handle_kind
  }

  /// Rebuilds this specification for a new physical target without mutating `self`.
  pub fn retarget(&self, phys_table_id: i64, index_id: IndexId) -> Result<Self> {
    let layout = IndexLayoutState::try_new(self.org_id(), phys_table_id, index_id)?;
    let mut rebuilt = self.clone();
    rebuilt.layout = layout;
    Ok(rebuilt)
  }

  /// Rebuilds this specification against a different physical table id.
  pub fn with_phys_table_id(&self, phys_table_id: i64) -> Result<Self> {
    self.retarget(phys_table_id, self.index_id())
  }

  /// Rebuilds this specification against a different index id.
  pub fn with_index_id(&self, index_id: IndexId) -> Result<Self> {
    self.retarget(self.phys_table_id(), index_id)
  }

  /// Shared immutable key prefix built once with the layout.
  #[inline]
  fn cached_prefix(&self) -> Result<&[u8]> {
    self.layout.validated().map(|layout| layout.prefix())
  }

  /// Writes the immutable key prefix into `out`.
  #[inline]
  pub fn prefix_into(&self, out: &mut IndexKeyBuf) -> Result<()> {
    out.extend_from_slice(self.cached_prefix()?);
    Ok(())
  }

  /// Builds a specification from catalog metadata and compiled expressions.
  ///
  /// `IndexMeta` carries every B-tree attribute the local index codec needs.
  #[cfg(feature = "expr-index")]
  pub fn from_meta(
    org_id: OrgId,
    phys_table_id: i64,
    meta: &IndexMeta,
    pred: Option<ExprPlan>,
    expr: Option<ExprPlan>,
  ) -> Result<Self> {
    if meta.pred_raw.is_some() && pred.is_none() {
      return Err(Error::InvalidSpec("partial predicate was not compiled"));
    }
    if meta.expr_raw.is_some() && expr.is_none() {
      return Err(Error::InvalidSpec("expression key was not compiled"));
    }
    if meta.expr_raw.is_none() && meta.key_col_li.is_empty() {
      return Err(Error::InvalidSpec("index has no key columns"));
    }
    let layout = IndexLayoutState::try_new(org_id, phys_table_id, meta.index_id)?;
    let spec = Self {
      layout,
      handle_kind: HandleKind::IntHandle,
      key_col_li: meta.key_col_li.clone(),
      key_attr_li: meta.key_attr_li.clone(),
      include_col_li: meta.include_col_li.clone(),
      unique: meta.unique,
      nulls_not_distinct: meta.nulls_not_distinct,
      state: meta.state,
      pred,
      expr,
    };
    spec.validate()?;
    Ok(spec)
  }

  /// Builds a specification from catalog metadata.
  ///
  /// Without the `expr-index` feature, persisted expression payloads are
  /// rejected instead of being silently dropped.
  #[cfg(not(feature = "expr-index"))]
  pub fn from_meta(
    org_id: OrgId,
    phys_table_id: i64,
    meta: &IndexMeta,
    pred: Option<Infallible>,
    expr: Option<Infallible>,
  ) -> Result<Self> {
    if pred.is_some() || expr.is_some() {
      return Err(Error::ExprUnsupported);
    }
    if meta.pred_raw.is_some() || meta.expr_raw.is_some() {
      return Err(Error::ExprUnsupported);
    }
    if meta.key_col_li.is_empty() {
      return Err(Error::InvalidSpec("index has no key columns"));
    }
    let layout = IndexLayoutState::try_new(org_id, phys_table_id, meta.index_id)?;
    let spec = Self {
      layout,
      handle_kind: HandleKind::IntHandle,
      key_col_li: meta.key_col_li.clone(),
      key_attr_li: meta.key_attr_li.clone(),
      include_col_li: meta.include_col_li.clone(),
      unique: meta.unique,
      nulls_not_distinct: meta.nulls_not_distinct,
      state: meta.state,
    };
    spec.validate()?;
    Ok(spec)
  }

  /// Sets the lifecycle state.
  #[inline]
  pub fn with_state(mut self, state: IndexState) -> Self {
    self.state = state;
    self
  }

  /// Sets the table row-handle form.
  #[inline]
  pub fn with_handle_kind(mut self, handle_kind: HandleKind) -> Self {
    self.handle_kind = handle_kind;
    self
  }

  /// Sets `INCLUDE` columns.
  #[inline]
  pub fn with_include(mut self, include_col_li: Vec<ColId>) -> Self {
    self.include_col_li = include_col_li;
    self
  }

  /// Marks the index unique.
  #[inline]
  pub fn with_unique(mut self, unique: bool) -> Self {
    self.unique = unique;
    self
  }

  /// Selects `NULLS NOT DISTINCT`.
  #[inline]
  pub fn with_nulls_not_distinct(mut self, value: bool) -> Self {
    self.nulls_not_distinct = value;
    self
  }

  /// Attaches a compiled partial predicate.
  #[cfg(feature = "expr-index")]
  #[inline]
  pub fn with_predicate(mut self, pred: ExprPlan) -> Self {
    self.pred = Some(pred);
    self
  }

  /// Attaches a compiled expression key.
  #[cfg(feature = "expr-index")]
  #[inline]
  pub fn with_expression(mut self, expr: ExprPlan) -> Self {
    self.expr = Some(expr);
    self
  }

  /// Rejects a specification the writer cannot maintain.
  pub fn validate(&self) -> Result<()> {
    let _ = self.layout.validated()?;
    if !self.key_attr_li.is_empty() && self.key_attr_li.len() != self.key_col_li.len() {
      return Err(Error::InvalidSpec(
        "index key attribute count does not match key columns",
      ));
    }
    #[cfg(feature = "expr-index")]
    {
      match (&self.expr, self.key_col_li.is_empty()) {
        (Some(_), false) => {
          return Err(Error::InvalidSpec(
            "an index cannot mix an expression key with key columns",
          ));
        }
        (Some(_), true) => {
          if !self.key_attr_li.is_empty() {
            return Err(Error::InvalidSpec(
              "an expression index cannot carry key attributes",
            ));
          }
        }
        (None, true) => return Err(Error::InvalidSpec("index has no key columns")),
        _ => {}
      }
      if let Some(pred) = &self.pred {
        pred.validate()?;
      }
      if let Some(expr) = &self.expr {
        expr.validate()?;
      }
    }
    #[cfg(not(feature = "expr-index"))]
    if self.key_col_li.is_empty() {
      return Err(Error::InvalidSpec("index has no key columns"));
    }
    Ok(())
  }

  /// Whether the optimizer may use the index.
  #[inline]
  pub const fn is_public(&self) -> bool {
    self.state.is_public()
  }

  /// Every column the index reads from a row, deduplicated.
  ///
  /// Backfill and maintenance use this to project only the columns the index
  /// actually needs instead of decoding the full relation.
  pub fn referenced_col_li(&self) -> Vec<ColId> {
    let mut out: Vec<ColId> = Vec::new();
    let mut push = |col_id: ColId| {
      if !out.contains(&col_id) {
        out.push(col_id);
      }
    };
    for &col_id in &self.key_col_li {
      push(col_id);
    }
    for &col_id in &self.include_col_li {
      push(col_id);
    }
    #[cfg(feature = "expr-index")]
    if let Some(pred) = &self.pred {
      for &col_id in pred.referenced_col_li() {
        push(col_id);
      }
    }
    #[cfg(feature = "expr-index")]
    if let Some(expr) = &self.expr {
      for &col_id in expr.referenced_col_li() {
        push(col_id);
      }
    }
    out
  }

  /// Prefix covering every entry of this index.
  pub fn prefix(&self) -> Result<Vec<u8>> {
    self.cached_prefix().map(<[u8]>::to_vec)
  }

  /// Half-open range covering every entry of this index.
  pub fn range(&self) -> Result<KeyRange> {
    self.layout.validated().map(|layout| layout.range().clone())
  }

  /// Number of comparable key columns stored by one entry.
  #[inline]
  pub fn key_column_cnt(&self) -> usize {
    #[cfg(feature = "expr-index")]
    if self.expr.is_some() {
      return 1;
    }
    self.key_col_li.len()
  }

  /// Encoded prefix for an equality probe on the leading key columns.
  ///
  /// Returns `None` when any probe value is `NULL`, because SQL equality never
  /// matches `NULL`; the caller then returns no rows instead of scanning the
  /// index. An empty probe or a probe wider than the key is rejected, so an
  /// equality lookup can never degrade into a full index scan.
  pub fn equality_prefix(&self, value_li: &[Datum<'_>]) -> Result<Option<Vec<u8>>> {
    let mut out = IndexKeyBuf::new();
    Ok(
      self
        .equality_prefix_into(value_li, &mut out)?
        .then(|| out.into_vec()),
    )
  }

  /// Writes one equality prefix into a reusable stack buffer.
  ///
  /// Returns whether the probe can match; `out` is empty when it cannot.
  pub(crate) fn equality_prefix_into(
    &self,
    value_li: &[Datum<'_>],
    out: &mut IndexKeyBuf,
  ) -> Result<bool> {
    out.clear();
    if value_li.is_empty() {
      return Err(Error::InvalidSpec(
        "equality probe requires at least one key column",
      ));
    }
    if value_li.len() > self.key_column_cnt() {
      return Err(Error::InvalidSpec(
        "equality probe exceeds the index key width",
      ));
    }
    if value_li.iter().any(|value| value.is_null()) {
      return Ok(false);
    }
    out.extend_from_slice(self.cached_prefix()?);
    for value in value_li {
      encode_key_col_into(*value, out)?;
    }
    Ok(true)
  }

  /// Half-open range covering exactly the entries of one equality probe.
  pub fn equality_range(&self, value_li: &[Datum<'_>]) -> Result<Option<KeyRange>> {
    Ok(
      self
        .equality_prefix(value_li)?
        .map(|prefix| KeyRange::prefix_range(&prefix)),
    )
  }

  /// Whether the row passes the partial predicate.
  pub fn admits(&self, row: &impl RowView) -> Result<bool> {
    #[cfg(feature = "expr-index")]
    if let Some(pred) = &self.pred {
      return pred.matches(row);
    }
    #[cfg(not(feature = "expr-index"))]
    let _ = row;
    Ok(true)
  }

  /// Whether every column this index reads is identical between two rows.
  ///
  /// An update that leaves these columns unchanged cannot alter any entry of
  /// this index, so maintenance can skip both entry encodings.
  pub fn is_untouched(&self, old: &impl RowView, new: &impl RowView) -> bool {
    let base_untouched = self
      .key_col_li
      .iter()
      .chain(self.include_col_li.iter())
      .all(|col_id| opt_datum_same_repr(old.get(*col_id), new.get(*col_id)));
    if !base_untouched {
      return false;
    }
    #[cfg(feature = "expr-index")]
    for col_id in self
      .pred
      .iter()
      .flat_map(|pred| pred.referenced_col_li())
      .chain(self.expr.iter().flat_map(|expr| expr.referenced_col_li()))
    {
      if !opt_datum_same_repr(old.get(*col_id), new.get(*col_id)) {
        return false;
      }
    }
    true
  }

  /// Encodes key columns into `out` and reports whether any column is `NULL`.
  fn encode_key_col_li(&self, row: &impl RowView, out: &mut IndexKeyBuf) -> Result<bool> {
    #[cfg(feature = "expr-index")]
    if let Some(expr) = &self.expr {
      return expr.eval_with(row, |datum| {
        let any_null = datum.is_null();
        encode_key_col_into(datum, out)?;
        Ok(any_null)
      });
    }
    let mut any_null = false;
    for &col_id in &self.key_col_li {
      let value = row.get(col_id).ok_or(Error::MissingColumn(col_id))?;
      let datum = value.as_datum();
      any_null |= datum.is_null();
      encode_key_col_into(datum, out)?;
    }
    Ok(any_null)
  }

  /// Appends the `INCLUDE` payload of one row to `out`.
  fn encode_include(&self, row: &impl RowView, out: &mut Vec<u8>) -> Result<()> {
    for &col_id in &self.include_col_li {
      let value = row.get(col_id).ok_or(Error::MissingColumn(col_id))?;
      encode_value_datum(value.as_datum(), out)?;
    }
    Ok(())
  }

  /// Encodes one index entry, or `None` when the partial predicate rejects it.
  pub fn entry(&self, row: &impl RowView, handle: &Handle) -> Result<Option<IndexEntry>> {
    self.encode_entry(row, handle)
  }

  /// Encodes one index entry.
  fn encode_entry(&self, row: &impl RowView, handle: &Handle) -> Result<Option<IndexEntry>> {
    let Some((key_buf, layout)) = self.encode_key(row, handle)? else {
      return Ok(None);
    };
    let has_include = !self.include_col_li.is_empty();
    let value = if layout.strict_unique {
      if has_include {
        let mut value = match (self.handle_kind, handle) {
          (HandleKind::IntHandle, Handle::Int(val)) => {
            let mut buf = Vec::with_capacity(LOCAL_UNIQUE_INCLUDE_INT_HEAD_LEN + 16);
            buf.push(LOCAL_UNIQUE_INCLUDE_TAG);
            buf.extend_from_slice(&val.to_be_bytes());
            buf
          }
          (HandleKind::CommonHandle, Handle::Common(raw)) => {
            if raw.is_empty() {
              return Err(Error::CorruptEntry("empty common handle"));
            }
            let len = u16::try_from(raw.len()).map_err(|_| Error::IdOverflow)?;
            let mut buf = Vec::with_capacity(LOCAL_UNIQUE_INCLUDE_COMMON_HEAD_LEN + raw.len() + 16);
            buf.push(LOCAL_UNIQUE_INCLUDE_TAG);
            buf.extend_from_slice(&len.to_le_bytes());
            buf.extend_from_slice(raw);
            buf
          }
          _ => return Err(Error::CorruptEntry("handle kind mismatch")),
        };
        self.encode_include(row, &mut value)?;
        value
      } else {
        match (self.handle_kind, handle) {
          (HandleKind::IntHandle, Handle::Int(_))
          | (HandleKind::CommonHandle, Handle::Common(_)) => encode_unique_value(handle)?,
          _ => return Err(Error::CorruptEntry("handle kind mismatch")),
        }
      }
    } else if has_include {
      let mut value = Vec::with_capacity(1 + 16);
      value.push(LOCAL_INCLUDE_TAG);
      self.encode_include(row, &mut value)?;
      value
    } else {
      non_unique_index_value(self.handle_kind).to_vec()
    };
    Ok(Some(IndexEntry {
      key: key_buf.into_vec(),
      value,
    }))
  }

  /// Encodes the key of one row without building its value.
  ///
  /// A covering index therefore never requires the `INCLUDE` columns to be
  /// present when only the key is needed (for example a delete).
  pub fn key_of(&self, row: &impl RowView, handle: &Handle) -> Result<Option<Vec<u8>>> {
    Ok(
      self
        .encode_key(row, handle)?
        .map(|(key_buf, _)| key_buf.into_vec()),
    )
  }

  /// Decides whether one entry appends the handle tail and whether its value
  /// enforces uniqueness.
  ///
  /// Both decisions come from the same declaration and the same key `NULL`
  /// observation, so the key and value encoders can never drift apart.
  fn entry_layout(&self, any_null: bool) -> EntryLayout {
    let demoted = any_null && !self.nulls_not_distinct;
    EntryLayout {
      append_handle: !self.unique || demoted,
      strict_unique: self.unique && !demoted,
    }
  }

  /// Encodes the shared key body and its layout for one row.
  fn encode_key(
    &self,
    row: &impl RowView,
    handle: &Handle,
  ) -> Result<Option<(IndexKeyBuf, EntryLayout)>> {
    if !self.admits(row)? {
      return Ok(None);
    }
    let mut key_buf = IndexKeyBuf::new();
    key_buf.extend_from_slice(self.cached_prefix()?);
    let any_null = self.encode_key_col_li(row, &mut key_buf)?;
    let layout = self.entry_layout(any_null);
    if layout.append_handle {
      handle.write_index_tail(&mut key_buf);
    }
    Ok(Some((key_buf, layout)))
  }

  /// Validates key attributes and strips this index prefix from `key`.
  fn entry_body<'a>(&self, key: &'a [u8]) -> Result<&'a [u8]> {
    if !self.key_attr_li.is_empty() && self.key_attr_li.len() != self.key_col_li.len() {
      return Err(Error::InvalidSpec(
        "index key attribute count does not match key columns",
      ));
    }
    key
      .strip_prefix(self.cached_prefix()?)
      .ok_or(Error::CorruptEntry("entry is outside the index prefix"))
  }

  /// Whether one persisted entry value still enforces uniqueness.
  ///
  /// The declared layout selects the expected encoding before any byte is
  /// compared: a unique entry with `INCLUDE` is strict only behind
  /// `LOCAL_UNIQUE_INCLUDE_TAG`, and a unique entry without `INCLUDE` is
  /// strict only when it validates as a unique handle value. A demoted
  /// `NULLS DISTINCT` entry must match the non-unique value layout. The first
  /// byte never selects the format, and a legacy partition frame is never
  /// decoded as another layout.
  pub fn value_is_strict_unique(&self, value: &[u8]) -> Result<bool> {
    if !self.unique {
      return Ok(false);
    }
    let has_include = !self.include_col_li.is_empty();
    let demoted = if self.nulls_not_distinct {
      false
    } else if has_include {
      match value.first().copied() {
        Some(LOCAL_UNIQUE_INCLUDE_TAG) => false,
        Some(LOCAL_INCLUDE_TAG) => true,
        _ => return Err(Error::CorruptEntry("unique include value tag")),
      }
    } else {
      value == non_unique_index_value(self.handle_kind)
    };
    let (_, include_raw) = parse_entry_value(true, has_include, self.handle_kind, value, demoted)?;
    if let Some(raw) = include_raw {
      validate_include_value(raw, self.include_col_li.len())?;
    }
    Ok(!demoted)
  }

  /// Decodes one entry into key columns, `INCLUDE` columns and its handle.
  pub fn decode(&self, entry: &IndexEntry) -> Result<DecodedIndexEntry> {
    let mut tail = self.entry_body(&entry.key)?;
    let key_li = decode_key_datum_li(&mut tail, self.key_column_cnt())?;
    let any_null = key_li
      .iter()
      .any(|value| matches!(value, ScalarValue::Null));
    let layout = self.entry_layout(any_null);
    let has_tail = !tail.is_empty();
    if has_tail != layout.append_handle {
      return Err(Error::CorruptEntry(if has_tail {
        "unique entry carries an unexpected handle tail"
      } else {
        "entry is missing expected handle tail"
      }));
    }
    let tail_handle = has_tail
      .then(|| decode_index_tail(tail, self.handle_kind))
      .transpose()?;
    let (value_handle, include_raw) = parse_entry_value(
      self.unique,
      !self.include_col_li.is_empty(),
      self.handle_kind,
      &entry.value,
      has_tail,
    )?;
    let handle = match (tail_handle, value_handle) {
      (Some(handle), None) => handle,
      (None, Some(handle_ref)) => handle_ref.to_owned_handle(),
      _ => return Err(Error::CorruptEntry("entry handle layout mismatch")),
    };
    let include_li = include_raw.map_or_else(|| Ok(Vec::new()), |raw| decode_include(self, raw))?;
    Ok(DecodedIndexEntry {
      key_li,
      include_li,
      handle,
    })
  }

  /// Extracts the handle from raw index entry bytes without allocating.
  pub fn decode_handle_ref<'a>(&self, key: &'a [u8], value: &'a [u8]) -> Result<HandleRef<'a>> {
    let body = self.entry_body(key)?;
    let (any_null, tail) = skip_key_cols(body, self.key_column_cnt())?;
    let layout = self.entry_layout(any_null);
    let has_tail = !tail.is_empty();
    if has_tail != layout.append_handle {
      return Err(Error::CorruptEntry(if has_tail {
        "unique entry carries an unexpected handle tail"
      } else {
        "entry is missing expected handle tail"
      }));
    }
    let tail_handle = has_tail
      .then(|| decode_index_tail_ref(tail, self.handle_kind))
      .transpose()?;
    let (value_handle, _) = parse_entry_value(
      self.unique,
      !self.include_col_li.is_empty(),
      self.handle_kind,
      value,
      has_tail,
    )?;
    match (tail_handle, value_handle) {
      (Some(handle), None) | (None, Some(handle)) => Ok(handle),
      _ => Err(Error::CorruptEntry("entry handle layout mismatch")),
    }
  }

  /// Decodes only requested `(key_pos_li, include_pos_li)` from raw KV bytes.
  ///
  /// Unrequested columns and handles are structurally validated without
  /// allocating payloads or `Handle` buffers.
  pub fn decode_covering_bytes_into(
    &self,
    key: &[u8],
    value: &[u8],
    need_pos: (&[usize], &[usize]),
    out_key_li: &mut Vec<ScalarValue>,
    out_include_li: &mut Vec<ScalarValue>,
  ) -> Result<()> {
    let (need_key_pos_li, need_include_pos_li) = need_pos;
    let body = self.entry_body(key)?;
    let (any_null, tail) =
      decode_covering_key_into(body, self.key_column_cnt(), need_key_pos_li, out_key_li)?;
    let layout = self.entry_layout(any_null);
    let has_tail = !tail.is_empty();
    if has_tail != layout.append_handle {
      return Err(Error::CorruptEntry(if has_tail {
        "unique entry carries an unexpected handle tail"
      } else {
        "entry is missing expected handle tail"
      }));
    }
    if has_tail {
      validate_index_tail(tail, self.handle_kind)?;
    }
    let (_, include_raw) = parse_entry_value(
      self.unique,
      !self.include_col_li.is_empty(),
      self.handle_kind,
      value,
      has_tail,
    )?;
    if let Some(raw) = include_raw {
      decode_covering_value_into(
        raw,
        self.include_col_li.len(),
        need_include_pos_li,
        out_include_li,
      )?;
    } else {
      out_include_li.clear();
    }
    Ok(())
  }
}

/// Key tail and uniqueness decisions of one encoded entry.
#[derive(Debug, Clone, Copy)]
struct EntryLayout {
  /// Whether the key appends the handle tail.
  append_handle: bool,
  /// Whether the value enforces uniqueness.
  strict_unique: bool,
}

/// Decodes an `INCLUDE` payload and validates the declared column count.
fn decode_include(spec: &IndexSpec, raw: &[u8]) -> Result<Vec<ScalarValue>> {
  let include_li = decode_value_datum_li(raw)?;
  if include_li.len() != spec.include_col_li.len() {
    return Err(Error::CorruptEntry("include column count mismatch"));
  }
  Ok(include_li)
}

/// Canonical value payload for a non-unique or `NULLS DISTINCT`-demoted
/// index entry without `INCLUDE` columns.
#[inline]
const fn non_unique_index_value(handle_kind: HandleKind) -> &'static [u8] {
  match handle_kind {
    HandleKind::IntHandle => NON_UNIQUE_INDEX_VALUE.as_slice(),
    HandleKind::CommonHandle => CLUSTERED_NON_UNIQUE_INDEX_VALUE.as_slice(),
  }
}
