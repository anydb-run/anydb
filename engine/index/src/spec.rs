//! Static description of one index and its key/value codec.
//!
//! The codec follows TiKV 9 `IndexScanExecutor`: unique integer handles store
//! eight raw big-endian bytes, unique common handles store the versioned
//! clustered value, and non-unique entries append `[INT_TAG, handle]` (or the
//! common memcomparable handle) to the key. PostgreSQL `NULLS DISTINCT` is
//! implemented with `any_col_is_null`: any `NULL` key column demotes the entry
//! to non-unique and appends the handle, while `NULLS NOT DISTINCT` keeps the
//! strict key and enforces uniqueness across `NULL` groups.

use core::cell::OnceCell;

use anydb_base::{ColId, Datum, HandleKind, IndexId, KeyRange, OrgId, ScopeId, SqlType};
use anydb_catalog::{FIRST_USER_PHYS_TABLE_ID, IndexKeyAttr, IndexMeta, IndexState};
use anydb_tuple::{NON_UNIQUE_INDEX_VALUE, decode_i64};

use crate::{
  error::{Error, Result},
  expr::ExprPlan,
  global::{decode_global_index_value, encode_global_index_value, is_global_index_value},
  key::{
    Handle, IndexEntry, IndexKeyBuf, LOCAL_INCLUDE_TAG, LOCAL_UNIQUE_INCLUDE_TAG, ScalarValue,
    covering_include_raw, decode_covering_key_into, decode_covering_value_into, decode_index_tail,
    decode_key_datum_li, decode_unique_value, decode_value_datum_li, encode_key_col_into,
    encode_unique_value, encode_value_datum, index_prefix, index_range, split_local_unique_include,
    validate_include_value, validate_index_tail, validate_layout,
  },
  row::RowView,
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
  /// Target leaf of a global partition index value, `None` for a local index.
  pub partition_phys_table_id: Option<i64>,
}

/// Everything maintenance needs to know about one index.
#[derive(Debug, Clone)]
pub struct IndexSpec {
  /// Org owning the table.
  pub org_id: OrgId,
  /// Physical table id, shared (Mode A) or dedicated (Mode B).
  pub phys_table_id: i64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
  /// Table row-handle form, used to decode the handle tail of an entry.
  pub handle_kind: HandleKind,
  /// Index identifier.
  pub index_id: IndexId,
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
  pub pred: Option<ExprPlan>,
  /// Compiled expression key.
  pub expr: Option<ExprPlan>,
  /// Whether this index is a global partition index whose values carry the
  /// `PartitionIDFlag` routing frame.
  ///
  /// [`Self::from_meta`] always starts `false` because the catalog descriptor
  /// has no partition scope; a persisted global index needs a metadata
  /// extension before it can be rebuilt from catalog rows alone.
  pub global_partition: bool,
  /// Lazily materialized shared key prefix, so every entry and decode reuses
  /// one layout validation and one encoded prefix.
  prefix: OnceCell<Vec<u8>>,
}

impl PartialEq for IndexSpec {
  fn eq(&self, other: &Self) -> bool {
    self.org_id == other.org_id
      && self.phys_table_id == other.phys_table_id
      && self.scope_id == other.scope_id
      && self.handle_kind == other.handle_kind
      && self.index_id == other.index_id
      && self.key_col_li == other.key_col_li
      && self.key_attr_li == other.key_attr_li
      && self.include_col_li == other.include_col_li
      && self.unique == other.unique
      && self.nulls_not_distinct == other.nulls_not_distinct
      && self.state == other.state
      && self.pred == other.pred
      && self.expr == other.expr
      && self.global_partition == other.global_partition
  }
}

impl Eq for IndexSpec {}

impl IndexSpec {
  /// Builds a plain index with no predicate and no expression.
  pub fn new(
    org_id: OrgId,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
    index_id: IndexId,
    key_col_li: Vec<ColId>,
  ) -> Self {
    Self {
      org_id,
      phys_table_id,
      scope_id,
      handle_kind: HandleKind::IntHandle,
      index_id,
      key_col_li,
      key_attr_li: Vec::new(),
      include_col_li: Vec::new(),
      unique: false,
      nulls_not_distinct: false,
      state: IndexState::Public,
      pred: None,
      expr: None,
      global_partition: false,
      prefix: OnceCell::new(),
    }
  }

  /// Shared key prefix, materialized once per specification.
  fn cached_prefix(&self) -> Result<&[u8]> {
    if self.prefix.get().is_none() {
      let prefix = index_prefix(self.phys_table_id, self.index_id, self.scope_id)?;
      let _ = self.prefix.set(prefix);
    }
    self
      .prefix
      .get()
      .map(Vec::as_slice)
      .ok_or(Error::InvalidSpec("index prefix was not built"))
  }

  /// Builds a specification from catalog metadata and compiled expressions.
  ///
  /// `IndexMeta` carries every B-tree attribute but no partition scope, so a
  /// rebuild always starts as a local index. A catalog descriptor that records
  /// the global flag is a prerequisite for rebuilding a persisted global index
  /// after restart; until then the flag must be restored by the caller with
  /// [`Self::with_global_partition`] from DDL or the partition directory.
  pub fn from_meta(
    org_id: OrgId,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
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
    let spec = Self {
      org_id,
      phys_table_id,
      scope_id,
      handle_kind: HandleKind::IntHandle,
      index_id: meta.index_id,
      key_col_li: meta.key_col_li.clone(),
      key_attr_li: meta.key_attr_li.clone(),
      include_col_li: meta.include_col_li.clone(),
      unique: meta.unique,
      nulls_not_distinct: meta.nulls_not_distinct,
      state: meta.state,
      pred,
      expr,
      global_partition: false,
      prefix: OnceCell::new(),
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
  #[inline]
  pub fn with_predicate(mut self, pred: ExprPlan) -> Self {
    self.pred = Some(pred);
    self
  }

  /// Attaches a compiled expression key.
  #[inline]
  pub fn with_expression(mut self, expr: ExprPlan) -> Self {
    self.expr = Some(expr);
    self
  }

  /// Declares this index as a global partition index.
  #[must_use]
  #[inline]
  pub const fn with_global_partition(mut self, value: bool) -> Self {
    self.global_partition = value;
    self
  }

  /// Rejects a specification the writer cannot maintain.
  pub fn validate(&self) -> Result<()> {
    validate_layout(self.phys_table_id, self.index_id, self.scope_id)?;
    if !self.key_attr_li.is_empty() && self.key_attr_li.len() != self.key_col_li.len() {
      return Err(Error::InvalidSpec(
        "index key attribute count does not match key columns",
      ));
    }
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
    if let Some(pred) = &self.pred {
      for &col_id in pred.referenced_col_li() {
        push(col_id);
      }
    }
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
    index_range(self.phys_table_id, self.index_id, self.scope_id)
  }

  /// Number of comparable key columns stored by one entry.
  #[inline]
  pub fn key_column_cnt(&self) -> usize {
    match &self.expr {
      Some(_) => 1,
      None => self.key_col_li.len(),
    }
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
    match &self.pred {
      Some(pred) => pred.matches(row),
      None => Ok(true),
    }
  }

  /// Whether every column this index reads is identical between two rows.
  ///
  /// An update that leaves these columns unchanged cannot alter any entry of
  /// this index, so maintenance can skip both entry encodings.
  pub fn is_untouched(&self, old: &impl RowView, new: &impl RowView) -> bool {
    self
      .key_col_li
      .iter()
      .chain(self.include_col_li.iter())
      .chain(
        self
          .pred
          .iter()
          .flat_map(|pred| pred.referenced_col_li().iter()),
      )
      .chain(
        self
          .expr
          .iter()
          .flat_map(|expr| expr.referenced_col_li().iter()),
      )
      .all(|col_id| old.get(*col_id) == new.get(*col_id))
  }

  /// Encodes key columns into `out` and reports whether any column is `NULL`.
  fn encode_key_col_li(&self, row: &impl RowView, out: &mut IndexKeyBuf) -> Result<bool> {
    match &self.expr {
      Some(expr) => expr.eval_with(row, |datum| {
        let any_null = datum.is_null();
        encode_key_col_into(datum, out)?;
        Ok(any_null)
      }),
      None => {
        let mut any_null = false;
        for &col_id in &self.key_col_li {
          let value = row.get(col_id).ok_or(Error::MissingColumn(col_id))?;
          let datum = value.as_datum();
          any_null |= datum.is_null();
          encode_key_col_into(datum, out)?;
        }
        Ok(any_null)
      }
    }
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
  ///
  /// A global partition index must name its target leaf, so this form refuses
  /// it instead of writing a value the partition directory cannot route.
  pub fn entry(&self, row: &impl RowView, handle: &Handle) -> Result<Option<IndexEntry>> {
    if self.global_partition {
      return Err(Error::InvalidSpec(
        "a global index entry requires its target partition id",
      ));
    }
    self.encode_entry(row, handle, None)
  }

  /// Encodes one entry of a global partition index for `part_phys_table_id`.
  ///
  /// The value starts with the `PartitionIDFlag` frame, so
  /// `PartitionDirectory::route_global_index` and
  /// `PartitionDirectory::rebind_partition_id` read and rewrite exactly the
  /// bytes written here while every `INCLUDE` column stays behind the frame.
  pub fn entry_for_partition(
    &self,
    row: &impl RowView,
    handle: &Handle,
    part_phys_table_id: i64,
  ) -> Result<Option<IndexEntry>> {
    if !self.global_partition {
      return Err(Error::InvalidSpec("index is not a global partition index"));
    }
    if part_phys_table_id < FIRST_USER_PHYS_TABLE_ID {
      return Err(Error::InvalidSpec(
        "global index target partition id must be a user physical table id",
      ));
    }
    self.encode_entry(row, handle, Some(part_phys_table_id))
  }

  /// Encodes one entry, framing the value when a target partition is given.
  fn encode_entry(
    &self,
    row: &impl RowView,
    handle: &Handle,
    part_phys_table_id: Option<i64>,
  ) -> Result<Option<IndexEntry>> {
    let Some((key_buf, layout)) = self.encode_key(row, handle)? else {
      return Ok(None);
    };
    let has_include = !self.include_col_li.is_empty();
    let mut value = if layout.strict_unique {
      if has_include {
        let handle_byte = handle.encode_index_tail();
        let len = u16::try_from(handle_byte.len()).map_err(|_| Error::IdOverflow)?;
        let mut value = Vec::with_capacity(4 + handle_byte.len() + 16);
        value.push(LOCAL_UNIQUE_INCLUDE_TAG);
        value.push(u8::from(handle.is_common()));
        value.extend_from_slice(&len.to_le_bytes());
        value.extend_from_slice(&handle_byte);
        self.encode_include(row, &mut value)?;
        value
      } else {
        encode_unique_value(handle)?
      }
    } else if has_include {
      let mut value = Vec::with_capacity(1 + 16);
      value.push(LOCAL_INCLUDE_TAG);
      self.encode_include(row, &mut value)?;
      value
    } else {
      NON_UNIQUE_INDEX_VALUE.to_vec()
    };
    if let Some(part_phys_table_id) = part_phys_table_id {
      value = encode_global_index_value(part_phys_table_id, &value);
    }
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

  /// Whether one persisted entry value still enforces uniqueness.
  ///
  /// The declared layout selects the expected encoding before any byte is
  /// compared: a global partition frame is stripped only for a global spec, a
  /// unique entry with `INCLUDE` is strict only behind
  /// `LOCAL_UNIQUE_INCLUDE_TAG`, and a unique entry without `INCLUDE` is
  /// strict only when it validates as a unique handle value. A demoted
  /// `NULLS DISTINCT` entry must match the non-unique value layout. The first
  /// byte never selects the format, and a frame decode failure is never
  /// retried as a local value.
  pub fn value_is_strict_unique(&self, value: &[u8]) -> Result<bool> {
    if !self.unique {
      return Ok(false);
    }
    let payload = self.split_value(value)?.payload;
    let has_include = !self.include_col_li.is_empty();
    if self.nulls_not_distinct {
      let include_raw = covering_include_raw(true, has_include, self.handle_kind, payload, false)?;
      if let Some(raw) = include_raw {
        validate_include_value(raw, self.include_col_li.len())?;
      }
      return Ok(true);
    }
    let demoted = if has_include {
      match payload.first().copied() {
        Some(LOCAL_UNIQUE_INCLUDE_TAG) => false,
        Some(LOCAL_INCLUDE_TAG) => true,
        _ => return Err(Error::CorruptEntry("unique include value tag")),
      }
    } else {
      payload == NON_UNIQUE_INDEX_VALUE.as_slice()
    };
    let include_raw = covering_include_raw(true, has_include, self.handle_kind, payload, demoted)?;
    if let Some(raw) = include_raw {
      validate_include_value(raw, self.include_col_li.len())?;
    }
    Ok(!demoted)
  }

  /// Decodes one entry into key columns, `INCLUDE` columns and its handle.
  pub fn decode(&self, entry: &IndexEntry) -> Result<DecodedIndexEntry> {
    if !self.key_attr_li.is_empty() && self.key_attr_li.len() != self.key_col_li.len() {
      return Err(Error::InvalidSpec(
        "index key attribute count does not match key columns",
      ));
    }
    let body = entry
      .key
      .strip_prefix(self.cached_prefix()?)
      .ok_or(Error::CorruptEntry("entry is outside the index prefix"))?;
    let (key_li, tail) = decode_key_datum_li(body, self.key_column_cnt())?;
    let split = self.split_value(&entry.value)?;
    let partition_phys_table_id = split.part_phys_table_id;
    let value = split.payload;
    let tail_handle = if tail.is_empty() {
      None
    } else {
      let handle = decode_index_tail(&tail, self.handle_kind)?;
      // A unique key only carries a handle tail when a NULL key column was
      // demoted by `NULLS DISTINCT`; every other trailing handle is corrupt.
      if self.unique
        && (self.nulls_not_distinct
          || !key_li
            .iter()
            .any(|value| matches!(value, ScalarValue::Null)))
      {
        return Err(Error::CorruptEntry(
          "unique entry carries an unexpected handle tail",
        ));
      }
      Some(handle)
    };
    let has_include = !self.include_col_li.is_empty();
    let (handle, include_li) = match (self.unique, tail_handle, has_include) {
      (true, Some(handle), _) => {
        let include_raw = covering_include_raw(true, has_include, self.handle_kind, value, true)?;
        let include_li =
          include_raw.map_or_else(|| Ok(Vec::new()), |raw| decode_include(self, raw))?;
        (handle, include_li)
      }
      (true, None, true) => {
        let _ = covering_include_raw(true, true, self.handle_kind, value, false)?;
        decode_local_unique_include(self, value)?
      }
      (true, None, false) => (decode_unique_value(value, self.handle_kind)?, Vec::new()),
      (false, None, _) => return Err(Error::CorruptEntry("non-unique entry has no handle tail")),
      (false, Some(handle), _) => {
        let include_raw = covering_include_raw(false, has_include, self.handle_kind, value, true)?;
        let include_li =
          include_raw.map_or_else(|| Ok(Vec::new()), |raw| decode_include(self, raw))?;
        (handle, include_li)
      }
    };
    Ok(DecodedIndexEntry {
      key_li,
      include_li,
      handle,
      partition_phys_table_id,
    })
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
    if !self.key_attr_li.is_empty() && self.key_attr_li.len() != self.key_col_li.len() {
      return Err(Error::InvalidSpec(
        "index key attribute count does not match key columns",
      ));
    }
    let body = key
      .strip_prefix(self.cached_prefix()?)
      .ok_or(Error::CorruptEntry("entry is outside the index prefix"))?;
    let (any_null, tail) =
      decode_covering_key_into(body, self.key_column_cnt(), need_key_pos_li, out_key_li)?;
    let has_tail = !tail.is_empty();
    if has_tail {
      validate_index_tail(tail, self.handle_kind)?;
      if self.unique && (self.nulls_not_distinct || !any_null) {
        return Err(Error::CorruptEntry(
          "unique entry carries an unexpected handle tail",
        ));
      }
    }
    let payload = self.split_value(value)?.payload;
    if let Some(include_raw) = covering_include_raw(
      self.unique,
      !self.include_col_li.is_empty(),
      self.handle_kind,
      payload,
      has_tail,
    )? {
      decode_covering_value_into(
        include_raw,
        self.include_col_li.len(),
        need_include_pos_li,
        out_include_li,
      )?;
    } else {
      out_include_li.clear();
    }
    Ok(())
  }

  /// Strips the partition frame of a global index value.
  ///
  /// A framed value in a local index and an unframed value in a global index
  /// are both rejected, so a mixed layout can never be read as the other one.
  fn split_value<'a>(&self, value: &'a [u8]) -> Result<SplitValue<'a>> {
    match (self.global_partition, is_global_index_value(value)) {
      (false, false) => Ok(SplitValue {
        part_phys_table_id: None,
        payload: value,
      }),
      (true, true) => {
        let frame = decode_global_index_value(value)?;
        Ok(SplitValue {
          part_phys_table_id: Some(frame.part_phys_table_id),
          payload: frame.payload,
        })
      }
      (false, true) => Err(Error::CorruptEntry(
        "partition frame in a local index value",
      )),
      (true, false) => Err(Error::CorruptEntry(
        "global index value has no partition frame",
      )),
    }
  }
}

/// One value split into its optional partition frame and local payload.
struct SplitValue<'a> {
  /// Target leaf of a global index value.
  part_phys_table_id: Option<i64>,
  /// Local payload behind the frame.
  payload: &'a [u8],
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

/// Decodes the local unique-value layout that carries `INCLUDE` columns.
fn decode_local_unique_include(
  spec: &IndexSpec,
  value: &[u8],
) -> Result<(Handle, Vec<ScalarValue>)> {
  let (common, handle_byte, include_raw) = split_local_unique_include(value)?;
  let include_li = decode_include(spec, include_raw)?;
  let handle = if common {
    Handle::Common(handle_byte.to_vec())
  } else {
    Handle::Int(decode_i64(&handle_byte[1..])?)
  };
  Ok((handle, include_li))
}

/// Whether TiKV `IndexScanExecutor` can decode every returned column.
///
/// Callers that only hold [`IndexMeta`] cannot prove the key column wire
/// format, so this checks every index-level fact and stays crate-private. Use
/// [`supports_tikv_index_pushdown_type_li`] with the table column types.
#[inline]
pub(crate) fn supports_tikv_index_pushdown(meta: &IndexMeta) -> bool {
  !meta.key_col_li.is_empty()
    && meta.state.is_public()
    && meta.include_col_li.is_empty()
    && meta.expr_raw.is_none()
    && meta.key_attr_li.iter().all(|attr| attr.is_default())
}

/// Whether TiKV can decode this index given the key column types.
///
/// Only types whose datum encoding matches the TiKV 9 `FieldType` wire format
/// are admitted; temporal, decimal, JSON, network, wide-integer and container
/// keys stay on the local scan path. The type list must cover exactly one type
/// per key column, so a truncated or empty list is rejected instead of being
/// treated as a column-less index.
pub fn supports_tikv_index_pushdown_type_li(meta: &IndexMeta, key_type_li: &[SqlType]) -> bool {
  key_type_li.len() == meta.key_col_li.len()
    && supports_tikv_index_pushdown(meta)
    && key_type_li.iter().all(|kind| is_tikv_index_wire(*kind))
}

/// Whether one key column type uses the TiKV index wire encoding unchanged.
#[inline]
pub const fn is_tikv_index_wire(kind: SqlType) -> bool {
  matches!(
    kind,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4
      | SqlType::Int8
      | SqlType::Uint8
      | SqlType::Float4
      | SqlType::Float8
      | SqlType::Text
      | SqlType::Varchar
      | SqlType::Char
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Unknown
      | SqlType::Bytea
      | SqlType::Uuid
      | SqlType::Vector
  )
}
