//! Static description of one index and its key/value codec.
//!
//! The codec follows TiKV 9 `IndexScanExecutor`: unique integer handles store
//! eight bytes, unique common handles store the versioned clustered value, and
//! non-unique entries append the handle to the key. PostgreSQL `NULLS
//! DISTINCT` is implemented with `any_col_is_null`: any `NULL` key column
//! demotes the entry to non-unique and appends the handle, while `NULLS NOT
//! DISTINCT` keeps the strict key and enforces uniqueness across `NULL` groups.

use anydb_base::{ColId, IndexId, KeyRange, ScopeId, TenantId};
use anydb_catalog::{IndexMeta, IndexState};

use crate::{
  error::{Error, Result},
  expr::ExprPlan,
  key::{
    Handle, IndexEntry, IndexKeyBuf, LOCAL_INCLUDE_TAG, LOCAL_UNIQUE_INCLUDE_TAG, ScalarValue,
    decode_key_datum_li, decode_unique_value, decode_value_datum_li, encode_key_col_into,
    encode_local_include, encode_local_unique_with_include, encode_unique_value,
    encode_value_datum, index_key_into, index_prefix, index_range, non_unique_marker,
    validate_layout,
  },
  row::Row,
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
  /// Tenant owning the table.
  pub tenant_id: TenantId,
  /// Physical table id, shared (Mode A) or dedicated (Mode B).
  pub phys_table_id: i64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
  /// Index identifier.
  pub index_id: IndexId,
  /// Key columns, used when no expression key is present.
  pub key_col_li: Vec<ColId>,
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
}

impl IndexSpec {
  /// Builds a plain index with no predicate and no expression.
  pub fn new(
    tenant_id: TenantId,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
    index_id: IndexId,
    key_col_li: Vec<ColId>,
  ) -> Self {
    Self {
      tenant_id,
      phys_table_id,
      scope_id,
      index_id,
      key_col_li,
      include_col_li: Vec::new(),
      unique: false,
      nulls_not_distinct: false,
      state: IndexState::Public,
      pred: None,
      expr: None,
    }
  }

  /// Builds a specification from catalog metadata and compiled expressions.
  pub fn from_meta(
    tenant_id: TenantId,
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
      tenant_id,
      phys_table_id,
      scope_id,
      index_id: meta.index_id,
      key_col_li: meta.key_col_li.clone(),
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

  /// Sets the lifecycle state.
  #[inline]
  pub fn with_state(mut self, state: IndexState) -> Self {
    self.state = state;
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

  /// Rejects a specification the writer cannot maintain.
  pub fn validate(&self) -> Result<()> {
    validate_layout(self.phys_table_id, self.index_id, self.scope_id)?;
    if self.expr.is_none() && self.key_col_li.is_empty() {
      return Err(Error::InvalidSpec("index has no key columns"));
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

  /// Prefix covering every entry of this index.
  pub fn prefix(&self) -> Result<Vec<u8>> {
    index_prefix(self.phys_table_id, self.index_id, self.scope_id)
  }

  /// Half-open range covering every entry of this index.
  pub fn range(&self) -> Result<KeyRange> {
    index_range(self.phys_table_id, self.index_id, self.scope_id)
  }

  /// Whether the row passes the partial predicate.
  pub fn admits(&self, row: &Row) -> Result<bool> {
    match &self.pred {
      Some(pred) => pred.matches(row),
      None => Ok(true),
    }
  }

  /// Encodes key columns into `out` and reports whether any column is `NULL`.
  fn encode_key_col_li(&self, row: &Row, out: &mut IndexKeyBuf) -> Result<bool> {
    let mut any_null = false;
    match &self.expr {
      Some(expr) => {
        let value = expr.eval(row)?;
        let datum = value.as_datum();
        any_null = datum.is_null();
        encode_key_col_into(datum, out)?;
      }
      None => {
        for &col_id in &self.key_col_li {
          let value = row.get(col_id).ok_or(Error::MissingColumn(col_id))?;
          let datum = value.as_datum();
          any_null |= datum.is_null();
          encode_key_col_into(datum, out)?;
        }
      }
    }
    Ok(any_null)
  }

  /// Encodes the `INCLUDE` payload of one row.
  fn encode_include(&self, row: &Row) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    for &col_id in &self.include_col_li {
      let value = row.get(col_id).ok_or(Error::MissingColumn(col_id))?;
      encode_value_datum(value.as_datum(), &mut out)?;
    }
    Ok(out)
  }

  /// Encodes one index entry, or `None` when the partial predicate rejects it.
  pub fn entry(&self, row: &Row, handle: &Handle) -> Result<Option<IndexEntry>> {
    if !self.admits(row)? {
      return Ok(None);
    }
    let mut col_buf = IndexKeyBuf::new();
    let any_null = self.encode_key_col_li(row, &mut col_buf)?;
    let handle_byte = handle.encode_handle();
    let append_handle = !self.unique || (any_null && !self.nulls_not_distinct);
    let mut key_buf = IndexKeyBuf::new();
    index_key_into(
      self.phys_table_id,
      self.index_id,
      self.scope_id,
      &col_buf,
      append_handle.then_some(handle_byte.as_slice()),
      &mut key_buf,
    )?;
    let include = self.encode_include(row)?;
    let value = if self.unique {
      if append_handle {
        if include.is_empty() {
          non_unique_marker()
        } else {
          encode_local_include(&include)
        }
      } else if include.is_empty() {
        encode_unique_value(handle)?
      } else {
        encode_local_unique_with_include(handle, &include)?
      }
    } else if include.is_empty() {
      non_unique_marker()
    } else {
      encode_local_include(&include)
    };
    Ok(Some(IndexEntry {
      key: key_buf.into_vec(),
      value,
    }))
  }

  /// Encodes the key of one row without building its value.
  pub fn key_of(&self, row: &Row, handle: &Handle) -> Result<Option<Vec<u8>>> {
    Ok(self.entry(row, handle)?.map(|entry| entry.key))
  }

  /// Decodes one entry into key columns, `INCLUDE` columns and its handle.
  pub fn decode(&self, entry: &IndexEntry) -> Result<DecodedIndexEntry> {
    let prefix = self.prefix()?;
    let body = entry
      .key
      .strip_prefix(prefix.as_slice())
      .ok_or(Error::CorruptEntry("entry is outside the index prefix"))?;
    let key_n = if self.expr.is_some() {
      1
    } else {
      self.key_col_li.len()
    };
    let (key_li, tail) = decode_key_datum_li(body, key_n)?;
    let tail_handle = if tail.is_empty() {
      None
    } else if tail.len() == 8 {
      Some(Handle::from_pk_tuple(&tail))
    } else {
      Some(Handle::Common(tail.clone()))
    };

    let has_include = !self.include_col_li.is_empty();
    let first = entry.value.first().copied();
    let mut include_li = Vec::new();
    let handle = if self.unique {
      if has_include && first == Some(LOCAL_UNIQUE_INCLUDE_TAG) {
        let (handle, include) = decode_local_unique_include(&entry.value)?;
        include_li = include;
        handle
      } else if let Some(tail_handle) = tail_handle {
        if has_include && first == Some(LOCAL_INCLUDE_TAG) {
          include_li = decode_value_datum_li(&entry.value[1..])?;
        }
        tail_handle
      } else {
        decode_unique_value(&entry.value)?
      }
    } else {
      if has_include && first == Some(LOCAL_INCLUDE_TAG) {
        include_li = decode_value_datum_li(&entry.value[1..])?;
      }
      tail_handle.ok_or(Error::CorruptEntry("non-unique entry has no handle tail"))?
    };
    Ok(DecodedIndexEntry {
      key_li,
      include_li,
      handle,
    })
  }
}

/// Decodes the local unique-value layout that carries `INCLUDE` columns.
fn decode_local_unique_include(value: &[u8]) -> Result<(Handle, Vec<ScalarValue>)> {
  let common = value.get(1).is_some_and(|flag| *flag != 0);
  let len_raw = value
    .get(2..4)
    .ok_or(Error::CorruptEntry("local unique include header"))?;
  let mut len_buf = [0_u8; 2];
  len_buf.copy_from_slice(len_raw);
  let len = usize::from(u16::from_le_bytes(len_buf));
  let handle_byte = value
    .get(4..4 + len)
    .ok_or(Error::CorruptEntry("local unique include handle"))?;
  let include_raw = value
    .get(4 + len..)
    .ok_or(Error::CorruptEntry("local unique include payload"))?;
  let include_li = decode_value_datum_li(include_raw)?;
  let handle = if common {
    Handle::Common(handle_byte.to_vec())
  } else {
    Handle::from_pk_tuple(handle_byte)
  };
  Ok((handle, include_li))
}

/// Whether TiKV `IndexScanExecutor` can decode every returned column.
///
/// TiKV only decodes columns present in the index key. An `INCLUDE` payload
/// lives in the value, so such an index must be read by the local `KvScan`.
#[inline]
pub fn supports_tikv_index_pushdown(meta: &IndexMeta) -> bool {
  meta.include_col_li.is_empty()
}
