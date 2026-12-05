//! Dynamic row encoding, Tag-ID projection and schema-evolution decoding.

mod coerce;
mod decode;
mod encode;
mod skip;

use anydb_base::{ColId, Datum, PgNumeric, RowSlice};
pub(crate) use decode::decode_body;
pub(crate) use encode::encode_body;

use crate::{
  error::{Error, Result},
  meta::{MetaRead, MetaWrite, TypeCatalog},
  schema::TypeDef,
  type_id as tid,
  wire::Reader,
};

/// Requested Tag-ID projection.
#[derive(Debug, Clone, Copy)]
pub enum Projection<'a> {
  /// Every local field.
  All,
  /// Fields listed in output order.
  TagList(&'a [ColId]),
  /// Fields selected by a dense bitmask indexed by Tag ID.
  Mask(&'a [u64]),
}

impl Projection<'_> {
  /// Whether a tag is selected.
  pub fn selected(&self, tag: u32) -> bool {
    match self {
      Self::All => true,
      Self::TagList(tag_li) => tag_li.iter().any(|item| item.get() == tag),
      Self::Mask(word_li) => word_li
        .get(tag as usize / 64)
        .is_some_and(|word| word & (1u64 << (tag % 64)) != 0),
    }
  }
}

/// One row decode request with remote and local schemas.
pub struct DecodeSpec<'a, 'r> {
  /// Schema the payload was written with.
  pub remote: &'a TypeDef,
  /// Schema the caller wants.
  pub local: &'a TypeDef,
  /// Nested struct catalog for shared-schema payloads.
  pub catalog: Option<&'a TypeCatalog>,
  /// Requested columns.
  pub projection: Projection<'a>,
  /// Value used for absent fields.
  pub missing: Datum<'r>,
}

/// Table-bound codec that shares the TypeDef graph out of band.
#[derive(Debug, Clone, Copy)]
pub struct TableCodec<'a> {
  /// Schema used for writes and for the local read target.
  pub schema: &'a TypeDef,
  /// Nested struct definitions shared with the table.
  pub catalog: &'a TypeCatalog,
}

impl<'a> TableCodec<'a> {
  /// Builds a table codec.
  pub const fn new(schema: &'a TypeDef, catalog: &'a TypeCatalog) -> Self {
    Self { schema, catalog }
  }

  /// Builds a table codec from one shared catalog version.
  pub fn from_catalog(catalog: &'a TypeCatalog, table_id: u64, schema_ver: u32) -> Result<Self> {
    let schema = catalog
      .get(table_id, schema_ver)
      .ok_or(Error::Schema("table schema version is not defined"))?;
    Ok(Self { schema, catalog })
  }

  /// Encodes one row body without per-row metadata.
  pub fn encode(&self, row: &RowSlice<'_>) -> Result<Vec<u8>> {
    encode_shared(row, self.schema, self.catalog)
  }

  /// Decodes one row body, filling absent fields with `missing`.
  pub fn decode<'r>(
    &self,
    bytes: &'r [u8],
    projection: Projection<'_>,
    missing: Datum<'r>,
    numeric_li: &'r mut Vec<PgNumeric>,
  ) -> Result<RowSlice<'r>> {
    let spec = DecodeSpec {
      remote: self.schema,
      local: self.schema,
      catalog: Some(self.catalog),
      projection,
      missing,
    };
    decode_shared(bytes, spec, numeric_li)
  }
}

impl TypeCatalog {
  /// Builds a row codec for one shared table version.
  pub fn codec(&self, table_id: u64, schema_ver: u32) -> Result<TableCodec<'_>> {
    TableCodec::from_catalog(self, table_id, schema_ver)
  }
}

/// Encodes a self-describing payload whose first value inlines the TypeDef.
pub fn encode_payload(
  row: &RowSlice<'_>,
  schema: &TypeDef,
  catalog: &TypeCatalog,
) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  out.push(tid::HEAD_XLANG);
  out.push(tid::REF_NOT_NULL as u8);
  let mut meta = MetaWrite::default();
  meta.write_type_info(&mut out, schema)?;
  encode_body(&mut out, schema, row, Some(catalog), Some(&mut meta))?;
  Ok(out)
}

/// Decodes a self-describing payload, mapping remote fields onto `local`.
pub fn decode_payload<'r>(
  bytes: &'r [u8],
  local: &TypeDef,
  projection: Projection<'_>,
  missing: Datum<'r>,
  numeric_li: &'r mut Vec<PgNumeric>,
) -> Result<RowSlice<'r>> {
  let mut reader = Reader::new(bytes);
  let head = reader.read_u8()?;
  if head & !(tid::HEAD_XLANG | tid::HEAD_OUT_OF_BAND) != 0 {
    return Err(Error::Corrupt("root header bitmap is invalid"));
  }
  if head & tid::HEAD_OUT_OF_BAND != 0 {
    return Err(Error::Corrupt("out-of-band payloads are unsupported"));
  }
  let flag = reader.read_i8()?;
  if flag == tid::REF_NULL {
    return Err(Error::Corrupt("root value is null"));
  }
  if flag != tid::REF_NOT_NULL && flag != tid::REF_VALUE {
    return Err(Error::Corrupt("root reference flag is invalid"));
  }
  let mut meta = MetaRead::default();
  let index = meta.read_type_info(&mut reader, 0)?;
  let remote = meta.type_def_rc(index)?;
  let spec = DecodeSpec {
    remote: &remote,
    local,
    catalog: None,
    projection,
    missing,
  };
  let row = decode_body(&mut reader, &spec, Some(&mut meta), numeric_li)?;
  if !reader.is_empty() {
    return Err(Error::Corrupt("trailing bytes after the root row"));
  }
  Ok(row)
}

/// Encodes one row with the TypeDef already shared by the table catalog.
pub fn encode_shared(
  row: &RowSlice<'_>,
  schema: &TypeDef,
  catalog: &TypeCatalog,
) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  encode_body(&mut out, schema, row, Some(catalog), None)?;
  Ok(out)
}

/// Decodes one shared-schema row from `remote` into `local`.
pub fn decode_shared<'r>(
  bytes: &'r [u8],
  spec: DecodeSpec<'_, 'r>,
  numeric_li: &'r mut Vec<PgNumeric>,
) -> Result<RowSlice<'r>> {
  let mut reader = Reader::new(bytes);
  let row = decode_body(&mut reader, &spec, None, numeric_li)?;
  if !reader.is_empty() {
    return Err(Error::Corrupt("trailing bytes after the shared row"));
  }
  Ok(row)
}

/// Converts an upper-case acronym aware field name to snake_case.
pub(crate) fn to_snake_case(name: &str) -> String {
  let byte_li = name.as_bytes();
  let mut out = String::with_capacity(name.len() + 4);
  for (index, ch) in name.char_indices() {
    if ch.is_ascii_uppercase() {
      if index > 0 {
        let prev = byte_li.get(index - 1).copied().unwrap_or(b'_');
        let next_lower = byte_li.get(index + 1).is_some_and(u8::is_ascii_lowercase);
        if prev != b'_' && (!prev.is_ascii_uppercase() || next_lower) {
          out.push('_');
        }
      }
      out.push(ch.to_ascii_lowercase());
    } else {
      out.push(ch);
    }
  }
  out
}
