//! Persisted metadata, statistics and document-row codecs.

use std::collections::BTreeMap;

use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;

use crate::{
  codec::{Reader, put_f32, put_raw, put_str, put_u32, put_u64, read_key, read_str},
  document::FieldValue,
  error::{Error, Result},
  schema::{FieldKind, FieldSource, FieldSpec, IndexSchema, JsonStep, OnKind},
  vector::{VectorAlgo, decode_vector_raw, encode_vector},
};

const SCHEMA_VERSION: u8 = 3;
const MAX_TS_CONFIG_CODE: u8 = 16;

/// One persisted index definition.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexRecord {
  /// Cluster-unique index id allocated at creation.
  pub index_id: u64,
  /// Cluster-unique container version owning every data row of this index.
  pub index_version: u64,
  /// Declared schema.
  pub schema: IndexSchema,
}

impl IndexRecord {
  /// Encodes the definition row.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(72);
    put_u64(&mut out, self.index_id);
    put_u64(&mut out, self.index_version);
    encode_schema(&self.schema, &mut out);
    out
  }

  /// Decodes the definition row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut reader = Reader::new(raw);
    let index_id = reader.u64()?;
    let index_version = reader.u64()?;
    let schema = decode_schema(&mut reader)?;
    if !reader.is_empty() {
      return Err(Error::Corrupt(Box::from("index record trailing bytes")));
    }
    Ok(Self {
      index_id,
      index_version,
      schema,
    })
  }
}

/// One stored document row.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredDoc {
  /// Stable caller-owned document number.
  pub doc_id: u64,
  /// Binary-safe user key.
  pub key: Box<[u8]>,
  /// Stored field values.
  pub field_map: BTreeMap<Box<str>, FieldValue>,
}

impl StoredDoc {
  /// Encodes the document row.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    put_u64(&mut out, self.doc_id);
    put_raw(&mut out, &self.key);
    put_u32(
      &mut out,
      u32::try_from(self.field_map.len()).unwrap_or(u32::MAX),
    );
    for (name, value) in &self.field_map {
      put_str(&mut out, name);
      encode_field_value(value, &mut out);
    }
    out
  }

  /// Decodes the document row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut reader = Reader::new(raw);
    let doc_id = reader.u64()?;
    let key = read_key(&mut reader)?;
    let cnt = reader.u32()?;
    let mut field_map = BTreeMap::new();
    for _ in 0..cnt {
      let name = read_str(&mut reader)?;
      let value = decode_field_value(&mut reader)?;
      field_map.insert(name, value);
    }
    if !reader.is_empty() {
      return Err(Error::Corrupt(Box::from("document row trailing bytes")));
    }
    Ok(Self {
      doc_id,
      key,
      field_map,
    })
  }
}

/// Encodes one typed field value.
pub(crate) fn encode_field_value(value: &FieldValue, out: &mut Vec<u8>) {
  match value {
    FieldValue::Text(text) => {
      out.push(b'T');
      put_str(out, text);
    }
    FieldValue::Tag(text) => {
      out.push(b'G');
      put_str(out, text);
    }
    FieldValue::Number(number) => {
      out.push(b'N');
      out.extend_from_slice(&number.to_bits().to_be_bytes());
    }
    FieldValue::Vector(value) => {
      out.push(b'V');
      put_u32(out, u32::try_from(value.len()).unwrap_or(u32::MAX));
      out.extend_from_slice(&encode_vector(value));
    }
  }
}

/// Decodes one typed field value.
pub(crate) fn decode_field_value(reader: &mut Reader<'_>) -> Result<FieldValue> {
  match reader.u8()? {
    b'T' => Ok(FieldValue::Text(read_str(reader)?)),
    b'G' => Ok(FieldValue::Tag(read_str(reader)?)),
    b'N' => Ok(FieldValue::Number(f64::from_bits(reader.u64()?))),
    b'V' => {
      let cnt = usize::try_from(reader.u32()?)
        .map_err(|_| Error::Corrupt(Box::from("vector length overflow")))?;
      let raw = reader.take(cnt.saturating_mul(4))?;
      let value_li = decode_vector_raw(raw)?;
      for (index, element) in value_li.iter().enumerate() {
        if !element.is_finite() {
          return Err(Error::VectorNotFinite(index));
        }
      }
      Ok(FieldValue::Vector(value_li.into_boxed_slice()))
    }
    _ => Err(Error::Corrupt(Box::from("unknown document field tag"))),
  }
}

/// Per-text-field statistics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FieldStat {
  /// Number of documents carrying the field.
  pub doc_cnt: u64,
  /// Summed token count of the field.
  pub total_len: u64,
}

impl FieldStat {
  /// Average field length, floored at one.
  #[must_use]
  pub fn average_len(self) -> f64 {
    if self.doc_cnt == 0 {
      1.0
    } else {
      (self.total_len as f64) / (self.doc_cnt as f64)
    }
  }
}

/// Encodes one statistics pair.
#[must_use]
pub fn encode_stat(doc_cnt: u64, total_len: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(16);
  put_u64(&mut out, doc_cnt);
  put_u64(&mut out, total_len);
  out
}

/// Decodes one statistics pair.
pub fn decode_stat(raw: &[u8]) -> Result<(u64, u64)> {
  let mut reader = Reader::new(raw);
  let doc_cnt = reader.u64()?;
  let total_len = reader.u64()?;
  if !reader.is_empty() {
    return Err(Error::Corrupt(Box::from("statistics trailing bytes")));
  }
  Ok((doc_cnt, total_len))
}

/// Encodes one schema.
fn encode_schema(schema: &IndexSchema, out: &mut Vec<u8>) {
  out.push(SCHEMA_VERSION);
  put_str(out, &schema.name);
  out.push(match schema.on {
    OnKind::Hash => 0,
    OnKind::Json => 1,
  });
  put_u32(
    out,
    u32::try_from(schema.prefix_li.len()).unwrap_or(u32::MAX),
  );
  for prefix in &schema.prefix_li {
    put_raw(out, prefix);
  }
  out.push(config_code(schema.tokenizer));
  put_u32(
    out,
    u32::try_from(schema.field_li.len()).unwrap_or(u32::MAX),
  );
  for spec in &schema.field_li {
    put_str(out, &spec.name);
    match &spec.kind {
      FieldKind::Text { weight } => {
        out.push(0);
        put_f32(out, *weight);
      }
      FieldKind::Tag {
        separator,
        case_sensitive,
      } => {
        out.push(1);
        put_str(out, separator);
        out.push(u8::from(*case_sensitive));
      }
      FieldKind::Numeric => out.push(2),
      FieldKind::Vector {
        algo,
        dim,
        metric,
        m,
        ef_construction,
        ef_runtime,
      } => {
        out.push(3);
        out.push(match algo {
          VectorAlgo::Flat => 0,
          VectorAlgo::Hnsw => 1,
        });
        put_u32(out, u32::try_from(*dim).unwrap_or(u32::MAX));
        out.push(metric_code(*metric));
        put_u32(out, u32::try_from(*m).unwrap_or(u32::MAX));
        put_u32(out, u32::try_from(*ef_construction).unwrap_or(u32::MAX));
        put_u32(out, u32::try_from(*ef_runtime).unwrap_or(u32::MAX));
      }
    }
    match &spec.source {
      FieldSource::Whole => out.push(0),
      FieldSource::Json(step_li) => {
        out.push(1);
        put_u32(out, u32::try_from(step_li.len()).unwrap_or(u32::MAX));
        for step in step_li {
          match step {
            JsonStep::Key(key) => {
              out.push(0);
              put_str(out, key);
            }
            JsonStep::Index(index) => {
              out.push(1);
              put_u64(out, u64::try_from(*index).unwrap_or(u64::MAX));
            }
          }
        }
      }
    }
    let flag =
      u8::from(spec.sortable) | (u8::from(spec.no_index) << 1) | (u8::from(spec.no_stem) << 2);
    out.push(flag);
  }
}

/// Decodes one schema.
fn decode_schema(reader: &mut Reader<'_>) -> Result<IndexSchema> {
  if reader.u8()? != SCHEMA_VERSION {
    return Err(Error::Corrupt(Box::from("schema version")));
  }
  let name = read_str(reader)?;
  let on = match reader.u8()? {
    0 => OnKind::Hash,
    1 => OnKind::Json,
    _ => return Err(Error::Corrupt(Box::from("schema ON kind"))),
  };
  let prefix_cnt = reader.u32()?;
  let mut prefix_li = Vec::with_capacity(prefix_cnt as usize);
  for _ in 0..prefix_cnt {
    prefix_li.push(read_key(&mut *reader)?);
  }
  let tokenizer = config_from_code(reader.u8()?)?;
  let field_cnt = reader.u32()?;
  let mut field_li = Vec::with_capacity(field_cnt as usize);
  for _ in 0..field_cnt {
    let name = read_str(&mut *reader)?;
    let kind = match reader.u8()? {
      0 => FieldKind::Text {
        weight: reader.f32()?,
      },
      1 => FieldKind::Tag {
        separator: read_str(&mut *reader)?,
        case_sensitive: reader.u8()? != 0,
      },
      2 => FieldKind::Numeric,
      3 => FieldKind::Vector {
        algo: match reader.u8()? {
          0 => VectorAlgo::Flat,
          1 => VectorAlgo::Hnsw,
          _ => return Err(Error::Corrupt(Box::from("vector algorithm"))),
        },
        dim: reader.u32()? as usize,
        metric: metric_from_code(reader.u8()?)?,
        m: reader.u32()? as usize,
        ef_construction: reader.u32()? as usize,
        ef_runtime: reader.u32()? as usize,
      },
      _ => return Err(Error::Corrupt(Box::from("field kind"))),
    };
    let source = match reader.u8()? {
      0 => FieldSource::Whole,
      1 => {
        let cnt = reader.u32()?;
        let mut step_li = Vec::with_capacity(cnt as usize);
        for _ in 0..cnt {
          match reader.u8()? {
            0 => step_li.push(JsonStep::Key(read_str(&mut *reader)?)),
            1 => step_li.push(JsonStep::Index(reader.u64()? as usize)),
            _ => return Err(Error::Corrupt(Box::from("json step"))),
          }
        }
        FieldSource::Json(step_li)
      }
      _ => return Err(Error::Corrupt(Box::from("field source"))),
    };
    let flag = reader.u8()?;
    field_li.push(FieldSpec {
      name,
      kind,
      source,
      sortable: flag & 1 != 0,
      no_index: flag & 2 != 0,
      no_stem: flag & 4 != 0,
    });
  }
  let mut schema = IndexSchema::new(&name, tokenizer)?;
  schema.on = on;
  schema.prefix_li = prefix_li;
  schema.field_li = field_li;
  Ok(schema)
}

/// Maps one distance metric onto its stable code.
const fn metric_code(metric: VectorMetric) -> u8 {
  match metric {
    VectorMetric::L2 => 0,
    VectorMetric::Cosine => 1,
    VectorMetric::InnerProduct => 2,
  }
}

/// Decodes one distance metric code.
fn metric_from_code(code: u8) -> Result<VectorMetric> {
  match code {
    0 => Ok(VectorMetric::L2),
    1 => Ok(VectorMetric::Cosine),
    2 => Ok(VectorMetric::InnerProduct),
    _ => Err(Error::Corrupt(Box::from("vector metric"))),
  }
}

/// Maps one tokenizer configuration onto its stable code.
fn config_code(cfg: TsConfig) -> u8 {
  match cfg {
    TsConfig::Auto => 0,
    TsConfig::Simple => 1,
    TsConfig::English => 2,
    TsConfig::German => 3,
    TsConfig::French => 4,
    TsConfig::Spanish => 5,
    TsConfig::Portuguese => 6,
    TsConfig::Italian => 7,
    TsConfig::Dutch => 8,
    TsConfig::Swedish => 9,
    TsConfig::Turkish => 10,
    TsConfig::Chinese => 11,
    TsConfig::Japanese => 12,
    TsConfig::Korean => 13,
    TsConfig::Russian => 14,
    TsConfig::Arabic => 15,
    TsConfig::Greek => MAX_TS_CONFIG_CODE,
  }
}

/// Decodes one tokenizer configuration code.
fn config_from_code(code: u8) -> Result<TsConfig> {
  Ok(match code {
    0 => TsConfig::Auto,
    1 => TsConfig::Simple,
    2 => TsConfig::English,
    3 => TsConfig::German,
    4 => TsConfig::French,
    5 => TsConfig::Spanish,
    6 => TsConfig::Portuguese,
    7 => TsConfig::Italian,
    8 => TsConfig::Dutch,
    9 => TsConfig::Swedish,
    10 => TsConfig::Turkish,
    11 => TsConfig::Chinese,
    12 => TsConfig::Japanese,
    13 => TsConfig::Korean,
    14 => TsConfig::Russian,
    15 => TsConfig::Arabic,
    16 => TsConfig::Greek,
    _ => return Err(Error::Corrupt(Box::from("tokenizer code"))),
  })
}
