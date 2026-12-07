//! `FT.CREATE` schema registry: field types, prefixes and language.

use anydb_fts_core::TsConfig;

use crate::{
  error::{Error, Result},
  vector::{VectorAlgo, VectorMetric},
};

/// Maximum accepted vector dimension.
pub const MAX_VECTOR_DIM: usize = 65_536;
/// Maximum accepted index name length.
pub const MAX_INDEX_NAME_LEN: usize = 128;
/// Maximum accepted field count per index.
pub const MAX_FIELD_CNT: usize = 128;

/// Declared type of one schema field.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldKind {
  /// Tokenized text indexed through `anydb_fts_core`.
  Text {
    /// Ranking weight, default `1.0`.
    weight: f32,
  },
  /// Exact tag list split by `separator`.
  Tag {
    /// Tag separator.
    separator: Box<str>,
    /// Whether tag matching preserves case.
    case_sensitive: bool,
  },
  /// Finite numeric value used by ranges and sorting.
  Numeric,
  /// Dense vector used by KNN.
  Vector {
    /// Candidate algorithm.
    algo: VectorAlgo,
    /// Exact dimension.
    dim: usize,
    /// Distance metric.
    metric: VectorMetric,
    /// Optional HNSW search width remembered for `FT.INFO`.
    ef_runtime: Option<usize>,
  },
}

impl FieldKind {
  /// Schema type name reported by `FT.INFO`.
  #[must_use]
  pub const fn name(&self) -> &'static str {
    match self {
      Self::Text { .. } => "TEXT",
      Self::Tag { .. } => "TAG",
      Self::Numeric => "NUMERIC",
      Self::Vector { .. } => "VECTOR",
    }
  }

  /// Ranking weight of a text field.
  #[must_use]
  pub const fn text_weight(&self) -> Option<f32> {
    match self {
      Self::Text { weight } => Some(*weight),
      _ => None,
    }
  }

  /// Tag separator and case sensitivity.
  #[must_use]
  pub fn tag_cfg(&self) -> Option<(&str, bool)> {
    match self {
      Self::Tag {
        separator,
        case_sensitive,
      } => Some((separator, *case_sensitive)),
      _ => None,
    }
  }

  /// Vector dimension of a vector field.
  #[must_use]
  pub const fn vector_dim(&self) -> Option<usize> {
    match self {
      Self::Vector { dim, .. } => Some(*dim),
      _ => None,
    }
  }

  /// Vector metric of a vector field.
  #[must_use]
  pub const fn vector_metric(&self) -> Option<VectorMetric> {
    match self {
      Self::Vector { metric, .. } => Some(*metric),
      _ => None,
    }
  }

  /// Vector algorithm of a vector field.
  #[must_use]
  pub const fn vector_algo(&self) -> Option<VectorAlgo> {
    match self {
      Self::Vector { algo, .. } => Some(*algo),
      _ => None,
    }
  }
}

/// One named schema field.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldSpec {
  /// Field name.
  pub name: Box<str>,
  /// Declared kind and options.
  pub kind: FieldKind,
}

/// Declarative schema of one `FT.CREATE` index.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexSchema {
  /// Index name.
  pub name: Box<str>,
  /// Key prefixes claimed by the index.
  pub prefix_li: Vec<Box<str>>,
  /// Multilingual tokenizer used by every `TEXT` field.
  pub tokenizer: TsConfig,
  /// Ordered schema fields; the position is the stable field id.
  pub field_li: Vec<FieldSpec>,
}

impl IndexSchema {
  /// Starts one schema with an empty field list.
  pub fn new(name: &str, tokenizer: TsConfig) -> Result<Self> {
    validate_index_name(name)?;
    Ok(Self {
      name: Box::from(name),
      prefix_li: Vec::new(),
      tokenizer,
      field_li: Vec::new(),
    })
  }

  /// Appends one text field.
  pub fn add_text(&mut self, name: &str, weight: f32) -> Result<()> {
    if !weight.is_finite() || weight < 0.0 {
      return Err(Error::Schema(Box::from(
        "text weight must be finite and non-negative",
      )));
    }
    self.push(FieldSpec {
      name: Box::from(name),
      kind: FieldKind::Text { weight },
    })
  }

  /// Appends one tag field.
  pub fn add_tag(&mut self, name: &str, separator: &str, case_sensitive: bool) -> Result<()> {
    if separator.is_empty() {
      return Err(Error::Schema(Box::from("tag separator must not be empty")));
    }
    self.push(FieldSpec {
      name: Box::from(name),
      kind: FieldKind::Tag {
        separator: Box::from(separator),
        case_sensitive,
      },
    })
  }

  /// Appends one numeric field.
  pub fn add_numeric(&mut self, name: &str) -> Result<()> {
    self.push(FieldSpec {
      name: Box::from(name),
      kind: FieldKind::Numeric,
    })
  }

  /// Appends one vector field.
  pub fn add_vector(
    &mut self,
    name: &str,
    algo: VectorAlgo,
    dim: usize,
    metric: VectorMetric,
  ) -> Result<()> {
    if dim == 0 || dim > MAX_VECTOR_DIM {
      return Err(Error::Schema(Box::from("vector dimension out of range")));
    }
    self.push(FieldSpec {
      name: Box::from(name),
      kind: FieldKind::Vector {
        algo,
        dim,
        metric,
        ef_runtime: None,
      },
    })
  }

  fn push(&mut self, spec: FieldSpec) -> Result<()> {
    if spec.name.is_empty() {
      return Err(Error::Schema(Box::from("field name must not be empty")));
    }
    if self.field_li.len() >= MAX_FIELD_CNT {
      return Err(Error::Schema(Box::from("too many schema fields")));
    }
    if self.field(&spec.name).is_some() {
      return Err(Error::Schema(Box::from("duplicate schema field")));
    }
    self.field_li.push(spec);
    Ok(())
  }

  /// Field id and declaration, where the id is the stable position.
  #[must_use]
  pub fn field(&self, name: &str) -> Option<(u32, &FieldSpec)> {
    self
      .field_li
      .iter()
      .position(|spec| spec.name.as_ref() == name)
      .and_then(|pos| u32::try_from(pos).ok())
      .and_then(|pos| self.field_li.get(pos as usize).map(|spec| (pos, spec)))
  }

  /// Iterates over text fields and their ids.
  pub fn text_field_li(&self) -> impl Iterator<Item = (u32, &FieldSpec)> + '_ {
    self
      .field_li
      .iter()
      .enumerate()
      .filter(|(_, spec)| matches!(spec.kind, FieldKind::Text { .. }))
      .filter_map(|(pos, spec)| u32::try_from(pos).ok().map(|pos| (pos, spec)))
  }

  /// Parses the arguments following `FT.CREATE`.
  pub fn parse_create(arg_li: &[&str]) -> Result<Self> {
    let mut reader = ArgReader::new(arg_li);
    let name = reader.next("index name")?;
    let mut schema = Self::new(name, TsConfig::Auto)?;
    loop {
      let token = reader.next("schema option")?;
      if token.eq_ignore_ascii_case("ON") {
        let kind = reader.next("ON kind")?;
        if !kind.eq_ignore_ascii_case("HASH") && !kind.eq_ignore_ascii_case("JSON") {
          return Err(Error::Schema(Box::from("ON only accepts HASH or JSON")));
        }
      } else if token.eq_ignore_ascii_case("PREFIX") {
        let cnt = reader.usize("PREFIX count")?;
        for _ in 0..cnt {
          schema
            .prefix_li
            .push(Box::from(reader.next("PREFIX value")?));
        }
      } else if token.eq_ignore_ascii_case("LANGUAGE") {
        let raw = reader.next("LANGUAGE value")?;
        schema.tokenizer =
          TsConfig::from_name(raw).ok_or_else(|| Error::Schema(Box::from("unknown language")))?;
      } else if token.eq_ignore_ascii_case("SCHEMA") {
        break;
      } else {
        return Err(Error::Schema(Box::from("unknown create option")));
      }
    }
    while reader.has_next() {
      schema.parse_field(&mut reader)?;
    }
    if schema.field_li.is_empty() {
      return Err(Error::Schema(Box::from("schema declares no field")));
    }
    Ok(schema)
  }

  fn parse_field(&mut self, reader: &mut ArgReader<'_>) -> Result<()> {
    let name = reader.next("field name")?;
    let kind = reader.next("field type")?;
    if kind.eq_ignore_ascii_case("TEXT") {
      let mut weight = 1.0_f32;
      while reader.peek_is("WEIGHT") {
        reader.next("WEIGHT")?;
        let raw = reader.next("WEIGHT value")?;
        weight = raw
          .parse::<f32>()
          .map_err(|_| Error::Schema(Box::from("invalid text weight")))?;
      }
      self.add_text(name, weight)
    } else if kind.eq_ignore_ascii_case("TAG") {
      let mut separator = ",";
      let mut case_sensitive = false;
      loop {
        if reader.peek_is("SEPARATOR") {
          reader.next("SEPARATOR")?;
          separator = reader.next("SEPARATOR value")?;
        } else if reader.peek_is("CASESENSITIVE") {
          reader.next("CASESENSITIVE")?;
          case_sensitive = true;
        } else {
          break;
        }
      }
      self.add_tag(name, separator, case_sensitive)
    } else if kind.eq_ignore_ascii_case("NUMERIC") {
      self.add_numeric(name)
    } else if kind.eq_ignore_ascii_case("VECTOR") {
      let algo_name = reader.next("VECTOR algorithm")?;
      let algo = VectorAlgo::from_name(algo_name)
        .ok_or_else(|| Error::Schema(Box::from("unknown vector algorithm")))?;
      let attr_cnt = reader.usize("VECTOR attribute count")?;
      if !attr_cnt.is_multiple_of(2) {
        return Err(Error::Schema(Box::from(
          "VECTOR attribute count must be even",
        )));
      }
      let mut dim = None;
      let mut metric = None;
      let mut ef_runtime = None;
      let mut consumed = 0_usize;
      while consumed < attr_cnt {
        let attr = reader.next("VECTOR attribute")?;
        let value = reader.next("VECTOR attribute value")?;
        consumed += 2;
        if attr.eq_ignore_ascii_case("TYPE") {
          if !value.eq_ignore_ascii_case("FLOAT32") {
            return Err(Error::Schema(Box::from(
              "only FLOAT32 vectors are supported",
            )));
          }
        } else if attr.eq_ignore_ascii_case("DIM") {
          dim = Some(
            value
              .parse::<usize>()
              .map_err(|_| Error::Schema(Box::from("invalid vector dimension")))?,
          );
        } else if attr.eq_ignore_ascii_case("DISTANCE_METRIC") {
          metric = Some(
            VectorMetric::from_name(value)
              .ok_or_else(|| Error::Schema(Box::from("unknown distance metric")))?,
          );
        } else if attr.eq_ignore_ascii_case("EF_RUNTIME") {
          ef_runtime = Some(
            value
              .parse::<usize>()
              .map_err(|_| Error::Schema(Box::from("invalid EF_RUNTIME")))?,
          );
        } else if attr.eq_ignore_ascii_case("M") || attr.eq_ignore_ascii_case("EF_CONSTRUCTION") {
          value
            .parse::<usize>()
            .map_err(|_| Error::Schema(Box::from("invalid HNSW parameter")))?;
        } else {
          return Err(Error::Schema(Box::from("unknown vector attribute")));
        }
      }
      let dim = dim.ok_or_else(|| Error::Schema(Box::from("vector DIM is required")))?;
      let metric =
        metric.ok_or_else(|| Error::Schema(Box::from("vector DISTANCE_METRIC is required")))?;
      self.add_vector(name, algo, dim, metric)?;
      if let Some(last) = self.field_li.last_mut()
        && let FieldKind::Vector {
          ef_runtime: slot, ..
        } = &mut last.kind
      {
        *slot = ef_runtime;
      }
      Ok(())
    } else {
      Err(Error::Schema(Box::from("unknown field type")))
    }
  }
}

/// Sequential argument reader with contextual errors.
struct ArgReader<'a> {
  arg_li: &'a [&'a str],
  pos: usize,
}

impl<'a> ArgReader<'a> {
  fn new(arg_li: &'a [&'a str]) -> Self {
    Self { arg_li, pos: 0 }
  }

  fn has_next(&self) -> bool {
    self.pos < self.arg_li.len()
  }

  fn next(&mut self, what: &str) -> Result<&'a str> {
    let value = self
      .arg_li
      .get(self.pos)
      .copied()
      .ok_or_else(|| Error::Schema(Box::from(format!("missing {what}"))))?;
    self.pos += 1;
    Ok(value)
  }

  fn peek_is(&self, expected: &str) -> bool {
    self
      .arg_li
      .get(self.pos)
      .is_some_and(|value| value.eq_ignore_ascii_case(expected))
  }

  fn usize(&mut self, what: &str) -> Result<usize> {
    let raw = self.next(what)?;
    raw
      .parse::<usize>()
      .map_err(|_| Error::Schema(Box::from(format!("invalid {what}"))))
  }
}

/// Rejects empty, oversized and whitespace-carrying index names.
pub fn validate_index_name(name: &str) -> Result<()> {
  if name.is_empty() || name.len() > MAX_INDEX_NAME_LEN {
    return Err(Error::InvalidName);
  }
  if name.chars().any(char::is_whitespace) {
    return Err(Error::InvalidName);
  }
  Ok(())
}
