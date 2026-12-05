//! `EXPLAIN (...)` option parsing aligned with PostgreSQL 19.

use crate::error::{Error, Result};

/// Requested output format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExplainFormat {
  /// Plain text.
  #[default]
  Text,
  /// PostgreSQL JSON array.
  Json,
  /// XML document.
  Xml,
  /// YAML document.
  Yaml,
}

impl ExplainFormat {
  /// Parses a `FORMAT` value without allocating.
  pub fn parse(text: &str) -> Result<Self> {
    if text.eq_ignore_ascii_case("text") {
      Ok(Self::Text)
    } else if text.eq_ignore_ascii_case("json") {
      Ok(Self::Json)
    } else if text.eq_ignore_ascii_case("xml") {
      Ok(Self::Xml)
    } else if text.eq_ignore_ascii_case("yaml") {
      Ok(Self::Yaml)
    } else {
      Err(Error::ExplainFormat(String::from(text)))
    }
  }
}

/// `SERIALIZE` output mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SerializeMode {
  /// Text output.
  Text,
  /// Binary output.
  Binary,
}

impl SerializeMode {
  /// Parses a `SERIALIZE` value.
  pub fn parse(text: &str) -> Result<Self> {
    if text.eq_ignore_ascii_case("text") || text.is_empty() {
      Ok(Self::Text)
    } else if text.eq_ignore_ascii_case("binary") {
      Ok(Self::Binary)
    } else {
      Err(Error::SerializeMode(String::from(text)))
    }
  }
}

/// Parsed `EXPLAIN (...)` option.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExplainOption {
  /// `ANALYZE`.
  pub analyze: bool,
  /// `VERBOSE`.
  pub verbose: bool,
  /// `COSTS`.
  pub cost: bool,
  /// `SETTINGS`.
  pub setting: bool,
  /// `BUFFERS`.
  pub buffer: bool,
  /// `WAL`.
  pub wal: bool,
  /// `TIMING`.
  pub timing: bool,
  /// `SUMMARY`.
  pub summary: bool,
  /// `MEMORY`.
  pub memory: bool,
  /// `SERIALIZE [TEXT|BINARY]`.
  pub serialize: Option<SerializeMode>,
  /// `GENERIC_PLAN`.
  pub generic_plan: bool,
  /// `TIKV`.
  pub tikv: bool,
  /// Requested `FORMAT`.
  pub format: ExplainFormat,
}

impl Default for ExplainOption {
  fn default() -> Self {
    Self {
      analyze: false,
      verbose: false,
      cost: true,
      setting: false,
      buffer: false,
      wal: false,
      timing: false,
      summary: false,
      memory: false,
      serialize: None,
      generic_plan: false,
      tikv: false,
      format: ExplainFormat::Text,
    }
  }
}

impl ExplainOption {
  /// Parses the bound `(name, value)` option pairs.
  ///
  /// The iterator yields owned or borrowed pairs implementing [`AsRef<str>`],
  /// so callers no longer clone every option into a `Vec<(String, String)>`.
  pub fn from_option_li<K, V>(option_li: impl IntoIterator<Item = (K, V)>) -> Result<Self>
  where
    K: AsRef<str>,
    V: AsRef<str>,
  {
    let mut option = Self::default();
    let mut timing_set = false;
    let mut summary_set = false;
    let mut buffer_set = false;
    for (name, value) in option_li {
      let name = name.as_ref();
      let value = value.as_ref();
      if name.eq_ignore_ascii_case("analyze") || name.eq_ignore_ascii_case("analyse") {
        option.analyze = parse_bool(name, value)?;
      } else if name.eq_ignore_ascii_case("verbose") {
        option.verbose = parse_bool(name, value)?;
      } else if name.eq_ignore_ascii_case("costs") {
        option.cost = parse_bool(name, value)?;
      } else if name.eq_ignore_ascii_case("settings") {
        option.setting = parse_bool(name, value)?;
      } else if name.eq_ignore_ascii_case("buffers") {
        option.buffer = parse_bool(name, value)?;
        buffer_set = true;
      } else if name.eq_ignore_ascii_case("wal") {
        option.wal = parse_bool(name, value)?;
      } else if name.eq_ignore_ascii_case("timing") {
        option.timing = parse_bool(name, value)?;
        timing_set = true;
      } else if name.eq_ignore_ascii_case("summary") {
        option.summary = parse_bool(name, value)?;
        summary_set = true;
      } else if name.eq_ignore_ascii_case("memory") {
        option.memory = parse_bool(name, value)?;
      } else if name.eq_ignore_ascii_case("generic_plan") {
        option.generic_plan = parse_bool(name, value)?;
      } else if name.eq_ignore_ascii_case("tikv") {
        option.tikv = parse_bool(name, value)?;
      } else if name.eq_ignore_ascii_case("format") {
        option.format = ExplainFormat::parse(value)?;
      } else if name.eq_ignore_ascii_case("serialize") {
        option.serialize = Some(SerializeMode::parse(value)?);
      } else {
        return Err(Error::UnknownOption(String::from(name)));
      }
    }
    if option.analyze && !timing_set {
      option.timing = true;
    }
    if option.analyze && !summary_set {
      option.summary = true;
    }
    if option.analyze && !buffer_set {
      option.buffer = true;
    }
    option.validate()?;
    Ok(option)
  }

  /// Rejects combinations PostgreSQL reports as errors.
  pub fn validate(&self) -> Result<()> {
    for (flag, option) in [
      (self.timing && !self.analyze, "TIMING"),
      (self.serialize.is_some() && !self.analyze, "SERIALIZE"),
    ] {
      if flag {
        return Err(Error::ExplainOption {
          option: String::from(option),
          reason: "requires ANALYZE",
        });
      }
    }
    for (flag, option) in [
      (self.setting, "SETTINGS"),
      (self.wal, "WAL"),
      (self.verbose, "VERBOSE"),
      (self.generic_plan, "GENERIC_PLAN"),
    ] {
      if flag {
        return Err(Error::ExplainOption {
          option: String::from(option),
          reason: "is not supported by this build",
        });
      }
    }
    if self.tikv && matches!(self.format, ExplainFormat::Xml | ExplainFormat::Yaml) {
      return Err(Error::ExplainOption {
        option: String::from("TIKV"),
        reason: "supports only TEXT and JSON output",
      });
    }
    Ok(())
  }
}

/// Parses a boolean option value, reporting the offending option name.
fn parse_bool(option: &str, value: &str) -> Result<bool> {
  if value.is_empty()
    || value.eq_ignore_ascii_case("true")
    || value.eq_ignore_ascii_case("on")
    || value.eq_ignore_ascii_case("yes")
    || value == "1"
  {
    return Ok(true);
  }
  if value.eq_ignore_ascii_case("false")
    || value.eq_ignore_ascii_case("off")
    || value.eq_ignore_ascii_case("no")
    || value == "0"
  {
    return Ok(false);
  }
  Err(Error::ExplainOption {
    option: String::from(option),
    reason: "requires a Boolean value",
  })
}
