//! Parser and filesystem discovery for standard PostgreSQL `.control` extension manifests.

use std::{
  borrow::Cow,
  fs::{read_dir, read_to_string},
  path::{Path, PathBuf},
};

use anydb_plugin_core::normalize_ext_name;
use anydb_spi_plugin::PluginManifest;
use ihash::{HashSet, HashSetExt};

use crate::error::{AbiError, Result};

/// Rejects extension names that could escape the configured search directory.
fn validate_ext_name(name: &str) -> Result<()> {
  if name.is_empty()
    || name.contains('/')
    || name.contains('\\')
    || name.contains("..")
    || name.chars().any(|ch| ch.is_control())
  {
    return Err(AbiError::ControlParse(format!(
      "invalid extension name \"{name}\""
    )));
  }
  Ok(())
}

/// Parsed PostgreSQL `.control` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgControl {
  /// Canonical extension name (derived from filename or `module_pathname`).
  pub name: String,
  /// Default installed version (`default_version`).
  pub default_version: String,
  /// Extension summary (`comment`).
  pub comment: String,
  /// Whether schema relocation is permitted (`relocatable`).
  pub relocatable: bool,
  /// Whether superuser privilege is required (`superuser`).
  pub superuser: bool,
  /// Whether non-superusers may install if trusted (`trusted`).
  pub trusted: bool,
  /// Optional default schema (`schema`).
  pub schema: Option<String>,
  /// Prerequisite extension names (`requires`).
  pub require_li: Vec<String>,
  /// Shared object path pattern (`module_pathname`, e.g. `$libdir/foo`).
  pub module_pathname: Option<String>,
  /// Alternate script directory (`directory`).
  pub directory: Option<String>,
  /// Directory on disk containing this `.control` file.
  pub control_dir: PathBuf,
}

impl PgControl {
  /// Converts this `.control` record into a shared [`PluginManifest`].
  #[must_use]
  pub fn to_manifest(&self) -> PluginManifest {
    PluginManifest {
      name: Cow::Owned(self.name.clone()),
      default_version: Cow::Owned(self.default_version.clone()),
      comment: Cow::Owned(self.comment.clone()),
      relocatable: self.relocatable,
      superuser: self.superuser,
      schema: self.schema.clone().map(Cow::Owned),
      require_li: Cow::Owned(self.require_li.iter().cloned().map(Cow::Owned).collect()),
      module_pathname: self.module_pathname.clone().map(Cow::Owned),
      feature_name: None,
    }
  }

  /// Parses a `.control` file's raw text for extension `ext_name`.
  pub fn parse(ext_name: &str, control_dir: PathBuf, raw: &str) -> Result<Self> {
    let mut ctrl = Self {
      name: normalize_ext_name(ext_name),
      default_version: String::from("1.0"),
      comment: String::new(),
      relocatable: false,
      superuser: true,
      trusted: false,
      schema: None,
      require_li: Vec::new(),
      module_pathname: None,
      directory: None,
      control_dir,
    };

    for raw_line in raw.lines() {
      let line = strip_comment(raw_line).trim();
      if line.is_empty() {
        continue;
      }
      let Some((key_raw, val_raw)) = line.split_once('=') else {
        return Err(AbiError::ControlParse(format!(
          "malformed line in control file for \"{ext_name}\": {line}"
        )));
      };
      let key = key_raw.trim().to_ascii_lowercase();
      let val = unquote_control_value(val_raw.trim());
      match key.as_str() {
        "default_version" => ctrl.default_version = val,
        "comment" => ctrl.comment = val,
        "relocatable" => ctrl.relocatable = parse_pg_bool(&val)?,
        "superuser" => ctrl.superuser = parse_pg_bool(&val)?,
        "trusted" => ctrl.trusted = parse_pg_bool(&val)?,
        "schema" => ctrl.schema = (!val.is_empty()).then_some(val),
        "module_pathname" => ctrl.module_pathname = (!val.is_empty()).then_some(val),
        "directory" => ctrl.directory = (!val.is_empty()).then_some(val),
        "requires" => {
          ctrl.require_li = val
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(normalize_ext_name)
            .collect();
        }
        "encoding" => {}
        _ => {}
      }
    }
    Ok(ctrl)
  }

  /// Locates all `.control` files across `search_dir_li` in priority order.
  #[must_use]
  pub fn discover_li(search_dir_li: &[PathBuf]) -> Vec<Self> {
    let mut out = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for dir in search_dir_li {
      let Ok(entry_li) = read_dir(dir) else {
        continue;
      };
      for entry in entry_li.flatten() {
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("control") {
          continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
          continue;
        };
        if let Ok(raw) = read_to_string(&path)
          && let Ok(ctrl) = Self::parse(stem, dir.clone(), &raw)
          && seen.insert(ctrl.name.clone())
        {
          out.push(ctrl);
        }
      }
    }
    out
  }

  /// Loads `<name>.control` from the first matching directory in `search_dir_li`.
  pub fn find(name: &str, search_dir_li: &[PathBuf]) -> Result<Option<Self>> {
    validate_ext_name(name)?;
    let norm = normalize_ext_name(name);
    for dir in search_dir_li {
      for candidate in [format!("{name}.control"), format!("{norm}.control")] {
        let path = dir.join(&candidate);
        if path.is_file() {
          let raw = read_to_string(&path)?;
          return Ok(Some(Self::parse(&norm, dir.clone(), &raw)?));
        }
      }
    }
    Ok(None)
  }

  /// Resolves the directory containing `--<version>.sql` scripts for this extension.
  #[must_use]
  pub fn script_dir(&self) -> PathBuf {
    match &self.directory {
      Some(rel) if Path::new(rel).is_absolute() => PathBuf::from(rel),
      Some(rel) => self.control_dir.join(rel),
      None => self.control_dir.clone(),
    }
  }
}

/// Strips trailing `# ...` comments outside single-quoted literals.
fn strip_comment(line: &str) -> &str {
  let mut in_quote = false;
  let bytes = line.as_bytes();
  let mut idx = 0;
  while idx < bytes.len() {
    match bytes[idx] {
      // A backslash escapes the next byte, including a quote (`\'`) inside a quoted value.
      b'\\' if in_quote => idx += 1,
      b'\'' => in_quote = !in_quote,
      b'#' if !in_quote => return &line[..idx],
      _ => {}
    }
    idx += 1;
  }
  line
}

/// Strips surrounding PostgreSQL single quotes and unescapes `''` / `\'`.
fn unquote_control_value(raw: &str) -> String {
  if raw.len() >= 2 && raw.starts_with('\'') && raw.ends_with('\'') {
    let inner = &raw[1..raw.len() - 1];
    return inner.replace("''", "'").replace("\\'", "'");
  }
  raw.to_owned()
}

fn parse_pg_bool(val: &str) -> Result<bool> {
  match val.trim().to_ascii_lowercase().as_str() {
    "true" | "t" | "yes" | "y" | "1" | "on" => Ok(true),
    "false" | "f" | "no" | "n" | "0" | "off" => Ok(false),
    other => Err(AbiError::ControlParse(format!(
      "invalid boolean \"{other}\" in .control file"
    ))),
  }
}

/// Request parameters for installing a `.control` + `.sql` extension.
#[derive(Debug, Clone, Copy, Default)]
pub struct ControlInstallReq<'a> {
  /// Extension name.
  pub name: &'a str,
  /// Optional target schema.
  pub schema: Option<&'a str>,
  /// Optional version override.
  pub version: Option<&'a str>,
  /// Recursively install missing prerequisites.
  pub cascade: bool,
}

/// Request parameters for upgrading an installed `.control` + `.sql` extension.
#[derive(Debug, Clone, Copy, Default)]
pub struct ControlUpdateReq<'a> {
  /// Extension name.
  pub name: &'a str,
  /// Currently installed version.
  pub from_ver: &'a str,
  /// Target version (`None` selects `.control` `default_version`).
  pub to_ver: Option<&'a str>,
  /// Installed target schema.
  pub schema: &'a str,
}
