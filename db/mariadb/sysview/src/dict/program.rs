//! Stored-routine and trigger rows of the dictionary views.
//!
//! The server publishes one [`DictProgram`] entry per persisted routine and
//! trigger of every tenant it serves. The renderer slices the submitted
//! definition text into the body, the trigger firing parts and the parameter
//! declarations, so `information_schema.ROUTINES`, `.TRIGGERS` and
//! `.PARAMETERS` render the same directory truth the listener keeps.
//!
//! `information_schema.EVENTS` stays an empty row set by design: `CREATE
//! EVENT` has no parser, persistence or scheduler in this engine yet, so a
//! scheduled-event directory row would be fabricated data.

use anydb_base::write_date;

use super::{
  DictRow, DictSession, DictValue,
  scan::{Scan, parse_param, parse_param_type, split_top_level},
  text, text_opt,
};
use crate::meta::{CHARSET_SPEC_LI, COLLATION_SPEC_LI};

/// Character set spelled by every routine definition column.
const DEFAULT_CHARSET: &str = "utf8mb4";

/// Fallback `SQL_MODE` when the caller publishes no session value.
pub const DEFAULT_SQL_MODE: &str =
  "STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION";

/// Milliseconds of one civil day.
const MS_PER_DAY: u64 = 86_400_000;

/// Class of one published program entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DictProgramKind {
  /// `CREATE PROCEDURE`.
  Procedure,
  /// `CREATE FUNCTION`.
  Function,
  /// `CREATE TRIGGER`.
  Trigger,
}

impl DictProgramKind {
  /// MariaDB object keyword spelled by `ROUTINE_TYPE` and `SHOW ... STATUS`.
  #[must_use]
  pub const fn type_text(self) -> &'static str {
    match self {
      Self::Procedure => "PROCEDURE",
      Self::Function => "FUNCTION",
      Self::Trigger => "TRIGGER",
    }
  }
}

/// One routine parameter rendered by `PARAMETERS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DictParam {
  /// Passing mode, empty for the function return row.
  pub mode: &'static str,
  /// Parameter name, empty for the function return row.
  pub name: String,
  /// Base type word, for example `varchar`.
  pub data_type: String,
  /// Full type spelling, for example `varchar(20)`.
  pub dtd: String,
  /// Declared character length of character types.
  pub char_len: Option<u64>,
  /// Declared decimal precision of numeric types.
  pub num_precision: Option<u64>,
  /// Declared decimal scale of numeric types.
  pub num_scale: Option<i64>,
  /// Declared fractional-second precision of temporal types.
  pub datetime_precision: Option<u64>,
  /// Whether the type carries the default character set.
  pub with_charset: bool,
}

/// One published stored program of one tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DictProgram {
  /// Owning tenant.
  pub tenant: u64,
  /// Object class.
  pub kind: DictProgramKind,
  /// Database holding the object.
  pub db: String,
  /// Unqualified object name.
  pub name: String,
  /// Submitted `CREATE` text.
  pub raw: String,
  /// Triggered table, empty for routines.
  pub table: String,
  /// `DEFINER` account as `user@host`.
  pub definer: String,
  /// Creation instant in Unix milliseconds, `0` when unknown.
  pub created_ms: u64,
}

impl DictProgram {
  /// Submitted body text, that is everything after the definition header.
  #[must_use]
  pub fn body(&self) -> &str {
    let mut scan = Scan::new(&self.raw);
    scan.eat_header(self.kind);
    scan.rest().trim().trim_end_matches(';').trim_end()
  }

  /// Firing moment of a trigger, empty for routines.
  #[must_use]
  pub fn timing(&self) -> &'static str {
    let mut scan = Scan::new(&self.raw);
    scan.eat_routine_head(self.kind);
    if scan.eat_word("BEFORE") {
      "BEFORE"
    } else if scan.eat_word("AFTER") {
      "AFTER"
    } else {
      ""
    }
  }

  /// Firing statement class of a trigger, empty for routines.
  #[must_use]
  pub fn event(&self) -> &'static str {
    let mut scan = Scan::new(&self.raw);
    scan.eat_routine_head(self.kind);
    if !scan.eat_word("BEFORE") {
      let _ = scan.eat_word("AFTER");
    }
    for word in ["INSERT", "UPDATE", "DELETE"] {
      if scan.eat_word(word) {
        return word;
      }
    }
    ""
  }

  /// Bare table name of the triggered table reference.
  #[must_use]
  pub fn table_name(&self) -> String {
    self.table.rsplit('.').next().unwrap_or_default().to_owned()
  }

  /// Qualifying database of the triggered table reference.
  #[must_use]
  pub fn table_db(&self) -> String {
    let head = self.table.split('.').next().unwrap_or_default();
    if self.table.contains('.') && !head.is_empty() {
      head.to_owned()
    } else {
      self.db.clone()
    }
  }

  /// Declared parameters in declaration order.
  #[must_use]
  pub fn param_li(&self) -> Vec<DictParam> {
    if self.kind == DictProgramKind::Trigger {
      return Vec::new();
    }
    let mut scan = Scan::new(&self.raw);
    scan.eat_routine_head(self.kind);
    let Some((start, end)) = scan.skip_paren_group() else {
      return Vec::new();
    };
    split_top_level(&self.raw[start..end], ',')
      .into_iter()
      .filter_map(parse_param)
      .collect()
  }

  /// Function return descriptor, `None` for procedures and triggers.
  #[must_use]
  pub fn return_param(&self) -> Option<DictParam> {
    if self.kind != DictProgramKind::Function {
      return None;
    }
    let mut scan = Scan::new(&self.raw);
    scan.eat_routine_head(self.kind);
    let _ = scan.skip_paren_group();
    if !scan.eat_word("RETURNS") {
      return None;
    }
    let (start, end) = scan.type_span();
    let mut param = parse_param_type(scan.s[start..end].trim())?;
    param.mode = "";
    Some(param)
  }

  /// `CREATED` / `LAST_ALTERED` spelling, empty when the payload predates
  /// the `PRG2` format and carried no creation instant.
  #[must_use]
  pub fn created_text(&self) -> String {
    render_ms(self.created_ms)
  }
}

/// Renders one Unix millisecond instant as MariaDB `datetime` text.
#[must_use]
pub fn render_ms(ms: u64) -> String {
  if ms == 0 {
    return String::new();
  }
  let day = i32::try_from(ms / MS_PER_DAY).unwrap_or(i32::MAX);
  let micro = i64::try_from((ms % MS_PER_DAY).saturating_mul(1000)).unwrap_or(0);
  let mut out = String::with_capacity(19);
  // Both writers only append ASCII digits and separators, so formatting an
  // in-memory string cannot fail.
  let _ = write_date(&mut out, day);
  out.push(' ');
  let _ = anydb_base::write_time(&mut out, micro);
  out
}

/// Character set spelled by the definition columns of the dictionary views.
#[must_use]
pub fn default_charset_name() -> &'static str {
  charset_default().0
}

/// Default collation spelled by the definition columns of the dictionary views.
#[must_use]
pub fn default_collation_name() -> &'static str {
  collation_name()
}

/// Name, default collation and octet length of the default character set,
/// resolved from the listener character-set table.
fn charset_default() -> (&'static str, &'static str, u64) {
  match CHARSET_SPEC_LI
    .iter()
    .find(|spec| spec.name == DEFAULT_CHARSET)
  {
    Some(spec) => (spec.name, spec.default_collation, spec.maxlen),
    None => (DEFAULT_CHARSET, "", 1),
  }
}

/// Default collation name declared by the listener metadata.
fn collation_name() -> &'static str {
  let (_, collation, _) = charset_default();
  if collation.is_empty() {
    return COLLATION_SPEC_LI
      .iter()
      .find(|collation| collation.is_default && collation.charset == DEFAULT_CHARSET)
      .map_or(DEFAULT_CHARSET, |collation| collation.name);
  }
  collation
}

/// Renders the caller-visible `SQL_MODE` spelling.
fn sql_mode_text(session: &DictSession<'_>) -> String {
  for var in session.var_li {
    if var.name.eq_ignore_ascii_case("sql_mode") {
      return var.value.clone();
    }
  }
  String::from(DEFAULT_SQL_MODE)
}

/// Whether `program` is visible to the calling session.
fn is_visible(program: &DictProgram, session: &DictSession<'_>) -> bool {
  program.tenant == session.tenant_id.get()
    && (session.is_admin || program.db.eq_ignore_ascii_case(session.db_name))
}

/// Visible programs sorted by database, name and class.
fn visible_sorted<'a>(
  program_li: &'a [DictProgram],
  session: &DictSession<'_>,
) -> Vec<&'a DictProgram> {
  let mut out: Vec<&DictProgram> = program_li
    .iter()
    .filter(|program| is_visible(program, session))
    .collect();
  out.sort_by(|left, right| {
    left
      .db
      .cmp(&right.db)
      .then_with(|| left.name.cmp(&right.name))
      .then_with(|| left.kind.type_text().cmp(right.kind.type_text()))
  });
  out
}

/// Renders `information_schema.ROUTINES`.
pub(super) fn routine_row_li(
  program_li: &[DictProgram],
  session: &DictSession<'_>,
) -> Vec<DictRow> {
  let mode = sql_mode_text(session);
  visible_sorted(program_li, session)
    .into_iter()
    .map(|program| routine_row(program, &mode))
    .collect()
}

/// Builds one `ROUTINES` row.
fn routine_row(program: &DictProgram, mode: &str) -> DictRow {
  let return_param = program.return_param();
  let data_type = return_param
    .as_ref()
    .map_or(String::new(), |param| param.data_type.clone());
  let char_len = return_param.as_ref().and_then(|param| param.char_len);
  let precision = return_param.as_ref().and_then(|param| param.num_precision);
  let scale = return_param.as_ref().and_then(|param| param.num_scale);
  let created = program.created_text();
  let (charset, ..) = charset_default();
  vec![
    text(&program.name),
    text("def"),
    text(&program.db),
    text(&program.name),
    text(program.kind.type_text()),
    text(&data_type),
    char_len.map_or(DictValue::Null, |len| {
      DictValue::Int(i64::try_from(len).unwrap_or(0))
    }),
    precision.map_or(DictValue::Null, DictValue::Uint),
    scale.map_or(DictValue::Null, DictValue::Int),
    return_param.map_or(DictValue::Null, |param| text(&param.dtd)),
    text("SQL"),
    text(program.body()),
    text("NO"),
    text("CONTAINS SQL"),
    text("DEFINER"),
    text(&program.definer),
    text(mode),
    text(""),
    text(charset),
    text(collation_name()),
    text(collation_name()),
    text_opt((!created.is_empty()).then_some(created.as_str())),
    text_opt((!created.is_empty()).then_some(created.as_str())),
  ]
}

/// Renders `information_schema.TRIGGERS`.
pub(super) fn trigger_row_li(
  program_li: &[DictProgram],
  session: &DictSession<'_>,
) -> Vec<DictRow> {
  let mode = sql_mode_text(session);
  visible_sorted(program_li, session)
    .into_iter()
    .filter(|program| program.kind == DictProgramKind::Trigger)
    .map(|program| trigger_row(program, &mode))
    .collect()
}

/// Builds one `TRIGGERS` row.
fn trigger_row(program: &DictProgram, mode: &str) -> DictRow {
  let created = program.created_text();
  let (charset, ..) = charset_default();
  vec![
    text("def"),
    text(&program.table_db()),
    text(&program.name),
    text(program.event()),
    text("def"),
    text(&program.table_db()),
    text(&program.table_name()),
    DictValue::Uint(0),
    DictValue::Null,
    text(program.body()),
    text("ROW"),
    text(program.timing()),
    text(mode),
    text(&program.definer),
    text(charset),
    text(collation_name()),
    text(collation_name()),
    text_opt((!created.is_empty()).then_some(created.as_str())),
  ]
}

/// Renders `information_schema.PARAMETERS`.
pub(super) fn parameter_row_li(
  program_li: &[DictProgram],
  session: &DictSession<'_>,
) -> Vec<DictRow> {
  let mut out = Vec::new();
  for program in visible_sorted(program_li, session) {
    if program.kind == DictProgramKind::Trigger {
      continue;
    }
    let type_text = program.kind.type_text();
    if let Some(return_param) = program.return_param() {
      out.push(param_row(program, &return_param, 0, type_text));
    }
    for (index, param) in program.param_li().into_iter().enumerate() {
      let position = u64::try_from(index).unwrap_or(0).saturating_add(1);
      out.push(param_row(program, &param, position, type_text));
    }
  }
  out
}

/// Builds one `PARAMETERS` row.
fn param_row(program: &DictProgram, param: &DictParam, position: u64, type_text: &str) -> DictRow {
  let (charset, _, octet_scale) = charset_default();
  let octet_len = param.char_len.map(|len| len.saturating_mul(octet_scale));
  vec![
    text("def"),
    text(&program.db),
    text(&program.name),
    DictValue::Int(i64::try_from(position).unwrap_or(0)),
    text_opt((!param.mode.is_empty()).then_some(param.mode)),
    text_opt((!param.name.is_empty()).then_some(param.name.as_str())),
    text(&param.data_type),
    param.char_len.map_or(DictValue::Null, |len| {
      DictValue::Int(i64::try_from(len).unwrap_or(0))
    }),
    octet_len.map_or(DictValue::Null, |len| {
      DictValue::Int(i64::try_from(len).unwrap_or(0))
    }),
    param.num_precision.map_or(DictValue::Null, DictValue::Uint),
    param.num_scale.map_or(DictValue::Null, DictValue::Int),
    param
      .datetime_precision
      .map_or(DictValue::Null, DictValue::Uint),
    text_opt(param.with_charset.then_some(charset)),
    text_opt(param.with_charset.then_some(collation_name())),
    text(&param.dtd),
    text(type_text),
  ]
}

/// Renders `information_schema.EVENTS`.
///
/// Deliberately empty: the engine has no `CREATE EVENT` parser, persistence
/// or scheduler, so there is no truthful row source. This boundary is locked
/// by the wire regression `events_directory_stays_empty`.
pub(super) fn event_row_li() -> Vec<DictRow> {
  Vec::new()
}
