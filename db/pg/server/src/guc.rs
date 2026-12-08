//! Session GUC handling that belongs to the wire front end.
//!
//! The engine owns most run-time parameters, but a few describe behaviour of the
//! session state machine itself. `anydb.on_conflict_defer_autoid` is one of
//! them: it gates whether an `AUTOINCREMENT` value is deferred until the
//! conflicting row is resolved. The server therefore answers `SET`, `SHOW` and
//! `RESET` for that name directly instead of forwarding them to the executor.

use core::str::from_utf8;

use anydb_engine_spi::SessionIdentity;
use anydb_parser::{AstArena, Expr, Literal, Node, NodeId, NodeList, Stmt, parse};
use anydb_pg_proto::{GucDelta, GucSetting, SqlSessionSpi};
use hipstr::LocalHipStr;

/// Wire parameter names that mirror a live session GUC.
///
/// The first element is the exact `ParameterStatus` name sent to the client;
/// the second is the lower-case key the executor overlay uses.
pub const PARAM_STATUS_KEY_LI: [(&str, &str); 8] = [
  ("DateStyle", "datestyle"),
  ("IntervalStyle", "intervalstyle"),
  ("TimeZone", "timezone"),
  ("client_encoding", "client_encoding"),
  ("standard_conforming_strings", "standard_conforming_strings"),
  ("application_name", "application_name"),
  ("is_superuser", "is_superuser"),
  ("session_authorization", "session_authorization"),
];

/// Reads the live value of one tracked `ParameterStatus` parameter.
#[must_use]
pub fn live_parameter<S: SqlSessionSpi>(session: &S, wire_name: &str) -> Option<String> {
  let key = PARAM_STATUS_KEY_LI
    .iter()
    .find(|(wire, _)| wire.eq_ignore_ascii_case(wire_name))?
    .1;
  session
    .get_guc(key)
    .map(|value| value.into_owned())
    .filter(|value| !value.is_empty())
}

/// Built-in fallback for one tracked `ParameterStatus` parameter.
///
/// Used when an executor does not retain a value after `RESET`.
#[must_use]
pub fn default_parameter(wire_name: &str) -> Option<&'static str> {
  Some(match wire_name {
    "DateStyle" => "ISO, MDY",
    "IntervalStyle" => "postgres",
    "TimeZone" => "UTC",
    "client_encoding" => "UTF8",
    "standard_conforming_strings" => "on",
    "application_name" => "",
    _ => return None,
  })
}

/// Live value of one tracked parameter, falling back to the login burst
/// values when the executor does not retain the setting.
#[must_use]
pub fn live_or_default<S: SqlSessionSpi>(
  session: &S,
  wire_name: &str,
  auth: &SessionIdentity,
) -> Option<String> {
  live_parameter(session, wire_name).or_else(|| match wire_name {
    "is_superuser" => Some(if auth.is_superuser { "on" } else { "off" }.to_owned()),
    "session_authorization" => Some(auth.role_name.to_string()),
    _ => default_parameter(wire_name).map(str::to_owned),
  })
}

/// Captures the tracked parameters already advertised at login.
///
/// Mirroring the startup burst exactly lets the first `SET` report only the
/// parameters that really changed.
#[must_use]
pub fn param_status_snapshot<S: SqlSessionSpi>(
  session: &S,
  auth: &SessionIdentity,
) -> Vec<(String, String)> {
  PARAM_STATUS_KEY_LI
    .iter()
    .filter_map(|&(wire, _)| {
      live_or_default(session, wire, auth).map(|value| (wire.to_owned(), value))
    })
    .collect()
}

/// Deferred auto-id behaviour exposed as a session GUC.
pub const ON_CONFLICT_DEFER_AUTOID: &str = "anydb.on_conflict_defer_autoid";
/// Value reported by `SHOW` for a boolean GUC that is enabled.
pub const GUC_ON: &str = "on";
/// Value reported by `SHOW` for a boolean GUC that is disabled.
pub const GUC_OFF: &str = "off";

/// One server-owned GUC command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GucCmd {
  /// Assign a boolean value.
  Set(bool),
  /// Reset to the built-in default.
  Reset,
  /// Report the current value.
  Show,
}

impl GucCmd {
  /// Completion tag PostgreSQL uses for this command.
  #[inline]
  pub const fn tag(self) -> &'static str {
    match self {
      Self::Set(_) => "SET",
      Self::Show => "SHOW",
      Self::Reset => "RESET",
    }
  }
}

/// Values the wire front end remembers between statements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GucState {
  /// Whether `ON CONFLICT` defers the auto-id allocation.
  pub on_conflict_defer_autoid: bool,
}

impl Default for GucState {
  #[inline]
  fn default() -> Self {
    Self {
      on_conflict_defer_autoid: true,
    }
  }
}

impl GucState {
  /// Creates the default state, in which deferred auto-ids are enabled.
  #[inline]
  pub const fn new() -> Self {
    Self {
      on_conflict_defer_autoid: true,
    }
  }

  /// Applies a server-owned command and returns the value for `SHOW`.
  #[inline]
  pub fn apply(&mut self, cmd: GucCmd) -> &'static str {
    match cmd {
      GucCmd::Set(value) => {
        self.on_conflict_defer_autoid = value;
        if value { GUC_ON } else { GUC_OFF }
      }
      GucCmd::Reset => {
        self.on_conflict_defer_autoid = true;
        GUC_ON
      }
      GucCmd::Show => {
        if self.on_conflict_defer_autoid {
          GUC_ON
        } else {
          GUC_OFF
        }
      }
    }
  }

  /// Value of `anydb.on_conflict_defer_autoid` as wire text.
  #[inline]
  pub const fn defer_autoid_text(self) -> &'static str {
    if self.on_conflict_defer_autoid {
      GUC_ON
    } else {
      GUC_OFF
    }
  }
}

/// Recognizes `SET`/`SHOW`/`RESET` of [`ON_CONFLICT_DEFER_AUTOID`].
///
/// The cheap byte scan keeps the parser off the hot path for every other
/// statement. A parse failure is reported as "not this GUC", so the engine
/// produces the authoritative syntax diagnostic.
#[must_use]
pub fn detect_guc_cmd(sql: &str) -> Option<GucCmd> {
  // A SET/SHOW/RESET first word is a cheap O(1) rejection for the vast majority
  // of statements, before any full-text scan.
  if !starts_with_guc_verb(sql) {
    return None;
  }
  if !contains_ascii_ci(sql.as_bytes(), ON_CONFLICT_DEFER_AUTOID.as_bytes()) {
    return None;
  }
  let parsed = parse(sql).ok()?;
  let stmt = parsed.stmt(*parsed.stmt_li.first()?);
  match stmt {
    Stmt::Set(set) => {
      // `SET LOCAL` is transaction-scoped and must reach the executor so its
      // rollback semantics stay authoritative.
      if set.local || !name_is_guc(&parsed.arena, set.name) {
        return None;
      }
      if set.is_default {
        // `SET ... TO DEFAULT` keeps the `SET` command tag.
        return Some(GucCmd::Set(true));
      }
      let value = first_value(&parsed.arena, set.value_li)?;
      boolean_value(value).map(GucCmd::Set)
    }
    Stmt::Show(show) => name_is_guc(&parsed.arena, show.name).then_some(GucCmd::Show),
    Stmt::Reset(reset) => name_is_guc(&parsed.arena, reset.name).then_some(GucCmd::Reset),
    _ => None,
  }
}

/// Whether `sql` begins with `SET`, `SHOW` or `RESET` after whitespace/comments.
fn starts_with_guc_verb(sql: &str) -> bool {
  let mut rest = sql.trim_start();
  loop {
    if let Some(tail) = rest.strip_prefix("--") {
      rest = tail
        .split_once('\n')
        .map_or("", |(_, next)| next)
        .trim_start();
    } else if let Some(tail) = rest.strip_prefix("/*") {
      rest = tail
        .split_once("*/")
        .map_or("", |(_, next)| next)
        .trim_start();
    } else {
      break;
    }
  }
  let bytes = rest.as_bytes();
  [b"set".as_slice(), b"show".as_slice(), b"reset".as_slice()]
    .iter()
    .any(|verb| {
      bytes.len() > verb.len()
        && bytes[..verb.len()].eq_ignore_ascii_case(verb)
        && (bytes[verb.len()].is_ascii_whitespace() || matches!(bytes[verb.len()], b'\'' | b'"'))
    })
}

/// Case-insensitive byte substring search.
fn contains_ascii_ci(haystack: &[u8], needle: &[u8]) -> bool {
  if needle.is_empty() || needle.len() > haystack.len() {
    return needle.is_empty();
  }
  haystack
    .windows(needle.len())
    .any(|window| window.eq_ignore_ascii_case(needle))
}

/// Whether a parsed name resolves to the server-owned GUC.
fn name_is_guc(arena: &AstArena<'_>, name: NodeList) -> bool {
  let mut part_li = NamePart::default();
  for id in arena.list_iter(name) {
    push_name_part(arena, id, &mut part_li);
  }
  part_li.matches(ON_CONFLICT_DEFER_AUTOID)
}

/// Fixed-size holder for the two-part qualified GUC name.
#[derive(Default)]
struct NamePart<'a> {
  /// First component.
  first: Option<&'a str>,
  /// Second component.
  second: Option<&'a str>,
  /// Whether a third or later component appeared.
  extra: bool,
}

impl NamePart<'_> {
  /// Whether the two components spell `anydb.on_conflict_defer_autoid`.
  fn matches(&self, full: &str) -> bool {
    let (schema, name) = match full.split_once('.') {
      Some(pair) => pair,
      None => return false,
    };
    !self.extra
      && matches!(
        (self.first, self.second),
        (Some(first), Some(second))
          if first.eq_ignore_ascii_case(schema) && second.eq_ignore_ascii_case(name)
      )
  }
}

/// Records one name component from an arena node.
fn push_name_part<'a>(arena: &'a AstArena<'a>, id: NodeId, out: &mut NamePart<'a>) {
  match arena.node(id) {
    Node::Ident(ident) => set_part(out, ident.name.as_str()),
    Node::Name { part_li, .. } => {
      for part in arena.list_iter(*part_li) {
        push_name_part(arena, part, out);
      }
    }
    _ => {}
  }
}

/// Stores the next free component.
fn set_part<'a>(out: &mut NamePart<'a>, part: &'a str) {
  if out.first.is_none() {
    out.first = Some(part);
  } else if out.second.is_none() {
    out.second = Some(part);
  } else {
    out.extra = true;
  }
}

/// Extracts the text of the first assignment value.
fn first_value<'a>(arena: &'a AstArena<'a>, value_li: NodeList) -> Option<&'a str> {
  let id = *arena.list_slice(value_li).first()?;
  match arena.node(id) {
    Node::Ident(ident) => Some(ident.name.as_str()),
    Node::Expr(Expr::Literal { lit, .. }) => literal_text(lit),
    _ => None,
  }
}

/// Text of a literal assignment value.
fn literal_text<'a>(lit: &'a Literal<'a>) -> Option<&'a str> {
  match lit {
    Literal::String { value, .. } => Some(value.as_str()),
    Literal::Number { text, .. } => Some(text),
    Literal::Bool(true) => Some("true"),
    Literal::Bool(false) => Some("false"),
    Literal::Null => None,
  }
}

/// Parses a PostgreSQL boolean assignment.
fn boolean_value(value: &str) -> Option<bool> {
  let value = value.trim();
  if value.eq_ignore_ascii_case("on")
    || value.eq_ignore_ascii_case("true")
    || value.eq_ignore_ascii_case("yes")
    || value == "1"
  {
    Some(true)
  } else if value.eq_ignore_ascii_case("off")
    || value.eq_ignore_ascii_case("false")
    || value.eq_ignore_ascii_case("no")
    || value == "0"
  {
    Some(false)
  } else {
    None
  }
}

/// Appends one setting to a copy-on-write session overlay.
#[inline]
pub fn push_setting(delta: &mut GucDelta, key: &str, val: &str) {
  for setting in &mut delta.setting_li {
    if setting.key.as_str() == key {
      setting.val = LocalHipStr::from(val.to_owned());
      return;
    }
  }
  delta.setting_li.push(GucSetting {
    key: LocalHipStr::from(key.to_owned()),
    val: LocalHipStr::from(val.to_owned()),
  });
}

/// Decodes verifier bytes as UTF-8 wire text.
#[inline]
pub fn verifier_text(raw: &[u8]) -> Option<&str> {
  from_utf8(raw).ok()
}
