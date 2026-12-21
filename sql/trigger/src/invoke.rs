//! Async path-based `anydb.invoke('/path')` trigger descriptor and outbox codec.
//!
//! Uses a zero-dependency JSON encoding aligned with `anydb_worker_trigger`'s
//! `SerOutbox` wire schema and `trg/outbox/{next_attempt_ms:020}/{event_id:020}`
//! key layout so shard dispatchers poll rows staged in the originating SQL
//! transaction without coupling `anydb_trigger` to the worker runtime.

use core::fmt::Write;

use hipstr::LocalHipStr;

use crate::error::EngineError;

/// Canonical schema-qualified trigger function name for async worker invocation.
pub const ANYDB_INVOKE_FN: &str = "anydb.invoke";

/// Key prefix of transactional async trigger outbox rows.
pub const INVOKE_OUTBOX_PREFIX: &[u8] = b"trg/outbox/";

/// Exclusive upper bound key past [`INVOKE_OUTBOX_PREFIX`].
pub const INVOKE_OUTBOX_END: &[u8] = b"trg/outboy/";

/// Default retry limit stored with SQL-originated trigger outbox entries.
pub const DEFAULT_INVOKE_MAX_RETRY: u32 = 5;

/// Default base exponential backoff delay (milliseconds).
pub const DEFAULT_INVOKE_BACKOFF_MS: u64 = 1_000;

/// Returns `true` when `name` refers to `anydb.invoke` (ASCII case-insensitive).
pub fn is_anydb_invoke_fn(name: &str) -> bool {
  name.eq_ignore_ascii_case(ANYDB_INVOKE_FN)
}

/// Returns `true` when `(schema, name)` refers to `anydb.invoke` (ASCII case-insensitive).
pub fn is_anydb_invoke_parts(schema: Option<&str>, name: &str) -> bool {
  schema.is_some_and(|s| s.eq_ignore_ascii_case("anydb")) && name.eq_ignore_ascii_case("invoke")
}

/// Parses and validates the single path literal passed to `anydb.invoke('/path')`.
pub fn parse_invoke_path(arg_li: &[LocalHipStr<'_>]) -> Result<String, EngineError> {
  if arg_li.len() != 1 {
    return Err(EngineError::InvalidInvokePath(
      "anydb.invoke() requires exactly one path string argument",
    ));
  }
  let raw = decode_sql_literal(arg_li[0].as_str())?;
  if !raw.starts_with('/') {
    return Err(EngineError::InvalidInvokePath(
      "anydb.invoke() path must start with '/'",
    ));
  }
  if raw.len() <= 1 {
    return Err(EngineError::InvalidInvokePath(
      "anydb.invoke() path must not be root '/' alone",
    ));
  }
  if raw.contains('\\') || raw.bytes().any(|b| b < 0x20 || b == 0x7f) {
    return Err(EngineError::InvalidInvokePath(
      "anydb.invoke() path contains illegal control or backslash character",
    ));
  }
  for seg in raw.split('/') {
    if seg == ".." || seg == "." {
      return Err(EngineError::InvalidInvokePath(
        "anydb.invoke() path must not contain '.' or '..' segments",
      ));
    }
  }
  Ok(raw)
}

/// Splits a validated invoke path (e.g. `"/ops/cert/dispatch"`) into `(module, sub_path)`.
pub fn split_invoke_target(path: &str) -> (String, String) {
  let trimmed = path.trim_start_matches('/').trim_end_matches('/');
  (trimmed.to_owned(), String::from("/"))
}

/// Builds the lexicographically ordered outbox key matching `anydb_worker_trigger`.
pub fn invoke_outbox_key(next_attempt_ms: u64, event_id: u64) -> Vec<u8> {
  format!("trg/outbox/{next_attempt_ms:020}/{event_id:020}").into_bytes()
}

/// One transactional async worker invocation staged inside a SQL transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvokeOutboxEntry {
  /// Monotonic event identifier within the shard/transaction.
  pub event_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Source table path (e.g. `pg/public/cert`).
  pub source_path: String,
  /// Event kind (`insert`, `update`, `delete`, `truncate`).
  pub event_kind: String,
  /// Logical trigger timestamp in Unix milliseconds.
  pub ts_ms: u64,
  /// Target worker module path (without leading slash).
  pub target_module: String,
  /// Target route subpath inside the worker bundle.
  pub target_sub_path: String,
  /// JSON-encoded row/event payload bytes.
  pub payload: Vec<u8>,
  /// Earliest eligible delivery timestamp in Unix milliseconds.
  pub next_attempt_ms: u64,
  /// Maximum retry attempts before terminal failure.
  pub max_retry: u32,
  /// Base exponential backoff delay in milliseconds.
  pub base_backoff_ms: u64,
}

impl InvokeOutboxEntry {
  /// Encodes this entry into the JSON wire format consumed by `KvTriggerOutbox`.
  pub fn encode_json(&self) -> Vec<u8> {
    let mut out = String::with_capacity(256 + self.payload.len() * 2);
    out.push_str("{\"event_id\":");
    let _ = write!(out, "{}", self.event_id);
    out.push_str(",\"source_kind\":0,\"source_path\":");
    push_json_str(&mut out, &self.source_path);
    out.push_str(",\"event_kind\":");
    push_json_str(&mut out, &self.event_kind);
    let _ = write!(
      out,
      ",\"ts_ms\":{},\"ts_logical\":0,\"attempt\":0,\"payload\":[",
      self.ts_ms
    );
    for (idx, b) in self.payload.iter().enumerate() {
      if idx > 0 {
        out.push(',');
      }
      let _ = write!(out, "{b}");
    }
    let _ = write!(out, "],\"tenant_id\":{},\"mod_name\":", self.tenant_id);
    push_json_str(&mut out, &self.target_module);
    out.push_str(",\"sub_path\":");
    push_json_str(&mut out, &self.target_sub_path);
    let _ = write!(
      out,
      ",\"version\":null,\"is_alert_rule\":false,\"next_attempt_ms\":{},\"max_retry\":{},\"base_backoff_ms\":{}}}",
      self.next_attempt_ms, self.max_retry, self.base_backoff_ms
    );
    out.into_bytes()
  }
}

/// Appends a properly escaped JSON string literal to `out`.
pub fn push_json_str(out: &mut String, s: &str) {
  out.push('"');
  for ch in s.chars() {
    match ch {
      '"' => out.push_str("\\\""),
      '\\' => out.push_str("\\\\"),
      '\n' => out.push_str("\\n"),
      '\r' => out.push_str("\\r"),
      '\t' => out.push_str("\\t"),
      c if c.is_control() => {
        let _ = write!(out, "\\u{:04x}", u32::from(c));
      }
      c => out.push(c),
    }
  }
  out.push('"');
}

fn decode_sql_literal(raw: &str) -> Result<String, EngineError> {
  let trimmed = raw.trim();
  let (escape_mode, body) = if let Some(rest) = trimmed.strip_prefix('\'') {
    let Some(inner) = rest.strip_suffix('\'') else {
      return Err(EngineError::InvalidInvokePath(
        "unterminated string literal in anydb.invoke()",
      ));
    };
    (false, inner)
  } else if let Some(rest) = trimmed
    .strip_prefix("E'")
    .or_else(|| trimmed.strip_prefix("e'"))
  {
    let Some(inner) = rest.strip_suffix('\'') else {
      return Err(EngineError::InvalidInvokePath(
        "unterminated escape string literal in anydb.invoke()",
      ));
    };
    (true, inner)
  } else {
    return Err(EngineError::InvalidInvokePath(
      "anydb.invoke() argument must be a single-quoted path literal",
    ));
  };
  let mut out = String::with_capacity(body.len());
  let mut chars = body.chars().peekable();
  while let Some(ch) = chars.next() {
    if escape_mode && ch == '\\' {
      let Some(next) = chars.next() else {
        return Err(EngineError::InvalidInvokePath(
          "dangling escape in anydb.invoke() path",
        ));
      };
      out.push(match next {
        'n' => '\n',
        't' => '\t',
        'r' => '\r',
        other => other,
      });
    } else if ch == '\'' && chars.peek() == Some(&'\'') {
      chars.next();
      out.push('\'');
    } else {
      out.push(ch);
    }
  }
  Ok(out)
}
