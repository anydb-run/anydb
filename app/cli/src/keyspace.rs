//! PD API v2 keyspace operations.

use core::slice;

use anydb_base::SqlType;
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value};

use crate::{
  error::{Error, Result},
  format::ResultSet,
  http,
};

/// One keyspace recorded by PD.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyspaceInfo {
  /// Numeric keyspace identifier.
  pub id: u64,
  /// Keyspace name.
  pub name: String,
  /// Lifecycle state in upper case.
  pub state: String,
  /// Creation timestamp.
  pub created_at: i64,
  /// Last state change timestamp.
  pub state_changed_at: i64,
}

impl KeyspaceInfo {
  /// Whether the keyspace accepts requests.
  #[inline]
  pub fn is_enabled(&self) -> bool {
    self.state == "ENABLED"
  }
}

/// Lists every keyspace registered with PD.
pub async fn list(base: &str) -> Result<Vec<KeyspaceInfo>> {
  let response = http::get(base, "/pd/api/v2/keyspaces").await?;
  let url = format!("{base}/pd/api/v2/keyspaces");
  let response = response.ensure_success(&url)?;
  let value: Value = sonic_rs::from_str(&response.body)?;
  let array = value
    .get("keyspaces")
    .and_then(|item| item.as_array())
    .ok_or_else(|| Error::Invalid(String::from("PD keyspace list has no array")))?;
  Ok(array.iter().map(parse_meta).collect())
}

/// Loads one keyspace, or `None` when PD reports it missing.
pub async fn load(base: &str, name: &str) -> Result<Option<KeyspaceInfo>> {
  let path = format!("/pd/api/v2/keyspaces/{}", encode_segment(name));
  let url = format!("{base}{path}");
  let response = http::get(base, &path).await?;
  if response.status == 404 {
    return Ok(None);
  }
  let response = response.ensure_success(&url)?;
  let value: Value = sonic_rs::from_str(&response.body)?;
  let meta = value.get("keyspace").unwrap_or(&value);
  Ok(Some(parse_meta(meta)))
}

/// Creates one keyspace through the PD HTTP API v2.
///
/// An already existing keyspace is treated as success.
pub async fn create(base: &str, name: &str) -> Result<()> {
  let name_json = sonic_rs::to_string(name)?;
  let body = format!("{{\"name\":{name_json}}}");
  let path = "/pd/api/v2/keyspaces";
  let url = format!("{base}{path}");
  let response = http::post(base, path, &body).await?;
  if response.status == 409 {
    return Ok(());
  }
  response.ensure_success(&url)?;
  Ok(())
}

/// Lists keyspaces as a printable result set.
pub fn list_result(info_li: &[KeyspaceInfo]) -> ResultSet {
  let row_li = info_li
    .iter()
    .map(|info| {
      vec![
        Some(info.id.to_string()),
        Some(info.name.clone()),
        Some(info.state.clone()),
        Some(info.created_at.to_string()),
        Some(info.state_changed_at.to_string()),
      ]
    })
    .collect();
  ResultSet::from_typed(
    &[
      ("id", SqlType::Int8),
      ("name", SqlType::Text),
      ("state", SqlType::Text),
      ("created_at", SqlType::Int8),
      ("state_changed_at", SqlType::Int8),
    ],
    row_li,
  )
}

/// Shows one keyspace as a printable result set.
pub fn info_result(info: &KeyspaceInfo) -> ResultSet {
  list_result(slice::from_ref(info))
}

fn parse_meta(value: &Value) -> KeyspaceInfo {
  KeyspaceInfo {
    id: u64_of(value.get("id")).unwrap_or(0),
    name: text_of(value.get("name")).unwrap_or_default(),
    state: state_of(value.get("state")),
    created_at: i64_of(value.get("created_at")).unwrap_or(0),
    state_changed_at: i64_of(value.get("state_changed_at")).unwrap_or(0),
  }
}

fn text_of(value: Option<&Value>) -> Option<String> {
  value.and_then(|item| item.as_str()).map(String::from)
}

fn u64_of(value: Option<&Value>) -> Option<u64> {
  let value = value?;
  if let Some(number) = value.as_u64() {
    return Some(number);
  }
  value.as_str().and_then(|text| text.parse().ok())
}

fn i64_of(value: Option<&Value>) -> Option<i64> {
  let value = value?;
  if let Some(number) = value.as_i64() {
    return Some(number);
  }
  value.as_str().and_then(|text| text.parse().ok())
}

fn state_of(value: Option<&Value>) -> String {
  let Some(value) = value else {
    return String::from("UNKNOWN");
  };
  if let Some(text) = value.as_str() {
    return text.to_ascii_uppercase();
  }
  match value.as_u64() {
    Some(0) => String::from("ENABLED"),
    Some(1) => String::from("DISABLED"),
    Some(2) => String::from("ARCHIVED"),
    Some(3) => String::from("TOMBSTONE"),
    _ => String::from("UNKNOWN"),
  }
}

/// Percent-encodes one path segment.
fn encode_segment(value: &str) -> String {
  let mut out = String::with_capacity(value.len());
  for byte in value.bytes() {
    if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
      out.push(char::from(byte));
    } else {
      out.push('%');
      out.push(hex_digit(byte >> 4));
      out.push(hex_digit(byte & 0x0f));
    }
  }
  out
}

fn hex_digit(value: u8) -> char {
  char::from(b"0123456789ABCDEF"[usize::from(value & 0x0f)])
}

#[cfg(test)]
mod test {
  use sonic_rs::json;

  use super::{encode_segment, state_of};

  #[test]
  fn encodes_path_segment() {
    assert_eq!(encode_segment("a b/c"), "a%20b%2Fc");
  }

  #[test]
  fn maps_numeric_state() {
    let value = json!(1);
    assert_eq!(state_of(Some(&value)), "DISABLED");
  }
}
