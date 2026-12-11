//! PD API v2 keyspace operations.

use core::slice;

use anydb_base::SqlType;
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value};

use crate::{
  error::{Error, Result},
  format::ResultSet,
  http,
};

/// Largest number of pages followed from one list request.
const MAX_PAGE_CNT: usize = 1024;
/// Error marker PD returns for a missing keyspace.
const ERR_NOT_FOUND: &str = "ErrKeyspaceNotFound";
/// Text PD returns for a missing keyspace.
const MSG_NOT_FOUND: &str = "keyspace does not exist";
/// Error marker PD returns for an existing keyspace.
const ERR_EXISTS: &str = "ErrKeyspaceExists";
/// Text PD returns for an existing keyspace.
const MSG_EXISTS: &str = "keyspace already exists";

/// One keyspace recorded by PD.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyspaceInfo {
  /// Numeric keyspace identifier.
  pub id: u64,
  /// Keyspace name.
  pub name: String,
  /// Lifecycle state in upper case.
  pub state: String,
  /// Creation timestamp, omitted by PD for a zero value.
  pub created_at: Option<i64>,
  /// Last state change timestamp, omitted by PD for a zero value.
  pub state_changed_at: Option<i64>,
}

impl KeyspaceInfo {
  /// Whether the keyspace accepts requests.
  #[inline]
  pub fn is_enabled(&self) -> bool {
    self.state == "ENABLED"
  }
}

/// Lists every keyspace registered with PD, following pagination.
pub async fn list(base: &str) -> Result<Vec<KeyspaceInfo>> {
  let mut out = Vec::new();
  let mut token = String::new();
  for _ in 0..MAX_PAGE_CNT {
    let path = if token.is_empty() {
      String::from("/pd/api/v2/keyspaces")
    } else {
      format!("/pd/api/v2/keyspaces?page_token={}", encode_segment(&token))
    };
    let url = format!("{base}{path}");
    let response = http::get(base, &path).await?.ensure_success(&url)?;
    let value: Value = sonic_rs::from_str(&response.body)?;
    if let Some(keyspaces) = value.get("keyspaces")
      && !keyspaces.is_null()
    {
      let array = keyspaces
        .as_array()
        .ok_or_else(|| Error::KeyspaceState(String::from("PD keyspace list has no array")))?;
      out.extend(array.iter().map(parse_meta).collect::<Result<Vec<_>>>()?);
    }
    let next = value
      .get("next_page_token")
      .and_then(|item| item.as_str())
      .unwrap_or("");
    if next.is_empty() {
      return Ok(out);
    }
    token.clear();
    token.push_str(next);
  }
  Err(Error::KeyspaceState(format!(
    "PD keyspace list exceeded {MAX_PAGE_CNT} pages"
  )))
}

/// Loads one keyspace, or `None` when PD reports it missing.
pub async fn load(base: &str, name: &str) -> Result<Option<KeyspaceInfo>> {
  let path = format!("/pd/api/v2/keyspaces/{}", encode_segment(name));
  let url = format!("{base}{path}");
  let response = http::get(base, &path).await?;
  if is_missing(&response) {
    return Ok(None);
  }
  let response = response.ensure_success(&url)?;
  let value: Value = sonic_rs::from_str(&response.body)?;
  if !value.is_object() {
    return Err(Error::KeyspaceState(String::from(
      "PD keyspace response is not a JSON object",
    )));
  }
  // PD API v2 returns the keyspace metadata as a flat top-level object.
  Ok(Some(parse_meta(&value)?))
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
  if is_existing(&response) {
    return Ok(());
  }
  response.ensure_success(&url)?;
  Ok(())
}

/// PD 9 reports a missing keyspace as HTTP 404 or HTTP 500 with an error body.
fn is_missing(response: &http::Response) -> bool {
  response.status == 404
    || (response.status == 500
      && (response.body.contains(ERR_NOT_FOUND) || response.body.contains(MSG_NOT_FOUND)))
}

/// PD 9 reports a duplicate keyspace as HTTP 409 or HTTP 500 with an error body.
fn is_existing(response: &http::Response) -> bool {
  response.status == 409
    || (response.status == 500
      && (response.body.contains(ERR_EXISTS) || response.body.contains(MSG_EXISTS)))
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
        info.created_at.map(|value| value.to_string()),
        info.state_changed_at.map(|value| value.to_string()),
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

fn parse_meta(value: &Value) -> Result<KeyspaceInfo> {
  Ok(KeyspaceInfo {
    id: u64_of(value.get("id")).ok_or_else(|| missing_field("id"))?,
    name: text_of(value.get("name")).ok_or_else(|| missing_field("name"))?,
    state: state_of(value.get("state")).ok_or_else(|| missing_field("state"))?,
    // Both timestamps carry Go `omitempty`, so an absent value is NULL; a
    // present but non-integer value is a malformed response.
    created_at: optional_i64(value.get("created_at"), "created_at")?,
    state_changed_at: optional_i64(value.get("state_changed_at"), "state_changed_at")?,
  })
}

/// Parses an optional integer field, rejecting malformed non-null values.
fn optional_i64(value: Option<&Value>, field: &str) -> Result<Option<i64>> {
  let Some(item) = value else {
    return Ok(None);
  };
  if item.is_null() {
    return Ok(None);
  }
  i64_of(Some(item))
    .map(Some)
    .ok_or_else(|| Error::KeyspaceState(format!("PD keyspace has invalid field `{field}`")))
}

fn missing_field(field: &str) -> Error {
  Error::KeyspaceState(format!("PD keyspace is missing field `{field}`"))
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

/// Maps a wire state value to its upper-case name.
pub fn state_of(value: Option<&Value>) -> Option<String> {
  let value = value?;
  if let Some(text) = value.as_str() {
    return Some(text.to_ascii_uppercase());
  }
  match value.as_u64() {
    Some(0) => Some(String::from("ENABLED")),
    Some(1) => Some(String::from("DISABLED")),
    Some(2) => Some(String::from("ARCHIVED")),
    Some(3) => Some(String::from("TOMBSTONE")),
    _ => None,
  }
}

/// Percent-encodes one path segment.
pub fn encode_segment(value: &str) -> String {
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
