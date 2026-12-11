//! PD keyspace wire mapping and path escaping.

use anydb_cli::keyspace::{encode_segment, state_of};
use sonic_rs::json;

#[test]
fn encodes_path_segment() {
  assert_eq!(encode_segment("a b/c"), "a%20b%2Fc");
}

#[test]
fn maps_numeric_state() {
  let value = json!(1);
  assert_eq!(state_of(Some(&value)).as_deref(), Some("DISABLED"));
}

#[test]
fn maps_named_state_to_upper_case() {
  let value = json!("enabled");
  assert_eq!(state_of(Some(&value)).as_deref(), Some("ENABLED"));
}

#[test]
fn missing_state_is_not_fabricated() {
  assert_eq!(state_of(None), None);
  let value = json!(99);
  assert_eq!(state_of(Some(&value)), None);
}
