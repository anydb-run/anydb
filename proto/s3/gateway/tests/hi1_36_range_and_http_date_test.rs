use anydb_s3_gateway::{
  checksum::parse_byte_range,
  xml::{format_http_date_ms, parse_http_or_iso_secs},
};

#[test]
fn shared_range_parser_preserves_s3_semantics() {
  assert_eq!(parse_byte_range("bytes=10-19", 100).ok(), Some((10, 19)));
  assert_eq!(parse_byte_range("bytes=-10", 100).ok(), Some((90, 99)));
  assert_eq!(parse_byte_range("bytes=90-", 100).ok(), Some((90, 99)));
  assert!(parse_byte_range("bytes=100-", 100).is_err());
  assert!(parse_byte_range("items=0-1", 100).is_err());
  assert!(parse_byte_range("bytes=0-0", 0).is_err());
}

#[test]
fn http_date_format_and_parse_reuse_civil_date() {
  assert_eq!(
    format_http_date_ms(1_709_210_096_000),
    "Thu, 29 Feb 2024 12:34:56 GMT"
  );
  assert_eq!(
    parse_http_or_iso_secs("Thu, 29 Feb 2024 12:34:56 GMT"),
    Some(1_709_210_096)
  );
  assert_eq!(
    parse_http_or_iso_secs("Thursday, 29-Feb-24 12:34:56 GMT"),
    Some(1_709_210_096)
  );
  assert_eq!(
    parse_http_or_iso_secs("Thu Feb 29 12:34:56 2024"),
    Some(1_709_210_096)
  );
  assert_eq!(
    parse_http_or_iso_secs("2024-02-29T12:34:56Z"),
    Some(1_709_210_096)
  );
}
