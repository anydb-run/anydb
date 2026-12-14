//! PD HTTP address normalization and strict response framing.

use anydb_cli::http::normalize_base;

#[test]
fn normalizes_pd_address() {
  assert_eq!(
    normalize_base("http://127.0.0.1:2379/").unwrap(),
    "http://127.0.0.1:2379"
  );
  assert_eq!(
    normalize_base("127.0.0.1:2379").unwrap(),
    "http://127.0.0.1:2379"
  );
  assert!(normalize_base("https://127.0.0.1:2379").is_err());
}

#[test]
fn rejects_header_injection_bytes() {
  assert!(normalize_base("127.0.0.1:2379\r\nX-Inject: 1").is_err());
  assert!(normalize_base("127.0.0.1:2379 bad").is_err());
}
