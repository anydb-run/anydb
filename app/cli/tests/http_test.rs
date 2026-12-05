//! PD HTTP address normalization and chunked body decoding.

use anydb_cli::http::{decode_chunked, normalize_base};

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

#[test]
fn decodes_chunked_body() {
  let raw = b"4\r\nWiki\r\n5\r\npedia\r\n0\r\n\r\n";
  assert_eq!(decode_chunked(raw).unwrap(), b"Wikipedia");
}

#[test]
fn rejects_chunk_without_trailing_crlf() {
  assert!(decode_chunked(b"4\r\nWikiXX0\r\n\r\n").is_err());
}
