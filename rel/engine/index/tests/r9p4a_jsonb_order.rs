//! r9p4a: non-order-preserving JSONB keys never drive range or ordered scans.

use anydb_index::index_key_order_preserving;
use anydb_spi_type::SqlType;

#[test]
fn r9p4a_jsonb_keys_are_not_order_preserving() {
  assert!(!index_key_order_preserving(SqlType::Jsonb));
  for ty in [
    SqlType::Int8,
    SqlType::Numeric,
    SqlType::Text,
    SqlType::Inet,
    SqlType::Timestamp,
  ] {
    assert!(
      index_key_order_preserving(ty),
      "{ty:?} must keep index order"
    );
  }
}
