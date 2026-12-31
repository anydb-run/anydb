//! r22p7 tests: binary-order-preserving runtime filter type eligibility.

use anydb_plan::opt::supports_probe_runtime_filter;
use anydb_spi_type::SqlType;

#[test]
fn supports_probe_runtime_filter_matches_order_preserving_types() {
  for ty in [
    SqlType::Int1,
    SqlType::Int2,
    SqlType::Int4,
    SqlType::Int8,
    SqlType::Uint1,
    SqlType::Uint2,
    SqlType::Uint4,
    SqlType::Uint8,
    SqlType::Oid,
    SqlType::Date,
    SqlType::Time,
    SqlType::Timestamp,
    SqlType::TimestampTz,
  ] {
    assert!(
      supports_probe_runtime_filter(ty),
      "expected {ty:?} to support probe runtime filter pushdown"
    );
  }
  for ty in [
    SqlType::Bool,
    SqlType::Int128,
    SqlType::Uint128,
    SqlType::Float4,
    SqlType::Float8,
    SqlType::Numeric,
    SqlType::Text,
    SqlType::Varchar,
    SqlType::Bytea,
    SqlType::Jsonb,
    SqlType::Unknown,
  ] {
    assert!(
      !supports_probe_runtime_filter(ty),
      "expected {ty:?} to reject probe runtime filter pushdown"
    );
  }
}
