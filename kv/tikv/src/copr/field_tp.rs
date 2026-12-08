//! MySQL `FieldTypeTp` tags shared by the coprocessor decoder and the SQL
//! pushdown compiler.
//!
//! A single definition keeps the wire tag used by `kv/tikv` and the tag emitted
//! by `kv/copr` from drifting apart.

/// MySQL `FieldTypeTp::LongLong`.
pub const TP_LONG_LONG: i32 = 8;
/// MySQL `FieldTypeTp::Double`.
pub const TP_DOUBLE: i32 = 5;
/// MySQL `FieldTypeTp::Float`.
pub const TP_FLOAT: i32 = 4;
/// MySQL `FieldTypeTp::NewDecimal`.
pub const TP_NEW_DECIMAL: i32 = 246;
/// MySQL `FieldTypeTp::VarString`.
pub const TP_VAR_STRING: i32 = 253;
/// MySQL `FieldTypeTp::VectorFloat32`.
pub const TP_VECTOR_FLOAT32: i32 = 225;
/// MySQL `FieldTypeTp::Blob`.
pub const TP_BLOB: i32 = 252;
/// MySQL `FieldTypeTp::Json`.
pub const TP_JSON: i32 = 245;
/// MySQL `FieldTypeTp::Timestamp`.
pub const TP_TIMESTAMP: i32 = 7;
/// MySQL `FieldTypeTp::Date`.
pub const TP_DATE: i32 = 10;
/// MySQL `FieldTypeTp::Duration`.
pub const TP_DURATION: i32 = 11;
/// MySQL `FieldTypeTp::DateTime`.
pub const TP_DATETIME: i32 = 12;
/// MySQL `UNSIGNED_FLAG`.
pub const UNSIGNED_FLAG: u32 = 1 << 5;
