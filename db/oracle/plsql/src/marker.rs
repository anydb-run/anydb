//! Host-expression markers emitted by the PL/SQL lowering.
//!
//! The shared routine VM delegates engine-specific scalars to
//! [`anydb_sql_vm::RoutineHostSpi`]. A marker starts with a control character
//! that cannot appear in user SQL, so a host can route it without inspecting or
//! colliding with real statement text.

/// Control character prefixed to every compiler-generated host marker.
pub const EXPR_MARKER: char = '\u{1}';

/// Marker head of a function or builtin call: `\u{1}f:<name>`.
pub const FUNC_HEAD: &str = "\u{1}f:";

/// Marker head of a record field read: `\u{1}rf:<field>`.
pub const RECORD_GET_HEAD: &str = "\u{1}rf:";

/// Marker head of a record field write: `\u{1}rw:<field>`.
pub const RECORD_SET_HEAD: &str = "\u{1}rw:";

/// Marker of one collection element read.
pub const COLLECTION_GET: &str = "\u{1}aget";

/// Marker of one collection element write.
pub const COLLECTION_SET: &str = "\u{1}aset";

/// Marker of one collection `COUNT`.
pub const COLLECTION_COUNT: &str = "\u{1}acount";

/// Marker of one collection element append.
pub const COLLECTION_APPEND: &str = "\u{1}aappend";

/// Marker head of a bulk-collect query: `\u{1}bc:<sql>`.
pub const BULK_COLLECT_HEAD: &str = "\u{1}bc:";

/// Marker head of a bulk fetch from a cursor: `\u{1}bf:<sql>`.
pub const BULK_FETCH_HEAD: &str = "\u{1}bf:";

/// Marker head of a `LIKE` predicate: `\u{1}like:<negated>`.
pub const LIKE_HEAD: &str = "\u{1}like:";

/// Marker head of a package procedure with `OUT` parameters: `\u{1}call:<name>`.
pub const CALL_MARKER_HEAD: &str = "\u{1}call:";

/// Builds a function-call marker for `name`.
#[must_use]
pub fn func_marker(name: &str) -> String {
  format!("{FUNC_HEAD}{name}")
}

/// Builds a record field-read marker.
#[must_use]
pub fn record_get_marker(field: &str) -> String {
  format!("{RECORD_GET_HEAD}{field}")
}

/// Builds a record field-write marker.
#[must_use]
pub fn record_set_marker(field: &str) -> String {
  format!("{RECORD_SET_HEAD}{field}")
}

/// Builds a bulk-collect marker for one rendered query.
#[must_use]
pub fn bulk_collect_marker(sql: &str) -> String {
  format!("{BULK_COLLECT_HEAD}{sql}")
}

/// Builds a bulk-fetch marker for one rendered cursor query.
#[must_use]
pub fn bulk_fetch_marker(sql: &str) -> String {
  format!("{BULK_FETCH_HEAD}{sql}")
}

/// Builds a `LIKE` marker.
#[must_use]
pub fn like_marker(negated: bool) -> String {
  format!("{LIKE_HEAD}{}", u8::from(negated))
}

/// Builds a package `OUT`-parameter call marker.
#[must_use]
pub fn call_marker(name: &str) -> String {
  format!("{CALL_MARKER_HEAD}{name}")
}
