//! Error messages that match the official NestedText implementation verbatim.
//!
//! Both `nt_syntax` and the downstream serde layer produce these document errors; keep them in one place to avoid drift between the two.
//! Changes must stay 1:1 with the official implementation.

/// Unrecognized line
pub(crate) const UNRECOGNIZED_LINE: &str = "unrecognized line.";
/// Expected list item
pub const EXPECTED_LIST_ITEM: &str = "expected list item.";
/// Expected dictionary item
pub const EXPECTED_DICT_ITEM: &str = "expected dictionary item.";
/// Top-level content must start in column 1
pub const TOP_COL1: &str = "top-level content must start in column 1.";
/// Multiline key requires a value
pub const KEY_NEEDS_VALUE: &str = "multiline key requires a value.";
/// Indented value must follow multiline key
pub const KEY_NEEDS_INDENT: &str = "indented value must follow multiline key.";
