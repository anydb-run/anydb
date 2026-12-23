//! PostgreSQL SQLSTATE constants used by plugin diagnostics.

/// `0A000`: feature not supported.
pub const SQLSTATE_FEATURE_NOT_SUPPORTED: &str = "0A000";
/// `22000`: data exception.
pub const SQLSTATE_DATA_EXCEPTION: &str = "22000";
/// `22003`: numeric value out of range.
pub const SQLSTATE_NUMERIC_OUT_OF_RANGE: &str = "22003";
/// `22012`: division by zero.
pub const SQLSTATE_DIVISION_BY_ZERO: &str = "22012";
/// `22023`: invalid parameter value.
pub const SQLSTATE_INVALID_PARAMETER_VALUE: &str = "22023";
/// `22P02`: invalid text representation.
pub const SQLSTATE_INVALID_TEXT_REPRESENTATION: &str = "22P02";
/// `2BP01`: dependent objects still exist.
pub const SQLSTATE_DEPENDENT_OBJECTS_EXIST: &str = "2BP01";
/// `42601`: syntax error.
pub const SQLSTATE_SYNTAX_ERROR: &str = "42601";
/// `42704`: undefined object.
pub const SQLSTATE_UNDEFINED_OBJECT: &str = "42704";
/// `42710`: duplicate object.
pub const SQLSTATE_DUPLICATE_OBJECT: &str = "42710";
/// `42804`: datatype mismatch.
pub const SQLSTATE_DATATYPE_MISMATCH: &str = "42804";
/// `42883`: undefined function.
pub const SQLSTATE_UNDEFINED_FUNCTION: &str = "42883";
/// `53200`: out of memory.
pub const SQLSTATE_OUT_OF_MEMORY: &str = "53200";
/// `54000`: program limit exceeded.
pub const SQLSTATE_PROGRAM_LIMIT_EXCEEDED: &str = "54000";
/// `54001`: statement too complex.
pub const SQLSTATE_STATEMENT_TOO_COMPLEX: &str = "54001";
/// `XX000`: internal error.
pub const SQLSTATE_INTERNAL_ERROR: &str = "XX000";
/// `57014`: query canceled.
pub const SQLSTATE_QUERY_CANCELED: &str = "57014";
