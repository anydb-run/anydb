//! ISO SQLSTATE codes shared by every engine.
//!
//! `db/pg/err` owns the generated PostgreSQL condition table; this module only
//! carries the small engine-neutral subset the shared layers raise directly.

/// `query_canceled`.
pub const SQLSTATE_QUERY_CANCELED: &str = "57014";
/// `transaction_timeout`.
pub const SQLSTATE_TRANSACTION_TIMEOUT: &str = "25P04";
/// `idle_in_transaction_session_timeout`.
pub const SQLSTATE_IDLE_IN_TXN_TIMEOUT: &str = "25P03";
/// `lock_not_available`.
pub const SQLSTATE_LOCK_NOT_AVAILABLE: &str = "55P03";
/// `idle_session_timeout`.
pub const SQLSTATE_IDLE_SESSION_TIMEOUT: &str = "57P05";
/// `in_failed_sql_transaction`.
pub const SQLSTATE_IN_FAILED_TXN: &str = "25P02";
/// `deadlock_detected`.
pub const SQLSTATE_DEADLOCK_DETECTED: &str = "40P01";
/// `feature_not_supported`.
pub const SQLSTATE_FEATURE_NOT_SUPPORTED: &str = "0A000";
/// `active_sql_transaction`.
pub const SQLSTATE_ACTIVE_SQL_TXN: &str = "25001";
/// `object_not_in_prerequisite_state`.
pub const SQLSTATE_OBJECT_NOT_IN_PREREQ: &str = "55000";

/// `numeric_value_out_of_range`.
pub const SQLSTATE_NUMERIC_OUT_OF_RANGE: &str = "22003";
/// `division_by_zero`.
pub const SQLSTATE_DIVISION_BY_ZERO: &str = "22012";
/// `invalid_text_representation`.
pub const SQLSTATE_INVALID_TEXT_REPRESENTATION: &str = "22P02";
/// `invalid_parameter_value`.
pub const SQLSTATE_INVALID_PARAMETER_VALUE: &str = "22023";
/// `invalid_regular_expression`.
pub const SQLSTATE_INVALID_REGULAR_EXPRESSION: &str = "2201B";
/// `datatype_mismatch`.
pub const SQLSTATE_DATATYPE_MISMATCH: &str = "42804";
/// `insufficient_privilege`.
pub const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";
/// `duplicate_object`.
pub const SQLSTATE_DUPLICATE_OBJECT: &str = "42710";
/// `serialization_failure`.
pub const SQLSTATE_SERIALIZATION_FAILURE: &str = "40001";
/// `program_limit_exceeded`.
pub const SQLSTATE_PROGRAM_LIMIT_EXCEEDED: &str = "54000";
/// `statement_too_complex`.
pub const SQLSTATE_STATEMENT_TOO_COMPLEX: &str = "54001";
/// `out_of_memory`.
pub const SQLSTATE_OUT_OF_MEMORY: &str = "53200";
/// `undefined_table`.
pub const SQLSTATE_UNDEFINED_TABLE: &str = "42P01";
/// `duplicate_table`.
pub const SQLSTATE_DUPLICATE_TABLE: &str = "42P07";
/// `syntax_error`.
pub const SQLSTATE_SYNTAX_ERROR: &str = "42601";
/// `protocol_violation`.
pub const SQLSTATE_PROTOCOL_VIOLATION: &str = "08P01";
/// `invalid_datetime_format`.
pub const SQLSTATE_INVALID_DATETIME_FORMAT: &str = "22007";
/// `io_error`.
pub const SQLSTATE_IO_ERROR: &str = "58030";
/// `data_exception`.
pub const SQLSTATE_DATA_EXCEPTION: &str = "22000";
/// `invalid_authorization_specification`.
pub(crate) const SQLSTATE_INVALID_AUTHORIZATION: &str = "28000";
/// `internal_error`.
pub const SQLSTATE_INTERNAL_ERROR: &str = "XX000";
/// `data_corrupted`.
pub const SQLSTATE_DATA_CORRUPTED: &str = "XX001";
/// `undefined_object`.
pub const SQLSTATE_UNDEFINED_OBJECT: &str = "42704";
/// `undefined_column`.
pub const SQLSTATE_UNDEFINED_COLUMN: &str = "42703";
/// `undefined_function`.
pub const SQLSTATE_UNDEFINED_FUNCTION: &str = "42883";
/// `duplicate_alias`.
pub const SQLSTATE_DUPLICATE_ALIAS: &str = "42712";
/// `wrong_object_type`.
pub const SQLSTATE_WRONG_OBJECT_TYPE: &str = "42809";
/// `unique_violation`.
pub const SQLSTATE_UNIQUE_VIOLATION: &str = "23505";
/// `check_violation`.
pub const SQLSTATE_CHECK_VIOLATION: &str = "23514";
/// `cardinality_violation`.
pub const SQLSTATE_CARDINALITY_VIOLATION: &str = "21000";
/// `invalid_column_reference`.
pub const SQLSTATE_INVALID_COLUMN_REFERENCE: &str = "42P10";
/// `no_active_sql_transaction`.
pub const SQLSTATE_NO_ACTIVE_SQL_TRANSACTION: &str = "25P01";
/// `invalid_transaction_termination`.
pub const SQLSTATE_INVALID_TRANSACTION_TERMINATION: &str = "2D000";
/// `invalid_object_definition`.
pub const SQLSTATE_INVALID_OBJECT_DEFINITION: &str = "42P17";
/// `ambiguous_column`.
pub const SQLSTATE_AMBIGUOUS_COLUMN: &str = "42702";
/// `grouping_error`.
pub const SQLSTATE_GROUPING_ERROR: &str = "42803";
/// `invalid_schema_name`.
pub const SQLSTATE_UNDEFINED_SCHEMA: &str = "3F000";
/// `invalid_catalog_name`.
pub const SQLSTATE_UNDEFINED_DATABASE: &str = "3D000";
