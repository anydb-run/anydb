//! ISO SQLSTATE codes shared by every engine.
//!
//! This module is the single authoritative source for named SQLSTATE
//! constants. The `pg_err_table` module carries the full PostgreSQL condition
//! catalogue for lookup, and `db/pg/err` re-exports these constants.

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
pub const SQLSTATE_INVALID_AUTHORIZATION: &str = "28000";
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
/// `read_only_sql_transaction`.
pub const SQLSTATE_READ_ONLY_TXN: &str = "25006";
/// `invalid_savepoint_specification`.
pub const SQLSTATE_UNDEFINED_SAVEPOINT: &str = "3B001";
/// `duplicate_column`.
pub const SQLSTATE_DUPLICATE_COLUMN: &str = "42701";
/// `duplicate_database`.
pub const SQLSTATE_DUPLICATE_DATABASE: &str = "42P04";
/// `null_value_not_allowed`.
pub const SQLSTATE_NULL_VALUE_NOT_ALLOWED: &str = "22004";
/// `character_not_in_repertoire`.
pub const SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE: &str = "22021";
/// `substring_error`.
pub const SQLSTATE_SUBSTRING_ERROR: &str = "22011";
/// `external_routine_invocation_exception`.
pub const SQLSTATE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION: &str = "39000";
/// `not_null_violation`.
pub const SQLSTATE_NOT_NULL_VIOLATION: &str = "23502";
/// `foreign_key_violation`.
pub const SQLSTATE_FOREIGN_KEY_VIOLATION: &str = "23503";
/// `exclusion_violation`.
pub const SQLSTATE_EXCLUSION_VIOLATION: &str = "23P01";
/// `dependent_objects_still_exist`.
pub const SQLSTATE_DEPENDENT_OBJECTS_EXIST: &str = "2BP01";
/// `windowing_error`.
pub const SQLSTATE_WINDOWING_ERROR: &str = "42P20";
/// `admin_shutdown`.
pub const SQLSTATE_ADMIN_SHUTDOWN: &str = "57P01";
/// `array_subscript_error`.
pub const SQLSTATE_ARRAY_SUBSCRIPT_ERROR: &str = "2202E";
/// `bad_copy_file_format`.
pub const SQLSTATE_BAD_COPY_FILE_FORMAT: &str = "22P04";
/// `cannot_connect_now`.
pub const SQLSTATE_CANNOT_CONNECT_NOW: &str = "57P03";
/// `cant_change_runtime_param`.
pub const SQLSTATE_CANT_CHANGE_RUNTIME_PARAM: &str = "55P02";
/// `connection_failure`.
pub const SQLSTATE_CONNECTION_FAILURE: &str = "08006";
/// `disk_full`.
pub const SQLSTATE_DISK_FULL: &str = "53100";
/// `duplicate_cursor`.
pub const SQLSTATE_DUPLICATE_CURSOR: &str = "42P03";
/// `duplicate_prepared_statement`.
pub const SQLSTATE_DUPLICATE_PSTATEMENT: &str = "42P05";
/// `invalid_cursor_name`.
pub const SQLSTATE_INVALID_CURSOR_NAME: &str = "34000";
/// `invalid_escape_sequence`.
pub const SQLSTATE_INVALID_ESCAPE_SEQUENCE: &str = "22025";
/// `invalid_password`.
pub const SQLSTATE_INVALID_PASSWORD: &str = "28P01";
/// `invalid_row_count_in_limit_clause`.
pub const SQLSTATE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE: &str = "2201W";
/// `invalid_table_definition`.
pub const SQLSTATE_INVALID_TABLE_DEFINITION: &str = "42P16";
/// `object_in_use`.
pub const SQLSTATE_OBJECT_IN_USE: &str = "55006";
/// `string_data_length_mismatch`.
pub const SQLSTATE_STRING_DATA_LENGTH_MISMATCH: &str = "22026";
/// `string_data_right_truncation`.
pub const SQLSTATE_STRING_DATA_RIGHT_TRUNCATION: &str = "22001";
/// `too_many_connections`.
pub const SQLSTATE_TOO_MANY_CONNECTIONS: &str = "53300";
/// `transaction_resolution_unknown`.
pub const SQLSTATE_TRANSACTION_RESOLUTION_UNKNOWN: &str = "08007";
/// `undefined_cursor`.
pub const SQLSTATE_UNDEFINED_CURSOR: &str = "34000";
/// `undefined_prepared_statement`.
pub const SQLSTATE_UNDEFINED_PSTATEMENT: &str = "26000";
/// `zero_length_character_string`.
pub const SQLSTATE_ZERO_LENGTH_CHARACTER_STRING: &str = "2200F";
