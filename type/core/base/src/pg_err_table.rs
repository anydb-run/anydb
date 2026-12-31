//! Sorted SQLSTATE catalogue with an O(1) class index and condition lookup.
//!
//! [`PG_ERR_TABLE`] stays sorted by SQLSTATE. [`PG_ERR_CLASS_RANGE`] is built
//! at compile time from the table itself, so a lookup computes the two-byte
//! class slot in constant time and then binary-searches only that class.

use core::cmp::Ordering;

/// Severity of a SQLSTATE definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Severity {
  /// `S` successful completion.
  Success = b'S',
  /// `W` warning.
  Warning = b'W',
  /// `E` error.
  Error = b'E',
}

/// One SQLSTATE definition from `errcodes.txt`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgErrorDef {
  /// Five-character SQLSTATE.
  pub sqlstate: &'static str,
  /// Severity class.
  pub severity: Severity,
  /// Lowercase PL/pgSQL condition name, empty when absent.
  pub spec_name: &'static str,
}

/// Every SQLSTATE definition, sorted by SQLSTATE.
#[rustfmt::skip]
pub const PG_ERR_TABLE: &[PgErrorDef] = &[
  PgErrorDef { sqlstate: "00000", severity: Severity::Success, spec_name: "successful_completion" },
  PgErrorDef { sqlstate: "01000", severity: Severity::Warning, spec_name: "warning" },
  PgErrorDef { sqlstate: "01003", severity: Severity::Warning, spec_name: "null_value_eliminated_in_set_function" },
  PgErrorDef { sqlstate: "01004", severity: Severity::Warning, spec_name: "string_data_right_truncation" },
  PgErrorDef { sqlstate: "01006", severity: Severity::Warning, spec_name: "privilege_not_revoked" },
  PgErrorDef { sqlstate: "01007", severity: Severity::Warning, spec_name: "privilege_not_granted" },
  PgErrorDef { sqlstate: "01008", severity: Severity::Warning, spec_name: "implicit_zero_bit_padding" },
  PgErrorDef { sqlstate: "0100C", severity: Severity::Warning, spec_name: "dynamic_result_sets_returned" },
  PgErrorDef { sqlstate: "01P01", severity: Severity::Warning, spec_name: "deprecated_feature" },
  PgErrorDef { sqlstate: "02000", severity: Severity::Warning, spec_name: "no_data" },
  PgErrorDef { sqlstate: "02001", severity: Severity::Warning, spec_name: "no_additional_dynamic_result_sets_returned" },
  PgErrorDef { sqlstate: "03000", severity: Severity::Error, spec_name: "sql_statement_not_yet_complete" },
  PgErrorDef { sqlstate: "08000", severity: Severity::Error, spec_name: "connection_exception" },
  PgErrorDef { sqlstate: "08001", severity: Severity::Error, spec_name: "sqlclient_unable_to_establish_sqlconnection" },
  PgErrorDef { sqlstate: "08003", severity: Severity::Error, spec_name: "connection_does_not_exist" },
  PgErrorDef { sqlstate: "08004", severity: Severity::Error, spec_name: "sqlserver_rejected_establishment_of_sqlconnection" },
  PgErrorDef { sqlstate: "08006", severity: Severity::Error, spec_name: "connection_failure" },
  PgErrorDef { sqlstate: "08007", severity: Severity::Error, spec_name: "transaction_resolution_unknown" },
  PgErrorDef { sqlstate: "08P01", severity: Severity::Error, spec_name: "protocol_violation" },
  PgErrorDef { sqlstate: "09000", severity: Severity::Error, spec_name: "triggered_action_exception" },
  PgErrorDef { sqlstate: "0A000", severity: Severity::Error, spec_name: "feature_not_supported" },
  PgErrorDef { sqlstate: "0B000", severity: Severity::Error, spec_name: "invalid_transaction_initiation" },
  PgErrorDef { sqlstate: "0F000", severity: Severity::Error, spec_name: "locator_exception" },
  PgErrorDef { sqlstate: "0F001", severity: Severity::Error, spec_name: "invalid_locator_specification" },
  PgErrorDef { sqlstate: "0L000", severity: Severity::Error, spec_name: "invalid_grantor" },
  PgErrorDef { sqlstate: "0LP01", severity: Severity::Error, spec_name: "invalid_grant_operation" },
  PgErrorDef { sqlstate: "0P000", severity: Severity::Error, spec_name: "invalid_role_specification" },
  PgErrorDef { sqlstate: "0Z000", severity: Severity::Error, spec_name: "diagnostics_exception" },
  PgErrorDef { sqlstate: "0Z002", severity: Severity::Error, spec_name: "stacked_diagnostics_accessed_without_active_handler" },
  PgErrorDef { sqlstate: "10608", severity: Severity::Error, spec_name: "invalid_argument_for_xquery" },
  PgErrorDef { sqlstate: "20000", severity: Severity::Error, spec_name: "case_not_found" },
  PgErrorDef { sqlstate: "21000", severity: Severity::Error, spec_name: "cardinality_violation" },
  PgErrorDef { sqlstate: "22000", severity: Severity::Error, spec_name: "data_exception" },
  PgErrorDef { sqlstate: "22001", severity: Severity::Error, spec_name: "string_data_right_truncation" },
  PgErrorDef { sqlstate: "22002", severity: Severity::Error, spec_name: "null_value_no_indicator_parameter" },
  PgErrorDef { sqlstate: "22003", severity: Severity::Error, spec_name: "numeric_value_out_of_range" },
  PgErrorDef { sqlstate: "22004", severity: Severity::Error, spec_name: "null_value_not_allowed" },
  PgErrorDef { sqlstate: "22005", severity: Severity::Error, spec_name: "error_in_assignment" },
  PgErrorDef { sqlstate: "22007", severity: Severity::Error, spec_name: "invalid_datetime_format" },
  PgErrorDef { sqlstate: "22008", severity: Severity::Error, spec_name: "datetime_field_overflow" },
  PgErrorDef { sqlstate: "22009", severity: Severity::Error, spec_name: "invalid_time_zone_displacement_value" },
  PgErrorDef { sqlstate: "2200B", severity: Severity::Error, spec_name: "escape_character_conflict" },
  PgErrorDef { sqlstate: "2200C", severity: Severity::Error, spec_name: "invalid_use_of_escape_character" },
  PgErrorDef { sqlstate: "2200D", severity: Severity::Error, spec_name: "invalid_escape_octet" },
  PgErrorDef { sqlstate: "2200F", severity: Severity::Error, spec_name: "zero_length_character_string" },
  PgErrorDef { sqlstate: "2200G", severity: Severity::Error, spec_name: "most_specific_type_mismatch" },
  PgErrorDef { sqlstate: "2200H", severity: Severity::Error, spec_name: "sequence_generator_limit_exceeded" },
  PgErrorDef { sqlstate: "2200L", severity: Severity::Error, spec_name: "not_an_xml_document" },
  PgErrorDef { sqlstate: "2200M", severity: Severity::Error, spec_name: "invalid_xml_document" },
  PgErrorDef { sqlstate: "2200N", severity: Severity::Error, spec_name: "invalid_xml_content" },
  PgErrorDef { sqlstate: "2200S", severity: Severity::Error, spec_name: "invalid_xml_comment" },
  PgErrorDef { sqlstate: "2200T", severity: Severity::Error, spec_name: "invalid_xml_processing_instruction" },
  PgErrorDef { sqlstate: "22010", severity: Severity::Error, spec_name: "invalid_indicator_parameter_value" },
  PgErrorDef { sqlstate: "22011", severity: Severity::Error, spec_name: "substring_error" },
  PgErrorDef { sqlstate: "22012", severity: Severity::Error, spec_name: "division_by_zero" },
  PgErrorDef { sqlstate: "22013", severity: Severity::Error, spec_name: "invalid_preceding_or_following_size" },
  PgErrorDef { sqlstate: "22014", severity: Severity::Error, spec_name: "invalid_argument_for_ntile_function" },
  PgErrorDef { sqlstate: "22015", severity: Severity::Error, spec_name: "interval_field_overflow" },
  PgErrorDef { sqlstate: "22016", severity: Severity::Error, spec_name: "invalid_argument_for_nth_value_function" },
  PgErrorDef { sqlstate: "22018", severity: Severity::Error, spec_name: "invalid_character_value_for_cast" },
  PgErrorDef { sqlstate: "22019", severity: Severity::Error, spec_name: "invalid_escape_character" },
  PgErrorDef { sqlstate: "2201B", severity: Severity::Error, spec_name: "invalid_regular_expression" },
  PgErrorDef { sqlstate: "2201E", severity: Severity::Error, spec_name: "invalid_argument_for_logarithm" },
  PgErrorDef { sqlstate: "2201F", severity: Severity::Error, spec_name: "invalid_argument_for_power_function" },
  PgErrorDef { sqlstate: "2201G", severity: Severity::Error, spec_name: "invalid_argument_for_width_bucket_function" },
  PgErrorDef { sqlstate: "2201W", severity: Severity::Error, spec_name: "invalid_row_count_in_limit_clause" },
  PgErrorDef { sqlstate: "2201X", severity: Severity::Error, spec_name: "invalid_row_count_in_result_offset_clause" },
  PgErrorDef { sqlstate: "22021", severity: Severity::Error, spec_name: "character_not_in_repertoire" },
  PgErrorDef { sqlstate: "22022", severity: Severity::Error, spec_name: "indicator_overflow" },
  PgErrorDef { sqlstate: "22023", severity: Severity::Error, spec_name: "invalid_parameter_value" },
  PgErrorDef { sqlstate: "22024", severity: Severity::Error, spec_name: "unterminated_c_string" },
  PgErrorDef { sqlstate: "22025", severity: Severity::Error, spec_name: "invalid_escape_sequence" },
  PgErrorDef { sqlstate: "22026", severity: Severity::Error, spec_name: "string_data_length_mismatch" },
  PgErrorDef { sqlstate: "22027", severity: Severity::Error, spec_name: "trim_error" },
  PgErrorDef { sqlstate: "2202E", severity: Severity::Error, spec_name: "array_subscript_error" },
  PgErrorDef { sqlstate: "2202G", severity: Severity::Error, spec_name: "invalid_tablesample_repeat" },
  PgErrorDef { sqlstate: "2202H", severity: Severity::Error, spec_name: "invalid_tablesample_argument" },
  PgErrorDef { sqlstate: "22030", severity: Severity::Error, spec_name: "duplicate_json_object_key_value" },
  PgErrorDef { sqlstate: "22031", severity: Severity::Error, spec_name: "invalid_argument_for_sql_json_datetime_function" },
  PgErrorDef { sqlstate: "22032", severity: Severity::Error, spec_name: "invalid_json_text" },
  PgErrorDef { sqlstate: "22033", severity: Severity::Error, spec_name: "invalid_sql_json_subscript" },
  PgErrorDef { sqlstate: "22034", severity: Severity::Error, spec_name: "more_than_one_sql_json_item" },
  PgErrorDef { sqlstate: "22035", severity: Severity::Error, spec_name: "no_sql_json_item" },
  PgErrorDef { sqlstate: "22036", severity: Severity::Error, spec_name: "non_numeric_sql_json_item" },
  PgErrorDef { sqlstate: "22037", severity: Severity::Error, spec_name: "non_unique_keys_in_a_json_object" },
  PgErrorDef { sqlstate: "22038", severity: Severity::Error, spec_name: "singleton_sql_json_item_required" },
  PgErrorDef { sqlstate: "22039", severity: Severity::Error, spec_name: "sql_json_array_not_found" },
  PgErrorDef { sqlstate: "2203A", severity: Severity::Error, spec_name: "sql_json_member_not_found" },
  PgErrorDef { sqlstate: "2203B", severity: Severity::Error, spec_name: "sql_json_number_not_found" },
  PgErrorDef { sqlstate: "2203C", severity: Severity::Error, spec_name: "sql_json_object_not_found" },
  PgErrorDef { sqlstate: "2203D", severity: Severity::Error, spec_name: "too_many_json_array_elements" },
  PgErrorDef { sqlstate: "2203E", severity: Severity::Error, spec_name: "too_many_json_object_members" },
  PgErrorDef { sqlstate: "2203F", severity: Severity::Error, spec_name: "sql_json_scalar_required" },
  PgErrorDef { sqlstate: "2203G", severity: Severity::Error, spec_name: "sql_json_item_cannot_be_cast_to_target_type" },
  PgErrorDef { sqlstate: "22P01", severity: Severity::Error, spec_name: "floating_point_exception" },
  PgErrorDef { sqlstate: "22P02", severity: Severity::Error, spec_name: "invalid_text_representation" },
  PgErrorDef { sqlstate: "22P03", severity: Severity::Error, spec_name: "invalid_binary_representation" },
  PgErrorDef { sqlstate: "22P04", severity: Severity::Error, spec_name: "bad_copy_file_format" },
  PgErrorDef { sqlstate: "22P05", severity: Severity::Error, spec_name: "untranslatable_character" },
  PgErrorDef { sqlstate: "22P06", severity: Severity::Error, spec_name: "nonstandard_use_of_escape_character" },
  PgErrorDef { sqlstate: "22P07", severity: Severity::Error, spec_name: "datum_version_mismatch" },
  PgErrorDef { sqlstate: "23000", severity: Severity::Error, spec_name: "integrity_constraint_violation" },
  PgErrorDef { sqlstate: "23001", severity: Severity::Error, spec_name: "restrict_violation" },
  PgErrorDef { sqlstate: "23502", severity: Severity::Error, spec_name: "not_null_violation" },
  PgErrorDef { sqlstate: "23503", severity: Severity::Error, spec_name: "foreign_key_violation" },
  PgErrorDef { sqlstate: "23505", severity: Severity::Error, spec_name: "unique_violation" },
  PgErrorDef { sqlstate: "23514", severity: Severity::Error, spec_name: "check_violation" },
  PgErrorDef { sqlstate: "23P01", severity: Severity::Error, spec_name: "exclusion_violation" },
  PgErrorDef { sqlstate: "24000", severity: Severity::Error, spec_name: "invalid_cursor_state" },
  PgErrorDef { sqlstate: "25000", severity: Severity::Error, spec_name: "invalid_transaction_state" },
  PgErrorDef { sqlstate: "25001", severity: Severity::Error, spec_name: "active_sql_transaction" },
  PgErrorDef { sqlstate: "25002", severity: Severity::Error, spec_name: "branch_transaction_already_active" },
  PgErrorDef { sqlstate: "25003", severity: Severity::Error, spec_name: "inappropriate_access_mode_for_branch_transaction" },
  PgErrorDef { sqlstate: "25004", severity: Severity::Error, spec_name: "inappropriate_isolation_level_for_branch_transaction" },
  PgErrorDef { sqlstate: "25005", severity: Severity::Error, spec_name: "no_active_sql_transaction_for_branch_transaction" },
  PgErrorDef { sqlstate: "25006", severity: Severity::Error, spec_name: "read_only_sql_transaction" },
  PgErrorDef { sqlstate: "25007", severity: Severity::Error, spec_name: "schema_and_data_statement_mixing_not_supported" },
  PgErrorDef { sqlstate: "25008", severity: Severity::Error, spec_name: "held_cursor_requires_same_isolation_level" },
  PgErrorDef { sqlstate: "25P01", severity: Severity::Error, spec_name: "no_active_sql_transaction" },
  PgErrorDef { sqlstate: "25P02", severity: Severity::Error, spec_name: "in_failed_sql_transaction" },
  PgErrorDef { sqlstate: "25P03", severity: Severity::Error, spec_name: "idle_in_transaction_session_timeout" },
  PgErrorDef { sqlstate: "25P04", severity: Severity::Error, spec_name: "transaction_timeout" },
  PgErrorDef { sqlstate: "26000", severity: Severity::Error, spec_name: "invalid_sql_statement_name" },
  PgErrorDef { sqlstate: "27000", severity: Severity::Error, spec_name: "triggered_data_change_violation" },
  PgErrorDef { sqlstate: "28000", severity: Severity::Error, spec_name: "invalid_authorization_specification" },
  PgErrorDef { sqlstate: "28P01", severity: Severity::Error, spec_name: "invalid_password" },
  PgErrorDef { sqlstate: "2B000", severity: Severity::Error, spec_name: "dependent_privilege_descriptors_still_exist" },
  PgErrorDef { sqlstate: "2BP01", severity: Severity::Error, spec_name: "dependent_objects_still_exist" },
  PgErrorDef { sqlstate: "2D000", severity: Severity::Error, spec_name: "invalid_transaction_termination" },
  PgErrorDef { sqlstate: "2F000", severity: Severity::Error, spec_name: "sql_routine_exception" },
  PgErrorDef { sqlstate: "2F002", severity: Severity::Error, spec_name: "modifying_sql_data_not_permitted" },
  PgErrorDef { sqlstate: "2F003", severity: Severity::Error, spec_name: "prohibited_sql_statement_attempted" },
  PgErrorDef { sqlstate: "2F004", severity: Severity::Error, spec_name: "reading_sql_data_not_permitted" },
  PgErrorDef { sqlstate: "2F005", severity: Severity::Error, spec_name: "function_executed_no_return_statement" },
  PgErrorDef { sqlstate: "34000", severity: Severity::Error, spec_name: "invalid_cursor_name" },
  PgErrorDef { sqlstate: "38000", severity: Severity::Error, spec_name: "external_routine_exception" },
  PgErrorDef { sqlstate: "38001", severity: Severity::Error, spec_name: "containing_sql_not_permitted" },
  PgErrorDef { sqlstate: "38002", severity: Severity::Error, spec_name: "modifying_sql_data_not_permitted" },
  PgErrorDef { sqlstate: "38003", severity: Severity::Error, spec_name: "prohibited_sql_statement_attempted" },
  PgErrorDef { sqlstate: "38004", severity: Severity::Error, spec_name: "reading_sql_data_not_permitted" },
  PgErrorDef { sqlstate: "39000", severity: Severity::Error, spec_name: "external_routine_invocation_exception" },
  PgErrorDef { sqlstate: "39001", severity: Severity::Error, spec_name: "invalid_sqlstate_returned" },
  PgErrorDef { sqlstate: "39004", severity: Severity::Error, spec_name: "null_value_not_allowed" },
  PgErrorDef { sqlstate: "39P01", severity: Severity::Error, spec_name: "trigger_protocol_violated" },
  PgErrorDef { sqlstate: "39P02", severity: Severity::Error, spec_name: "srf_protocol_violated" },
  PgErrorDef { sqlstate: "39P03", severity: Severity::Error, spec_name: "event_trigger_protocol_violated" },
  PgErrorDef { sqlstate: "3B000", severity: Severity::Error, spec_name: "savepoint_exception" },
  PgErrorDef { sqlstate: "3B001", severity: Severity::Error, spec_name: "invalid_savepoint_specification" },
  PgErrorDef { sqlstate: "3D000", severity: Severity::Error, spec_name: "invalid_catalog_name" },
  PgErrorDef { sqlstate: "3F000", severity: Severity::Error, spec_name: "invalid_schema_name" },
  PgErrorDef { sqlstate: "40000", severity: Severity::Error, spec_name: "transaction_rollback" },
  PgErrorDef { sqlstate: "40001", severity: Severity::Error, spec_name: "serialization_failure" },
  PgErrorDef { sqlstate: "40002", severity: Severity::Error, spec_name: "transaction_integrity_constraint_violation" },
  PgErrorDef { sqlstate: "40003", severity: Severity::Error, spec_name: "statement_completion_unknown" },
  PgErrorDef { sqlstate: "40P01", severity: Severity::Error, spec_name: "deadlock_detected" },
  PgErrorDef { sqlstate: "42000", severity: Severity::Error, spec_name: "syntax_error_or_access_rule_violation" },
  PgErrorDef { sqlstate: "42501", severity: Severity::Error, spec_name: "insufficient_privilege" },
  PgErrorDef { sqlstate: "42601", severity: Severity::Error, spec_name: "syntax_error" },
  PgErrorDef { sqlstate: "42602", severity: Severity::Error, spec_name: "invalid_name" },
  PgErrorDef { sqlstate: "42611", severity: Severity::Error, spec_name: "invalid_column_definition" },
  PgErrorDef { sqlstate: "42622", severity: Severity::Error, spec_name: "name_too_long" },
  PgErrorDef { sqlstate: "42701", severity: Severity::Error, spec_name: "duplicate_column" },
  PgErrorDef { sqlstate: "42702", severity: Severity::Error, spec_name: "ambiguous_column" },
  PgErrorDef { sqlstate: "42703", severity: Severity::Error, spec_name: "undefined_column" },
  PgErrorDef { sqlstate: "42704", severity: Severity::Error, spec_name: "undefined_object" },
  PgErrorDef { sqlstate: "42710", severity: Severity::Error, spec_name: "duplicate_object" },
  PgErrorDef { sqlstate: "42712", severity: Severity::Error, spec_name: "duplicate_alias" },
  PgErrorDef { sqlstate: "42723", severity: Severity::Error, spec_name: "duplicate_function" },
  PgErrorDef { sqlstate: "42725", severity: Severity::Error, spec_name: "ambiguous_function" },
  PgErrorDef { sqlstate: "42803", severity: Severity::Error, spec_name: "grouping_error" },
  PgErrorDef { sqlstate: "42804", severity: Severity::Error, spec_name: "datatype_mismatch" },
  PgErrorDef { sqlstate: "42809", severity: Severity::Error, spec_name: "wrong_object_type" },
  PgErrorDef { sqlstate: "42830", severity: Severity::Error, spec_name: "invalid_foreign_key" },
  PgErrorDef { sqlstate: "42846", severity: Severity::Error, spec_name: "cannot_coerce" },
  PgErrorDef { sqlstate: "42883", severity: Severity::Error, spec_name: "undefined_function" },
  PgErrorDef { sqlstate: "428C9", severity: Severity::Error, spec_name: "generated_always" },
  PgErrorDef { sqlstate: "42939", severity: Severity::Error, spec_name: "reserved_name" },
  PgErrorDef { sqlstate: "42P01", severity: Severity::Error, spec_name: "undefined_table" },
  PgErrorDef { sqlstate: "42P02", severity: Severity::Error, spec_name: "undefined_parameter" },
  PgErrorDef { sqlstate: "42P03", severity: Severity::Error, spec_name: "duplicate_cursor" },
  PgErrorDef { sqlstate: "42P04", severity: Severity::Error, spec_name: "duplicate_database" },
  PgErrorDef { sqlstate: "42P05", severity: Severity::Error, spec_name: "duplicate_prepared_statement" },
  PgErrorDef { sqlstate: "42P06", severity: Severity::Error, spec_name: "duplicate_schema" },
  PgErrorDef { sqlstate: "42P07", severity: Severity::Error, spec_name: "duplicate_table" },
  PgErrorDef { sqlstate: "42P08", severity: Severity::Error, spec_name: "ambiguous_parameter" },
  PgErrorDef { sqlstate: "42P09", severity: Severity::Error, spec_name: "ambiguous_alias" },
  PgErrorDef { sqlstate: "42P10", severity: Severity::Error, spec_name: "invalid_column_reference" },
  PgErrorDef { sqlstate: "42P11", severity: Severity::Error, spec_name: "invalid_cursor_definition" },
  PgErrorDef { sqlstate: "42P12", severity: Severity::Error, spec_name: "invalid_database_definition" },
  PgErrorDef { sqlstate: "42P13", severity: Severity::Error, spec_name: "invalid_function_definition" },
  PgErrorDef { sqlstate: "42P14", severity: Severity::Error, spec_name: "invalid_prepared_statement_definition" },
  PgErrorDef { sqlstate: "42P15", severity: Severity::Error, spec_name: "invalid_schema_definition" },
  PgErrorDef { sqlstate: "42P16", severity: Severity::Error, spec_name: "invalid_table_definition" },
  PgErrorDef { sqlstate: "42P17", severity: Severity::Error, spec_name: "invalid_object_definition" },
  PgErrorDef { sqlstate: "42P18", severity: Severity::Error, spec_name: "indeterminate_datatype" },
  PgErrorDef { sqlstate: "42P19", severity: Severity::Error, spec_name: "invalid_recursion" },
  PgErrorDef { sqlstate: "42P20", severity: Severity::Error, spec_name: "windowing_error" },
  PgErrorDef { sqlstate: "42P21", severity: Severity::Error, spec_name: "collation_mismatch" },
  PgErrorDef { sqlstate: "42P22", severity: Severity::Error, spec_name: "indeterminate_collation" },
  PgErrorDef { sqlstate: "44000", severity: Severity::Error, spec_name: "with_check_option_violation" },
  PgErrorDef { sqlstate: "53000", severity: Severity::Error, spec_name: "insufficient_resources" },
  PgErrorDef { sqlstate: "53100", severity: Severity::Error, spec_name: "disk_full" },
  PgErrorDef { sqlstate: "53200", severity: Severity::Error, spec_name: "out_of_memory" },
  PgErrorDef { sqlstate: "53300", severity: Severity::Error, spec_name: "too_many_connections" },
  PgErrorDef { sqlstate: "53400", severity: Severity::Error, spec_name: "configuration_limit_exceeded" },
  PgErrorDef { sqlstate: "54000", severity: Severity::Error, spec_name: "program_limit_exceeded" },
  PgErrorDef { sqlstate: "54001", severity: Severity::Error, spec_name: "statement_too_complex" },
  PgErrorDef { sqlstate: "54011", severity: Severity::Error, spec_name: "too_many_columns" },
  PgErrorDef { sqlstate: "54023", severity: Severity::Error, spec_name: "too_many_arguments" },
  PgErrorDef { sqlstate: "55000", severity: Severity::Error, spec_name: "object_not_in_prerequisite_state" },
  PgErrorDef { sqlstate: "55006", severity: Severity::Error, spec_name: "object_in_use" },
  PgErrorDef { sqlstate: "55P02", severity: Severity::Error, spec_name: "cant_change_runtime_param" },
  PgErrorDef { sqlstate: "55P03", severity: Severity::Error, spec_name: "lock_not_available" },
  PgErrorDef { sqlstate: "55P04", severity: Severity::Error, spec_name: "unsafe_new_enum_value_usage" },
  PgErrorDef { sqlstate: "57000", severity: Severity::Error, spec_name: "operator_intervention" },
  PgErrorDef { sqlstate: "57014", severity: Severity::Error, spec_name: "query_canceled" },
  PgErrorDef { sqlstate: "57P01", severity: Severity::Error, spec_name: "admin_shutdown" },
  PgErrorDef { sqlstate: "57P02", severity: Severity::Error, spec_name: "crash_shutdown" },
  PgErrorDef { sqlstate: "57P03", severity: Severity::Error, spec_name: "cannot_connect_now" },
  PgErrorDef { sqlstate: "57P04", severity: Severity::Error, spec_name: "database_dropped" },
  PgErrorDef { sqlstate: "57P05", severity: Severity::Error, spec_name: "idle_session_timeout" },
  PgErrorDef { sqlstate: "58000", severity: Severity::Error, spec_name: "system_error" },
  PgErrorDef { sqlstate: "58030", severity: Severity::Error, spec_name: "io_error" },
  PgErrorDef { sqlstate: "58P01", severity: Severity::Error, spec_name: "undefined_file" },
  PgErrorDef { sqlstate: "58P02", severity: Severity::Error, spec_name: "duplicate_file" },
  PgErrorDef { sqlstate: "58P03", severity: Severity::Error, spec_name: "file_name_too_long" },
  PgErrorDef { sqlstate: "F0000", severity: Severity::Error, spec_name: "config_file_error" },
  PgErrorDef { sqlstate: "F0001", severity: Severity::Error, spec_name: "lock_file_exists" },
  PgErrorDef { sqlstate: "HV000", severity: Severity::Error, spec_name: "fdw_error" },
  PgErrorDef { sqlstate: "HV001", severity: Severity::Error, spec_name: "fdw_out_of_memory" },
  PgErrorDef { sqlstate: "HV002", severity: Severity::Error, spec_name: "fdw_dynamic_parameter_value_needed" },
  PgErrorDef { sqlstate: "HV004", severity: Severity::Error, spec_name: "fdw_invalid_data_type" },
  PgErrorDef { sqlstate: "HV005", severity: Severity::Error, spec_name: "fdw_column_name_not_found" },
  PgErrorDef { sqlstate: "HV006", severity: Severity::Error, spec_name: "fdw_invalid_data_type_descriptors" },
  PgErrorDef { sqlstate: "HV007", severity: Severity::Error, spec_name: "fdw_invalid_column_name" },
  PgErrorDef { sqlstate: "HV008", severity: Severity::Error, spec_name: "fdw_invalid_column_number" },
  PgErrorDef { sqlstate: "HV009", severity: Severity::Error, spec_name: "fdw_invalid_use_of_null_pointer" },
  PgErrorDef { sqlstate: "HV00A", severity: Severity::Error, spec_name: "fdw_invalid_string_format" },
  PgErrorDef { sqlstate: "HV00B", severity: Severity::Error, spec_name: "fdw_invalid_handle" },
  PgErrorDef { sqlstate: "HV00C", severity: Severity::Error, spec_name: "fdw_invalid_option_index" },
  PgErrorDef { sqlstate: "HV00D", severity: Severity::Error, spec_name: "fdw_invalid_option_name" },
  PgErrorDef { sqlstate: "HV00J", severity: Severity::Error, spec_name: "fdw_option_name_not_found" },
  PgErrorDef { sqlstate: "HV00K", severity: Severity::Error, spec_name: "fdw_reply_handle" },
  PgErrorDef { sqlstate: "HV00L", severity: Severity::Error, spec_name: "fdw_unable_to_create_execution" },
  PgErrorDef { sqlstate: "HV00M", severity: Severity::Error, spec_name: "fdw_unable_to_create_reply" },
  PgErrorDef { sqlstate: "HV00N", severity: Severity::Error, spec_name: "fdw_unable_to_establish_connection" },
  PgErrorDef { sqlstate: "HV00P", severity: Severity::Error, spec_name: "fdw_no_schemas" },
  PgErrorDef { sqlstate: "HV00Q", severity: Severity::Error, spec_name: "fdw_schema_not_found" },
  PgErrorDef { sqlstate: "HV00R", severity: Severity::Error, spec_name: "fdw_table_not_found" },
  PgErrorDef { sqlstate: "HV010", severity: Severity::Error, spec_name: "fdw_function_sequence_error" },
  PgErrorDef { sqlstate: "HV014", severity: Severity::Error, spec_name: "fdw_too_many_handles" },
  PgErrorDef { sqlstate: "HV021", severity: Severity::Error, spec_name: "fdw_inconsistent_descriptor_information" },
  PgErrorDef { sqlstate: "HV024", severity: Severity::Error, spec_name: "fdw_invalid_attribute_value" },
  PgErrorDef { sqlstate: "HV090", severity: Severity::Error, spec_name: "fdw_invalid_string_length_or_buffer_length" },
  PgErrorDef { sqlstate: "HV091", severity: Severity::Error, spec_name: "fdw_invalid_descriptor_field_identifier" },
  PgErrorDef { sqlstate: "P0000", severity: Severity::Error, spec_name: "plpgsql_error" },
  PgErrorDef { sqlstate: "P0001", severity: Severity::Error, spec_name: "raise_exception" },
  PgErrorDef { sqlstate: "P0002", severity: Severity::Error, spec_name: "no_data_found" },
  PgErrorDef { sqlstate: "P0003", severity: Severity::Error, spec_name: "too_many_rows" },
  PgErrorDef { sqlstate: "P0004", severity: Severity::Error, spec_name: "assert_failure" },
  PgErrorDef { sqlstate: "XX000", severity: Severity::Error, spec_name: "internal_error" },
  PgErrorDef { sqlstate: "XX001", severity: Severity::Error, spec_name: "data_corrupted" },
  PgErrorDef { sqlstate: "XX002", severity: Severity::Error, spec_name: "index_corrupted" },
];

/// Number of dense slots in the SQLSTATE class index.
const CLASS_SLOT_CNT: usize = 36 * 36;

/// Sentinel for a byte outside the `[0-9A-Z]` SQLSTATE class alphabet.
const CLASS_SLOT_NONE: usize = CLASS_SLOT_CNT;

/// Dense digit for one SQLSTATE class byte.
const fn class_digit(byte: u8) -> usize {
  match byte {
    b'0'..=b'9' => (byte - b'0') as usize,
    b'A'..=b'Z' => (byte - b'A') as usize + 10,
    _ => CLASS_SLOT_NONE,
  }
}

/// Dense slot of one two-byte SQLSTATE class.
const fn class_slot(first: u8, second: u8) -> usize {
  let high = class_digit(first);
  let low = class_digit(second);
  if high >= 36 || low >= 36 {
    return CLASS_SLOT_NONE;
  }
  high * 36 + low
}

/// Half-open `[start, end)` range of every class inside [`PG_ERR_TABLE`].
///
/// A zero-width range marks a class PostgreSQL 19 does not define.
const fn build_class_range() -> [(u16, u16); CLASS_SLOT_CNT] {
  let mut out = [(0_u16, 0_u16); CLASS_SLOT_CNT];
  let mut index = 0;
  while index < PG_ERR_TABLE.len() {
    let code = PG_ERR_TABLE[index].sqlstate.as_bytes();
    let slot = class_slot(code[0], code[1]);
    let start = index;
    while index < PG_ERR_TABLE.len() {
      let next = PG_ERR_TABLE[index].sqlstate.as_bytes();
      if class_slot(next[0], next[1]) != slot {
        break;
      }
      index += 1;
    }
    out[slot] = (start as u16, index as u16);
  }
  out
}

/// Class-indexed lookup table derived from [`PG_ERR_TABLE`].
static PG_ERR_CLASS_RANGE: [(u16, u16); CLASS_SLOT_CNT] = build_class_range();

/// Resolves a SQLSTATE to its lowercase PL/pgSQL condition name.
///
/// The class slot is an O(1) array index; only the entries of that one class
/// are searched.
#[must_use]
pub fn lookup_condition(sqlstate: &str) -> Option<&'static str> {
  let code = sqlstate.as_bytes();
  if code.len() != 5 {
    return None;
  }
  let slot = class_slot(code[0], code[1]);
  if slot >= CLASS_SLOT_CNT {
    return None;
  }
  let (start, end) = PG_ERR_CLASS_RANGE[slot];
  if start == end {
    return None;
  }
  let class_li = &PG_ERR_TABLE[usize::from(start)..usize::from(end)];
  class_li
    .binary_search_by(|entry| entry.sqlstate.cmp(sqlstate))
    .ok()
    .map(|index| class_li[index].spec_name)
    .filter(|name| !name.is_empty())
}

const fn bytes_eq(left: &[u8], right: &[u8]) -> bool {
  if left.len() != right.len() {
    return false;
  }
  let mut idx = 0;
  while idx < left.len() {
    if left[idx] != right[idx] {
      return false;
    }
    idx += 1;
  }
  true
}

const fn bytes_lt_ci(left: &[u8], right: &[u8]) -> bool {
  let min_len = if left.len() < right.len() {
    left.len()
  } else {
    right.len()
  };
  let mut idx = 0;
  while idx < min_len {
    let left_byte = left[idx].to_ascii_lowercase();
    let right_byte = right[idx].to_ascii_lowercase();
    if left_byte != right_byte {
      return left_byte < right_byte;
    }
    idx += 1;
  }
  left.len() < right.len()
}

/// Builds a condition-name index sorted ASCII case-insensitively over [`PG_ERR_TABLE`].
///
/// When PostgreSQL assigns two SQLSTATE codes to the same condition name (such as
/// `string_data_right_truncation`), `Severity::Error` wins over `Severity::Warning`.
const fn build_condition_index() -> ([u16; PG_ERR_TABLE.len()], usize) {
  let mut out = [0_u16; PG_ERR_TABLE.len()];
  let mut len = 0;
  let mut idx = 0;
  while idx < PG_ERR_TABLE.len() {
    let cand = PG_ERR_TABLE[idx];
    if !cand.spec_name.is_empty() {
      let mut dup = 0;
      let mut seen = false;
      while dup < len {
        let cur = PG_ERR_TABLE[out[dup] as usize];
        if bytes_eq(cur.spec_name.as_bytes(), cand.spec_name.as_bytes()) {
          if !matches!(cur.severity, Severity::Error) && matches!(cand.severity, Severity::Error) {
            out[dup] = idx as u16;
          }
          seen = true;
          break;
        }
        dup += 1;
      }
      if !seen {
        out[len] = idx as u16;
        len += 1;
      }
    }
    idx += 1;
  }
  let mut step = 1;
  while step < len {
    let key = out[step];
    let key_name = PG_ERR_TABLE[key as usize].spec_name.as_bytes();
    let mut pos = step;
    while pos > 0 {
      let prev_name = PG_ERR_TABLE[out[pos - 1] as usize].spec_name.as_bytes();
      if !bytes_lt_ci(key_name, prev_name) {
        break;
      }
      out[pos] = out[pos - 1];
      pos -= 1;
    }
    out[pos] = key;
    step += 1;
  }
  (out, len)
}

/// Condition-name index derived at compile time from [`PG_ERR_TABLE`].
static PG_ERR_COND_INDEX: ([u16; PG_ERR_TABLE.len()], usize) = build_condition_index();

/// ASCII case-insensitive ordering over condition names.
fn cmp_ascii_ci(left: &str, right: &str) -> Ordering {
  let mut left_iter = left.bytes();
  let mut right_iter = right.bytes();
  loop {
    match (left_iter.next(), right_iter.next()) {
      (None, None) => return Ordering::Equal,
      (None, Some(_)) => return Ordering::Less,
      (Some(_), None) => return Ordering::Greater,
      (Some(left_byte), Some(right_byte)) => {
        let ord = left_byte
          .to_ascii_lowercase()
          .cmp(&right_byte.to_ascii_lowercase());
        if ord.is_ne() {
          return ord;
        }
      }
    }
  }
}

/// Resolves a PL/pgSQL condition name to its authoritative SQLSTATE.
#[must_use]
pub fn lookup_sqlstate(condition: &str) -> Option<&'static str> {
  if condition.is_empty() {
    return None;
  }
  let table = &PG_ERR_COND_INDEX.0[..PG_ERR_COND_INDEX.1];
  table
    .binary_search_by(|&index| cmp_ascii_ci(PG_ERR_TABLE[usize::from(index)].spec_name, condition))
    .ok()
    .map(|pos| PG_ERR_TABLE[usize::from(table[pos])].sqlstate)
}
