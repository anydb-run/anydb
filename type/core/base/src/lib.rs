//! Shared primitives for anydb: identifiers, key ranges, numeric values,
//! zero-copy datum, read-only column view, bounded no-IO runtime helpers and the
//! error type crossing every layer.
//!
//! This crate performs no file or socket IO. It uses `hio_ctrl` for
//! budget-aware retry and deadline checks.

mod acl;
mod array;
mod ascii;
mod autoid;
mod backup_manifest;
mod clock;
mod column_view;
mod credential;
pub mod crypto;
mod datum;
mod datum_codec;
mod diag;
mod duration;
mod error;
mod flow;
mod hash;
mod id;
mod identity;
mod json;
mod key;
mod lock;
mod mem_tracker;
mod metric;
mod numeric;
mod pg_err_table;
mod pg_oid;
mod pg_type;
mod sql;
mod sqlstate;
mod text;
mod tier;
mod timeout;
mod usage;
mod vector;
mod version;
mod wire;

pub use acl::{
  OBJ_ACL_DB, OBJ_ACL_SCHEMA, OBJ_ACL_SEQUENCE, OBJ_ACL_TYPE, OBJ_ACL_VIEW, ObjAclKind, PRIV_ALL,
  PRIV_ALL_TABLE, PRIV_COLUMN_ALL, PRIV_DB_ALL, PRIV_DB_CONNECT, PRIV_DB_CREATE, PRIV_DB_TEMP,
  PRIV_DELETE, PRIV_INSERT, PRIV_REFERENCES, PRIV_SCHEMA_ALL, PRIV_SCHEMA_CREATE,
  PRIV_SCHEMA_USAGE, PRIV_SELECT, PRIV_SEQ_ALL, PRIV_SEQ_SELECT, PRIV_SEQ_UPDATE, PRIV_SEQ_USAGE,
  PRIV_TRIGGER, PRIV_TRUNCATE, PRIV_TYPE_ALL, PRIV_TYPE_USAGE, PRIV_UPDATE, PUBLIC_ROLE_ID,
};
pub use anydb_spi_type::{
  BitRef, Hash16, Hash32, OwnedBit, OwnedTsQuery, OwnedTsVector, TsQueryRef, TsVectorRef, bit_cmp,
  encode_bit_wire,
};
pub use array::{
  ParsedArrayText, SqlArray, SqlArrayBuilder, SqlArrayRef, fixed_elem_width, is_text_like_elem,
  parse_array_text,
};
pub use ascii::{parse_f64, parse_i64, parse_u64};
pub use autoid::{AutoIdCfg, AutoIdCfgErr};
pub use backup_manifest::{
  BACKUP_ROOT_FORMAT_VER, BackupManifestError, BackupRootManifest, BackupSlotPin, CAP_DICT_KEY_PIN,
  CAP_KNOWN_MASK, CAP_LOG_SPAN, CAP_MULTI_SHARD, CAP_NON_CONTIGUOUS_PHYS_ID, CatalogWatermark,
  ShardBackupSpan,
};
pub use clock::{now_ms, now_us, update_wall_clock};
pub use column_view::{ColumnView, TextLane, VIEW_WORD_BIT};
pub use credential::{AuthCredential, CredentialKind};
pub use crypto::{
  MD5_LEN, Md5, SHA256_LEN, Sha1, ct_eq, hmac_sha1, hmac_sha256, hmac_sha256_parts, md5,
  random_fill, sha1, sha256,
};
pub use datum::{
  Datum, MICRO_PER_DAY, OwnedDatum, SEC_PER_DAY, SqlInterval, decode_inet_bytes, encode_inet_bytes,
  inet_cmp, parse_inet, timetz_cmp, write_date, write_mac, write_time, write_time_tz,
  write_timestamp,
};
pub use datum_codec::{decode_datum, decode_numeric_payload, encode_datum, encode_numeric_payload};
pub use diag::{PgDiag, SqlDiag};
pub use duration::parse_duration_ms;
pub use error::{Error, Result, kv_err_to_base};
pub use flow::{FlowError, precheck, with_budget};
pub use hash::{SPLITMIX_GAMMA, SPLITMIX_MIX1, SPLITMIX_MIX2, biject64, splitmix64, unbiject64};
pub use hio_ctrl;
pub use id::{
  ColId, DatabaseId, HandleKind, IndexId, Oid, OrgId, PHYS_EXTENT_BAND_END, PHYS_EXTENT_SIZE_LI,
  PhysExtent, PrivFlag, RoleId, SchemaId, StorageEpoch, TableId, UserId,
  is_valid_phys_extent_range, phys_extent_step_for,
};
pub use identity::{LeaseOwnerId, NodeId, PID_NODE_BITS, PID_NODE_MASK, pid_node_field};
pub use json::{
  JsonbContainer, JsonbDoc, JsonbKind, JsonbRef, JsonbValRef, json_object_member_li,
  json_object_member_li_with_depth, jsonb_build_array, jsonb_build_object, jsonb_from_datum,
  jsonb_insert, jsonb_set, jsonb_strip_nulls, write_datum_json, write_escaped_json_str,
};
pub use key::{KeyBound, KeyRange, PrefixRange};
pub use lock::{LockStrength, LockWait};
pub use mem_tracker::{
  MEM_SPILL_PCT, MEM_THROTTLE_PCT, MemLevel, MemPressure, MemReject, MemReservation, MemTracker,
  core_mem_tracker, core_mem_tracker_or_init, next_mem_query_id, set_core_mem_tracker,
};
pub use metric::{ActiveGuard, RuntimeMetric};
pub use numeric::{
  CompactI128, CompactU128, MAX_SMALL_SCALE, SmallDecimal, SqlDecimal, apply_numeric_scale,
};
pub use pg_bytea::encode_hex;
pub use pg_err_table::{PG_ERR_TABLE, PgErrorDef, Severity, lookup_condition, lookup_sqlstate};
pub use pg_oid::OidMap;
pub use pg_type::PgTypeMeta;
pub use sql::{escape_sql_literal, quote_ident_always, unescape_sql_literal_inner};
pub use sqlstate::{
  SQLSTATE_ACTIVE_SQL_TXN, SQLSTATE_ADMIN_SHUTDOWN, SQLSTATE_AMBIGUOUS_COLUMN,
  SQLSTATE_ARRAY_SUBSCRIPT_ERROR, SQLSTATE_BAD_COPY_FILE_FORMAT, SQLSTATE_CANNOT_CONNECT_NOW,
  SQLSTATE_CANT_CHANGE_RUNTIME_PARAM, SQLSTATE_CARDINALITY_VIOLATION,
  SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE, SQLSTATE_CHECK_VIOLATION, SQLSTATE_CONNECTION_FAILURE,
  SQLSTATE_DATA_CORRUPTED, SQLSTATE_DATA_EXCEPTION, SQLSTATE_DATATYPE_MISMATCH,
  SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_DEPENDENT_OBJECTS_EXIST, SQLSTATE_DISK_FULL,
  SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_DUPLICATE_ALIAS, SQLSTATE_DUPLICATE_COLUMN,
  SQLSTATE_DUPLICATE_CURSOR, SQLSTATE_DUPLICATE_DATABASE, SQLSTATE_DUPLICATE_OBJECT,
  SQLSTATE_DUPLICATE_PSTATEMENT, SQLSTATE_DUPLICATE_TABLE, SQLSTATE_EXCLUSION_VIOLATION,
  SQLSTATE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_FOREIGN_KEY_VIOLATION, SQLSTATE_GROUPING_ERROR, SQLSTATE_IDLE_IN_TXN_TIMEOUT,
  SQLSTATE_IDLE_SESSION_TIMEOUT, SQLSTATE_IN_FAILED_TXN, SQLSTATE_INSUFFICIENT_PRIVILEGE,
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_AUTHORIZATION, SQLSTATE_INVALID_COLUMN_REFERENCE,
  SQLSTATE_INVALID_CURSOR_NAME, SQLSTATE_INVALID_DATETIME_FORMAT, SQLSTATE_INVALID_ESCAPE_SEQUENCE,
  SQLSTATE_INVALID_OBJECT_DEFINITION, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_INVALID_PASSWORD,
  SQLSTATE_INVALID_REGULAR_EXPRESSION, SQLSTATE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE,
  SQLSTATE_INVALID_TABLE_DEFINITION, SQLSTATE_INVALID_TEXT_REPRESENTATION,
  SQLSTATE_INVALID_TRANSACTION_TERMINATION, SQLSTATE_IO_ERROR, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_NO_ACTIVE_SQL_TRANSACTION, SQLSTATE_NOT_NULL_VIOLATION, SQLSTATE_NULL_VALUE_NOT_ALLOWED,
  SQLSTATE_NUMERIC_OUT_OF_RANGE, SQLSTATE_OBJECT_IN_USE, SQLSTATE_OBJECT_NOT_IN_PREREQ,
  SQLSTATE_OUT_OF_MEMORY, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_PROTOCOL_VIOLATION,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_READ_ONLY_TXN, SQLSTATE_SERIALIZATION_FAILURE,
  SQLSTATE_STATEMENT_TOO_COMPLEX, SQLSTATE_STRING_DATA_LENGTH_MISMATCH,
  SQLSTATE_STRING_DATA_RIGHT_TRUNCATION, SQLSTATE_SUBSTRING_ERROR, SQLSTATE_SYNTAX_ERROR,
  SQLSTATE_TOO_MANY_CONNECTIONS, SQLSTATE_TRANSACTION_RESOLUTION_UNKNOWN,
  SQLSTATE_TRANSACTION_TIMEOUT, SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_CURSOR,
  SQLSTATE_UNDEFINED_DATABASE, SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_OBJECT,
  SQLSTATE_UNDEFINED_PSTATEMENT, SQLSTATE_UNDEFINED_SAVEPOINT, SQLSTATE_UNDEFINED_SCHEMA,
  SQLSTATE_UNDEFINED_TABLE, SQLSTATE_UNIQUE_VIOLATION, SQLSTATE_WINDOWING_ERROR,
  SQLSTATE_WRONG_OBJECT_TYPE, SQLSTATE_ZERO_LENGTH_CHARACTER_STRING,
};
pub use text::{parse_fixed_offset, parse_pg_bool};
pub use tier::{StorageTier, TierPolicy, TierWritePolicy};
pub use timeout::{
  EffectiveTimeout, TimeoutBudget, TimeoutCeiling, TimeoutCfg, TimeoutKind, now_instant,
  resolve_conn_limit,
};
pub use usage::{MetaUsageCtx, MetaUsageDelta, MetaUsageEntry, RawUsageDelta};
pub use vector::{VectorBracket, parse_vector_text};
pub use version::{
  TSO_LOGICAL_BIT, TSO_LOGICAL_MASK, Tso, hlc_to_tso, hlc_to_tso_u64, tso_physical_ms, tso_to_hlc,
  tso_to_hlc_u64,
};
pub use wire::{
  ENVELOPE_HEADER_LEN, EnvelopeReader, EnvelopeWriter, TLV_CRITICAL, TLV_HEADER_LEN, TLV_TAG_MASK,
  Tlv, WireReader, WireWriter, tlv_critical, tlv_id, tlv_is_critical,
};
