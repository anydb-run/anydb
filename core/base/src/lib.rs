//! Shared primitives for anydb: identifiers, key ranges, numeric values,
//! zero-copy datum, columnar micro-batch and the error type crossing every
//! layer.
//!
//! This crate has no IO and depends only on `anydb_int` inside the workspace.

mod array;
mod batch;
mod checksum;
mod clock;
mod credential;
mod datum;
mod engine;
mod error;
mod id;
mod json;
mod key;
mod numeric;
pub mod pg_err;
mod pg_err_gen;
mod scope;
mod sql_type;
mod tier;
mod timeout;
mod usage;
mod version;

pub use array::{
  ParsedArrayText, PgArray, PgArrayBuilder, PgArrayRef, fixed_elem_width, parse_array_text_tokens,
};
pub use batch::{BatchChunk, ColumnChunk, SelVec};
pub use checksum::crc32;
pub use clock::now_us;
pub use credential::{AuthCredential, CredentialKind};
pub use datum::{
  Datum, OwnedDatum, PG_EPOCH_UNIX_DAY, PgInterval, ROW_INLINE_LEN, RowSlice, civil_from_day,
  write_date, write_time, write_time_tz,
};
pub use engine::{
  DEFAULT_KEYSPACE_PREFIX, EngineKind, KeyspaceLayout, KeyspaceSlot, MAX_KEYSPACE_PREFIX_LEN,
};
pub use error::{
  Error, Result, SQLSTATE_ACTIVE_SQL_TXN, SQLSTATE_DATA_EXCEPTION, SQLSTATE_DATATYPE_MISMATCH,
  SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_DUPLICATE_OBJECT,
  SQLSTATE_DUPLICATE_TABLE, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_IDLE_IN_TXN_TIMEOUT,
  SQLSTATE_IDLE_SESSION_TIMEOUT, SQLSTATE_IN_FAILED_TXN, SQLSTATE_INSUFFICIENT_PRIVILEGE,
  SQLSTATE_INVALID_AUTHORIZATION, SQLSTATE_INVALID_DATETIME_FORMAT,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_IO_ERROR,
  SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_NUMERIC_OUT_OF_RANGE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED, SQLSTATE_SERIALIZATION_FAILURE,
  SQLSTATE_SYNTAX_ERROR, SQLSTATE_TRANSACTION_TIMEOUT, SQLSTATE_UNDEFINED_TABLE,
};
pub use id::{
  ColId, DatabaseId, IndexId, Oid, PrivFlag, RoleId, RoleScope, SchemaId, ScopeId, StorageEpoch,
  TableId, TenantId,
};
pub use json::{JSONB_BIN_MAGIC, JsonbDoc, JsonbKind, JsonbRef, JsonbValRef, is_valid};
pub use key::{KeyBound, KeyRange, strinc};
pub use numeric::{CompactI128, MAX_SMALL_SCALE, PgNumeric};
pub use pg_err::PgDiag;
pub use scope::{KEYSPACE_PREFIX_LEN, KeyPrefix, KeyspaceId, MAX_KEYSPACE_ID, RootScope};
pub use sql_type::{OidMap, SqlType};
pub use tier::{StorageTier, TierPolicy, TierWritePolicy};
pub use timeout::{
  EffectiveTimeout, TimeoutBudget, TimeoutCeiling, TimeoutCfg, TimeoutKind, resolve_conn_limit,
};
pub use usage::UsageSlice;
pub use version::{TSO_LEN, TSO_LOGICAL_BITS, TSO_LOGICAL_MASK, Tso};
