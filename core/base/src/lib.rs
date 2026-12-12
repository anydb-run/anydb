//! Shared primitives for anydb: identifiers, key ranges, numeric values,
//! zero-copy datum, columnar micro-batch, bounded no-IO runtime helpers and the
//! error type crossing every layer.
//!
//! The crate performs no file or socket IO. The only runtime dependency is the
//! `hio` reactor, used for cooperative cancellation, single-flight wakeups and
//! idle reclaim; the workspace dependency stays `anydb_int`.

mod array;
mod ascii;
mod backoff;
mod batch;
mod cancel;
mod checksum;
mod clock;
mod credential;
pub mod crypto;
mod datum;
mod diag;
mod engine;
mod error;
mod flight;
mod flow;
mod glob;
mod id;
mod identity;
mod json;
mod key;
mod lock;
mod lru;
mod numeric;
mod scope;
mod sql_type;
mod sqlstate;
mod tier;
mod timeout;
mod usage;
mod version;
mod wire;

pub use array::{ParsedArrayText, SqlArray, SqlArrayBuilder, SqlArrayRef, parse_array_text};
pub use ascii::{parse_f64, parse_i64, parse_u64};
pub use backoff::{CAS_BACKOFF_BASE_US, CAS_BACKOFF_CAP_US, cas_backoff_dur, cas_backoff_wait};
pub use batch::{BatchChunk, ColumnChunk, SelVec};
pub use cancel::{GuardedError, guarded, guarded_wait};
pub use checksum::{Crc32, crc32};
pub use clock::{now_ms, now_us, update_wall_clock};
pub use credential::{AuthCredential, CredentialKind};
pub use crypto::{SHA256_LEN, Sha1, ct_eq, hmac_sha1, hmac_sha256, random_fill, sha1, sha256};
pub use datum::{
  Datum, MICRO_PER_DAY, OwnedDatum, SEC_PER_DAY, SqlInterval, write_date, write_hex_bytea,
  write_time, write_time_tz,
};
pub use diag::SqlDiag;
pub use engine::{EngineKind, KeyspaceLayout, KeyspaceSlot};
pub use error::{Error, Result};
pub use flight::{FlightLead, SingleFlight};
pub use flow::{AdaptiveWindow, FlowError, WindowCfg, precheck, with_budget};
pub use glob::glob_match;
pub use id::{
  ColId, DatabaseId, IndexId, Oid, PrivFlag, RoleId, RoleScope, SchemaId, ScopeId, StorageEpoch,
  TableId, TenantId,
};
pub use identity::{LeaseOwnerId, NodeId};
pub use json::{
  JsonbContainer, JsonbDoc, JsonbKind, JsonbRef, JsonbValRef, jsonb_build_array,
  jsonb_build_object, jsonb_from_datum, jsonb_insert, jsonb_set, jsonb_strip_nulls,
  write_datum_json,
};
pub use key::{KeyBound, KeyRange, strinc};
pub use lock::{LockStrength, LockWait};
pub use lru::BoundedLru;
pub use numeric::{CompactI128, CompactU128, MAX_SMALL_SCALE, SmallDecimal, SqlDecimal};
pub use scope::{KeyspaceId, KeyspaceUpperBound, RootScope};
pub use sql_type::SqlType;
pub use sqlstate::{
  SQLSTATE_ACTIVE_SQL_TXN, SQLSTATE_AMBIGUOUS_COLUMN, SQLSTATE_CARDINALITY_VIOLATION,
  SQLSTATE_CHECK_VIOLATION, SQLSTATE_DATA_EXCEPTION, SQLSTATE_DATATYPE_MISMATCH,
  SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_DUPLICATE_ALIAS,
  SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_DUPLICATE_TABLE, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_GROUPING_ERROR, SQLSTATE_IDLE_IN_TXN_TIMEOUT, SQLSTATE_IDLE_SESSION_TIMEOUT,
  SQLSTATE_IN_FAILED_TXN, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_COLUMN_REFERENCE, SQLSTATE_INVALID_DATETIME_FORMAT,
  SQLSTATE_INVALID_OBJECT_DEFINITION, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_INVALID_REGULAR_EXPRESSION, SQLSTATE_INVALID_TEXT_REPRESENTATION,
  SQLSTATE_INVALID_TRANSACTION_TERMINATION, SQLSTATE_IO_ERROR, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_NO_ACTIVE_SQL_TRANSACTION, SQLSTATE_NUMERIC_OUT_OF_RANGE, SQLSTATE_OBJECT_NOT_IN_PREREQ,
  SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED,
  SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_SYNTAX_ERROR, SQLSTATE_TRANSACTION_TIMEOUT,
  SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_DATABASE, SQLSTATE_UNDEFINED_FUNCTION,
  SQLSTATE_UNDEFINED_OBJECT, SQLSTATE_UNDEFINED_SCHEMA, SQLSTATE_UNDEFINED_TABLE,
  SQLSTATE_UNIQUE_VIOLATION, SQLSTATE_WRONG_OBJECT_TYPE,
};
pub use tier::{StorageTier, TierPolicy, TierWritePolicy};
pub use timeout::{
  EffectiveTimeout, TimeoutBudget, TimeoutCeiling, TimeoutCfg, TimeoutKind, resolve_conn_limit,
};
pub use usage::{FLAG_INTERNAL, UsageSlice};
pub use version::{TSO_LOGICAL_BIT, Tso, tso_physical_ms};
pub use wire::{WireReader, WireWriter};
