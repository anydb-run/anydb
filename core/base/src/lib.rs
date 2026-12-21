//! Shared primitives for anydb: identifiers, key ranges, numeric values,
//! zero-copy datum, read-only column view, bounded no-IO runtime helpers and the
//! error type crossing every layer.
//!
//! The crate performs no file or socket IO. The only runtime dependency is the
//! `hio` reactor, used for cooperative cancellation, single-flight wakeups and
//! idle reclaim; the workspace dependency stays `anydb_int`.

mod array;
mod ascii;
mod backoff;
mod cancel;
mod checksum;
mod clock;
mod cold;
mod column_view;
mod credential;
pub mod crypto;
mod datum;
mod datum_codec;
mod diag;
mod duration;
mod engine;
mod error;
mod flight;
mod flow;
mod glob;
mod hash;
mod id;
mod identity;
mod json;
mod key;
mod lock;
mod lru;
mod mem_tracker;
mod numeric;
mod pg_err_table;
mod pg_oid;
mod pg_type;
mod rate;
mod sched;
mod scope;
mod sql_type;
mod sqlstate;
mod tier;
mod timeout;
mod usage;
mod vector;
mod version;
mod weighted_sieve;
mod wire;

pub use array::{ParsedArrayText, SqlArray, SqlArrayBuilder, SqlArrayRef, parse_array_text};
pub use ascii::{parse_f64, parse_i64, parse_u64};
pub use backoff::{
  AbortableBackoff, BackoffState, CAS_BACKOFF_BASE_US, CAS_BACKOFF_CAP_US, ExpBackoff,
  cas_backoff_dur, cas_backoff_wait,
};
pub use cancel::{GuardedError, guarded, guarded_wait};
pub use checksum::{Crc32, crc32};
pub use clock::{now_ms, now_us, update_wall_clock};
pub use cold::{ColdStack, cold_pin, cold_stack};
pub use column_view::{ColumnView, VIEW_WORD_BIT};
pub use credential::{AuthCredential, CredentialKind};
pub use crypto::{
  MD5_LEN, Md5, SHA256_LEN, Sha1, ct_eq, hmac_sha1, hmac_sha256, hmac_sha256_parts, md5,
  random_fill, sha1, sha256,
};
pub use datum::{
  Datum, MICRO_PER_DAY, OwnedDatum, SEC_PER_DAY, SqlInterval, inet_cmp, timetz_cmp, write_date,
  write_hex_bytea, write_time, write_time_tz, write_timestamp,
};
pub use datum_codec::{decode_datum, encode_datum};
pub use diag::{PgDiag, SqlDiag};
pub use duration::parse_duration_ms;
pub use engine::{EngineKind, KeyspaceLayout, KeyspaceSlot};
pub use error::{Error, Result};
pub use flight::{FlightLead, SingleFlight};
pub use flow::{AdaptiveWindow, FlowError, WindowCfg, precheck, with_budget};
pub use glob::{CidrNet, HostMatcher, glob_match, host_match, sql_like_match_ascii_ci};
pub use hash::{
  SPLITMIX_GAMMA, SPLITMIX_MIX1, SPLITMIX_MIX2, biject64, splitmix64, unbiject64, xxh3_64,
};
pub use id::{
  ColId, DatabaseId, HandleKind, IndexId, Oid, OrgId, OrgScope, PHYS_EXTENT_BAND_END,
  PHYS_EXTENT_SIZE_LI, PhysExtent, PrivFlag, RoleId, RoleScope, SchemaId, StorageEpoch, TableId,
  UserId, UserOrgId, is_valid_phys_extent_range, phys_extent_step_for,
};
pub use identity::{LeaseOwnerId, NodeId};
pub use json::{
  JsonbContainer, JsonbDoc, JsonbKind, JsonbRef, JsonbValRef, jsonb_build_array,
  jsonb_build_object, jsonb_from_datum, jsonb_insert, jsonb_set, jsonb_strip_nulls,
  write_datum_json,
};
pub use key::{
  KeyBound, KeyRange, PrefixRange, next_key, prefix_end_or_empty, strinc, strinc_in_place,
};
pub use lock::{LockStrength, LockWait};
pub use lru::BoundedLru;
pub use mem_tracker::{
  MEM_SPILL_PCT, MEM_THROTTLE_PCT, MemLevel, MemPressure, MemReject, MemReservation, MemTracker,
  core_mem_tracker, core_mem_tracker_or_init, next_mem_query_id, set_core_mem_tracker,
};
pub use numeric::{
  CompactI128, CompactU128, MAX_SMALL_SCALE, SmallDecimal, SqlDecimal, apply_numeric_scale,
};
pub use pg_err_table::{PG_ERR_TABLE, PgErrorDef, Severity, lookup_condition};
pub use pg_oid::OidMap;
pub use pg_type::{PgTypeMeta, extension_array_element, extension_type};
pub use rate::WindowRateLimiter;
pub use sched::{DirtyDebouncer, DirtySignal, TicklessHandle, TicklessScheduler};
pub use scope::{
  KeyspaceId, KeyspaceUpperBound, RootScope, SYS_VALKEY_DOMAIN_PREFIX, VALKEY_ADMIN_ORG_GEN,
  VALKEY_DB_HEAD_LEN, VALKEY_DEFAULT_ORG_GEN, VALKEY_GEN_PREFIX_LEN, VALKEY_META_END_TAG,
  VALKEY_META_PREFIX_LEN, VALKEY_META_TAG, VALKEY_ORG_PREFIX_LEN, VALKEY_PREFIX,
  VALKEY_SEARCH_META_TAG, VALKEY_SPACE_ADMIN, VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION,
  VALKEY_SUB_PREFIX_LEN, VALKEY_VERSION_END_TAG, VALKEY_VERSION_START_LEN, VALKEY_VERSION_TAG,
  ValkeyDbHead, ValkeyDestroyScope, ValkeyDomain, ValkeyKeyKind, is_valkey_db_bounds,
  is_valkey_gen_range, is_valkey_org_bounds, is_valkey_version_bounds, parse_valkey_data_key,
  parse_valkey_db_head, parse_valkey_destroy_scope, validate_valkey_destroy_range,
  valkey_db_bounds, valkey_db_end, valkey_db_head, valkey_gen_end, valkey_gen_prefix,
  valkey_gen_range, valkey_key_domain, valkey_meta_end, valkey_meta_key, valkey_meta_prefix,
  valkey_org_bounds, valkey_org_end, valkey_org_prefix, valkey_sub_end, valkey_sub_key,
  valkey_sub_prefix, valkey_version_bounds, valkey_version_end, valkey_version_start,
};
pub use sql_type::SqlType;
pub use sqlstate::{
  SQLSTATE_ACTIVE_SQL_TXN, SQLSTATE_AMBIGUOUS_COLUMN, SQLSTATE_CARDINALITY_VIOLATION,
  SQLSTATE_CHECK_VIOLATION, SQLSTATE_DATA_CORRUPTED, SQLSTATE_DATA_EXCEPTION,
  SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_DIVISION_BY_ZERO,
  SQLSTATE_DUPLICATE_ALIAS, SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_DUPLICATE_TABLE,
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_GROUPING_ERROR, SQLSTATE_IDLE_IN_TXN_TIMEOUT,
  SQLSTATE_IDLE_SESSION_TIMEOUT, SQLSTATE_IN_FAILED_TXN, SQLSTATE_INSUFFICIENT_PRIVILEGE,
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_COLUMN_REFERENCE, SQLSTATE_INVALID_DATETIME_FORMAT,
  SQLSTATE_INVALID_OBJECT_DEFINITION, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_INVALID_REGULAR_EXPRESSION, SQLSTATE_INVALID_TEXT_REPRESENTATION,
  SQLSTATE_INVALID_TRANSACTION_TERMINATION, SQLSTATE_IO_ERROR, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_NO_ACTIVE_SQL_TRANSACTION, SQLSTATE_NUMERIC_OUT_OF_RANGE, SQLSTATE_OBJECT_NOT_IN_PREREQ,
  SQLSTATE_OUT_OF_MEMORY, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_PROTOCOL_VIOLATION,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_STATEMENT_TOO_COMPLEX,
  SQLSTATE_SYNTAX_ERROR, SQLSTATE_TRANSACTION_TIMEOUT, SQLSTATE_UNDEFINED_COLUMN,
  SQLSTATE_UNDEFINED_DATABASE, SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_OBJECT,
  SQLSTATE_UNDEFINED_SCHEMA, SQLSTATE_UNDEFINED_TABLE, SQLSTATE_UNIQUE_VIOLATION,
  SQLSTATE_WRONG_OBJECT_TYPE,
};
pub use tier::{StorageTier, TierPolicy, TierWritePolicy};
pub use timeout::{
  EffectiveTimeout, TimeoutBudget, TimeoutCeiling, TimeoutCfg, TimeoutKind, resolve_conn_limit,
};
pub use usage::{
  MetaUsageDelta, MetaUsageSink, RawUsageDelta, record_meta_usage_delta, set_meta_usage_sink,
};
pub use vector::{VectorBracket, parse_vector_text};
pub use version::{TSO_LOGICAL_BIT, Tso, tso_physical_ms};
pub use weighted_sieve::WeightedSieve;
pub use wire::{
  ENVELOPE_HEADER_LEN, EnvelopeReader, EnvelopeWriter, TLV_CRITICAL, TLV_HEADER_LEN, TLV_TAG_MASK,
  Tlv, WireReader, WireWriter, tlv_critical, tlv_id, tlv_is_critical,
};
