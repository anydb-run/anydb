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
mod diag;
mod engine;
mod error;
mod id;
mod identity;
mod json;
mod key;
mod lock;
mod numeric;
mod scope;
mod sql_type;
mod sqlstate;
mod tier;
mod timeout;
mod usage;
mod version;

pub use array::{
  ParsedArrayText, PgArray, PgArrayBuilder, PgArrayRef, fixed_elem_width, parse_array_text,
};
pub use batch::{BatchChunk, ColumnChunk, SelVec};
pub use checksum::crc32;
pub use clock::{now_mono_us, now_us, update_wall_clock};
pub use credential::{AuthCredential, CredentialKind};
pub use datum::{
  Datum, OwnedDatum, PG_EPOCH_UNIX_DAY, PgInterval, ROW_INLINE_LEN, RowSlice, civil_from_day,
  write_date, write_time, write_time_tz,
};
pub use diag::SqlDiag;
pub use engine::{
  DEFAULT_KEYSPACE_PREFIX, EngineKind, KeyspaceLayout, KeyspaceSlot, MAX_KEYSPACE_NAME_LEN,
  MAX_KEYSPACE_PREFIX_LEN,
};
pub use error::{Error, Result};
pub use id::{
  ColId, DatabaseId, IndexId, Oid, PrivFlag, RoleId, RoleScope, SchemaId, ScopeId, StorageEpoch,
  TableId, TenantId,
};
pub use identity::{LeaseOwnerId, NodeId};
pub use json::{
  JSONB_BIN_MAGIC, JsonbDoc, JsonbKind, JsonbRef, JsonbValRef, is_valid, jsonb_build_array,
  jsonb_build_object, jsonb_from_datum, jsonb_insert, jsonb_set, jsonb_strip_nulls,
  write_datum_json,
};
pub use key::{KeyBound, KeyRange, strinc};
pub use lock::{LockStrength, LockWait};
pub use numeric::{CompactI128, CompactU128, MAX_SMALL_SCALE, PgNumeric};
pub use scope::{KEYSPACE_PREFIX_LEN, KeyPrefix, KeyspaceId, MAX_KEYSPACE_ID, RootScope};
pub use sql_type::SqlType;
pub use sqlstate::*;
pub use tier::{StorageTier, TierPolicy, TierWritePolicy};
pub use timeout::{
  EffectiveTimeout, TimeoutBudget, TimeoutCeiling, TimeoutCfg, TimeoutKind, resolve_conn_limit,
};
pub use usage::UsageSlice;
pub use version::{TSO_LEN, TSO_LOGICAL_BITS, TSO_LOGICAL_MASK, Tso};
