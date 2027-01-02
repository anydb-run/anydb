//! Zero-IO core identifiers, value views, and pure codec contracts for anydb.
//!
//! This crate sits at the bottom of the SPI dependency graph and forbids
//! `unsafe`, facade IO crates, and serialization frameworks.

#![forbid(unsafe_code)]

mod bit;
mod bitmask;
mod character;
mod codec;
mod config;
mod date_wire;
mod endpoint;
mod error;
mod frame_v1;
mod fts_wire;
mod id;
mod keyspace;
mod locality;
mod path;
mod reclaim;
mod row;
mod row_auth;
mod row_span;
mod sql_type;
mod value;

pub use anydb_hash::{FixedHash, Hash16, Hash32, HashError};
pub use bit::{BitRef, OwnedBit, bit_cmp, encode_bit_wire};
pub use character::CharacterWidth;
pub use codec::RowCodec;
pub use config::{
  DEFAULT_KEYSPACE, DEFAULT_PAGING_MAX, DEFAULT_PAGING_MIN, DEFAULT_USAGE_FLUSH_MS,
  DEFAULT_USAGE_HOURLY_RETENTION_DAY, DEFAULT_WORK_MEM, MAX_PGCRYPTO_MAX_BF_ROUND,
  MAX_PGCRYPTO_MAX_S2K_ITER, MAX_PGCRYPTO_MAX_SHA_ROUND, MIN_PGCRYPTO_MAX_BF_ROUND,
  MIN_PGCRYPTO_MAX_S2K_ITER, MIN_PGCRYPTO_MAX_SHA_ROUND, NodePluginCfg, PgCryptoCfg, RetryCfg,
  SharedEngineCfg, validate_shared_invariants,
};
pub use date_wire::{decode_date_wire, encode_date_wire};
pub use endpoint::{
  MAX_NODE_ENDPOINTS, NetClass, NodeEndpoint, NodeEndpointSet, PlaneMask, offset_peer_addr,
};
pub use error::{TypeErr, TypeResult};
pub use frame_v1::{
  ANYFRAME_V1_HDR_LEN, ANYFRAME_V1_INCOMPAT_CANONICAL_STRICT, ANYFRAME_V1_INCOMPAT_KNOWN_MASK,
  FrameV1Error, decode_anyframe_v1, encode_anyframe_v1,
};
pub use fts_wire::{OwnedTsQuery, OwnedTsVector, TsQueryRef, TsVectorRef};
pub use id::{
  ColId, CommitTs, CredentialId, DatabaseId, DeadlineMs, EngineId, EngineMask, Epoch, HlcTs,
  IndexId, JobId, NodeId, OrgId, PartitionId, PoolId, PrincipalId, ResourceId, SchemaId, SchemaVer,
  SetId, ShardId, TSO_LOGICAL_BIT, TSO_LOGICAL_MASK, TableId, TenantId, TopoVer, Tso,
  compose_tso_raw, compose_tso_u64, hlc_to_tso_u64, tso_physical_ms, tso_to_hlc_u64,
};
pub use keyspace::{
  COLOCATION_KEY_TAG, KeyspaceCodec, KeyspaceId, KeyspaceLayout, KeyspaceSlot, KeyspaceUpperBound,
  MAX_KEYSPACE_ID, colocation_shard_slice,
};
pub use locality::{
  DcId, Jurisdiction, LinkScope, Locality, LocationHint, RackId, ReadConsistency, RegionId,
};
pub use path::{cname_slug, normalize_fn_module_path, parse_cname_slug, validate_fn_module_path};
pub use reclaim::{CacheReclaimHook, ReclaimCache};
pub use row::{CellSlot, ColSchema, DecodedRow, KeyBuf, RowRef, RowScratch};
pub use row_auth::{
  ROW_CHECKSUM_HEADER, ROW_CHECKSUM_TRAILER_LEN, RowChecksumErr, RowKeyAad, row_frame_crc32,
  verify_row_checksum_trailer, write_row_checksum_trailer,
};
pub use row_span::{SpanPlan, SpanPlanErr, plan_spans, slice_spans};
pub use sql_type::SqlType;
pub use value::{
  ArrayRef, CompactI128, CompactU128, Datum, DecimalRef, InetAddr, JsonbRef, OwnedArray,
  OwnedDatum, OwnedDecimal, OwnedJsonb, SqlInterval, UuidBytes, timetz_cmp, timetz_utc,
};
