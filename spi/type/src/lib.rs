//! Zero-IO core identifiers, value views, and pure codec contracts for anydb.
//!
//! This crate sits at the bottom of the SPI dependency graph and forbids
//! `unsafe`, facade IO crates, and serialization frameworks.

#![forbid(unsafe_code)]

mod bitmask;
mod codec;
mod endpoint;
mod error;
mod id;
mod keyspace;
mod locality;
mod path;
mod row;
mod sql_type;
mod value;

pub use codec::RowCodec;
pub use endpoint::{MAX_NODE_ENDPOINTS, NetClass, NodeEndpoint, NodeEndpointSet, PlaneMask};
pub use error::{TypeErr, TypeResult};
pub use id::{
  ColId, CommitTs, CredentialId, DatabaseId, DeadlineMs, EngineId, EngineMask, Epoch, IndexId,
  JobId, NodeId, OrgId, PartitionId, PoolId, PrincipalId, ResourceId, SchemaId, SchemaVer, SetId,
  ShardId, TableId, TenantId, TopoVer, Tso, UserOrgId,
};
pub use keyspace::{
  COLOCATION_KEY_TAG, KeyspaceCodec, KeyspaceId, KeyspaceLayout, KeyspaceSlot, KeyspaceUpperBound,
  MAX_KEYSPACE_ID, colocation_shard_slice,
};
pub use locality::{DcId, Jurisdiction, LinkScope, Locality, RackId, RegionId};
pub use path::{normalize_fn_module_path, validate_fn_module_path};
pub use row::{CellSlot, ColSchema, DecodedRow, KeyBuf, RowRef, RowScratch};
pub use sql_type::SqlType;
pub use value::{
  ArrayRef, CompactI128, CompactU128, Datum, DecimalRef, InetAddr, JsonbRef, OwnedArray,
  OwnedDatum, OwnedDecimal, OwnedJsonb, SqlInterval, UuidBytes, timetz_cmp,
};
