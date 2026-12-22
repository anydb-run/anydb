//! Unified sharded system record tables over `anydb_kv_spi`.
//!
//! Keys of one tenant share the `b's' || u64(TenantId)` prefix, so metadata,
//! identity, resource, grant and control-plane rows of one tenant co-locate in
//! a single virtual shard. Thin global reverse lookups live under the separate
//! `b'g'` hashed entry family. Values are versioned `icode` records without
//! `serde`, and every secondary index update is applied in the same KV
//! transaction as the primary row.

mod cdc;
mod cursor;
mod error;
mod key;
mod table;
mod value;

pub use cursor::SysCursor;
pub use error::{Error, Result};
pub use key::{
  GLOBAL_PREFIX, SYS_PREFIX, TenantKey, decode_tenant_key, global_entry_key,
  global_entry_prefix, tenant_index_key, tenant_index_prefix, tenant_main_prefix,
  tenant_row_key, tenant_shard_prefix, prefix_upper, decode_global_key,
};
pub use table::{
  IndexDef, PutReq, SysRecordTable, WritePolicy,
};
pub use value::{
  IndexEntry, StoredValue, ValueVer, decode_stored, encode_stored,
};
pub use cdc::{CdcInvalidation, cdc_tenant_of, project_cdc_batch, project_cdc_event};
