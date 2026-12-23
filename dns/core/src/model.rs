//! Static `rel` table definitions for authoritative DNS (`dns_zone`, `dns_record`, `dns_alloc`).

use anydb_spi_rel::{StaticTable, TableSchema};
use rel_derive::RelTable;

/// Tenant-owned authoritative zone.
pub const ZONE_TENANT: u8 = 0;
/// Platform-owned system zone writable only by root tenant.
pub const ZONE_SYSTEM: u8 = 1;

/// `dns_zone` static table row (id 16).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 16,
  name = "dns_zone",
  shard_by = "tenant_id",
  pk = "zone_id",
  cdc = "row",
  write_policy = "controlled_direct"
)]
#[rel_index(
  id = 1,
  name = "idx_dns_zone_tenant_name",
  cols = ["tenant_id", "zone_norm"],
  unique = true
)]
pub struct ZoneRecord {
  /// Zone identifier.
  pub zone_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized lowercase zone name.
  pub zone_norm: String,
  /// Zone kind constant.
  pub zone_kind: u8,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Update timestamp.
  pub updated_ms: u64,
}

/// Static schema constant for `dns_zone` (id 16).
pub const DNS_ZONE_SCHEMA: TableSchema = ZoneRecord::SCHEMA;

/// `dns_record` static table row (id 17).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 17,
  name = "dns_record",
  shard_by = "tenant_id",
  pk = "record_id",
  cdc = "row",
  write_policy = "controlled_direct"
)]
#[rel_index(
  id = 1,
  name = "idx_dns_record_owner_rtype",
  cols = ["tenant_id", "zone_id", "owner_norm", "rtype"]
)]
#[rel_index(
  id = 2,
  name = "idx_dns_record_owner",
  cols = ["tenant_id", "zone_id", "owner_norm"]
)]
#[rel_index(
  id = 3,
  name = "idx_dns_record_zone",
  cols = ["tenant_id", "zone_id"]
)]
pub struct RecordRecord {
  /// Record identifier.
  pub record_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Owning zone identifier.
  pub zone_id: u64,
  /// Normalized lowercase owner name.
  pub owner_norm: String,
  /// Numeric DNS record type.
  pub rtype: u16,
  /// Record time to live in seconds.
  pub ttl: u32,
  /// RFC 1035 wire-format RDATA bytes.
  pub rdata_wire: Vec<u8>,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Update timestamp.
  pub updated_ms: u64,
}

/// Static schema constant for `dns_record` (id 17).
pub const DNS_RECORD_SCHEMA: TableSchema = RecordRecord::SCHEMA;

/// `dns_alloc` static table row (id 248).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 248,
  name = "dns_alloc",
  pk = "category",
  cdc = "none",
  write_policy = "read_only"
)]
pub struct DnsAllocRow {
  /// Allocator category name.
  pub category: String,
  /// Next sequence identifier.
  pub next_id: u64,
}

/// Static schema constant for `dns_alloc` (id 248).
pub const DNS_ALLOC_SCHEMA: TableSchema = DnsAllocRow::SCHEMA;

/// All static `rel` schemas owned by `anydb-dns`.
pub const DNS_SCHEMA_LI: &[TableSchema] = &[
  ZoneRecord::SCHEMA,
  RecordRecord::SCHEMA,
  DnsAllocRow::SCHEMA,
];
