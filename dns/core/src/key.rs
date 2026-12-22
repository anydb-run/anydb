//! Order-preserving keys for authoritative DNS system tables.

use anydb_spi_tenant::sys_table_id;
use anydb_sys_table::global_entry_key;
use ordkey::KeyEncoder;

/// Primary key of one DNS zone.
pub fn zone_pk(zone_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(zone_id).finish()
}

/// Unique local index value of a normalized zone name.
pub fn zone_name_index(zone_norm: &str) -> Vec<u8> {
  KeyEncoder::new().bytes(zone_norm.as_bytes()).finish()
}

/// Primary key of one DNS record.
pub fn record_pk(zone_id: u64, owner_rev_norm: &[u8], rtype: u16, record_id: u64) -> Vec<u8> {
  let mut enc = KeyEncoder::new();
  enc = enc.u64(zone_id);
  let mut out = enc.finish();
  out.extend_from_slice(&(owner_rev_norm.len() as u16).to_be_bytes());
  out.extend_from_slice(owner_rev_norm);
  let mut tail = KeyEncoder::new();
  tail = tail.u16(rtype).u64(record_id);
  out.extend_from_slice(&tail.finish());
  out
}

/// Non-unique index value grouping records by owner and type.
pub fn record_owner_index(owner_rev_norm: &[u8], rtype: u16) -> Vec<u8> {
  let mut out = KeyEncoder::new().u16(rtype).bytes(owner_rev_norm).finish();
  out.shrink_to_fit();
  out
}

/// Primary key of one CNAME base domain row.
pub fn cname_base_pk(base_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(base_id).finish()
}

/// Unique local index value of a normalized base domain.
pub fn cname_base_name_index(base_domain_norm: &str) -> Vec<u8> {
  KeyEncoder::new()
    .bytes(base_domain_norm.as_bytes())
    .finish()
}

/// Global unique zone entry key.
pub fn zone_global_key(zone_norm: &str) -> Vec<u8> {
  global_entry_key(
    sys_table_id::DNS_ZONE,
    zone_norm.to_ascii_lowercase().as_bytes(),
    &[],
  )
}

/// Global unique CNAME base entry key.
pub fn cname_base_global_key(base_domain_norm: &str) -> Vec<u8> {
  global_entry_key(
    sys_table_id::MAIL_CNAME_BASE,
    base_domain_norm.to_ascii_lowercase().as_bytes(),
    &[],
  )
}

/// Encodes one `(tenant_id, id)` ownership value for global CAS entries.
pub fn global_owner_value(tenant_id: u64, row_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(16);
  out.extend_from_slice(&tenant_id.to_be_bytes());
  out.extend_from_slice(&row_id.to_be_bytes());
  out
}
