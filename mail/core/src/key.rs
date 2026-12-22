//! Order-preserving keys for the 13 mail system tables and object bodies.

use anydb_spi_tenant::sys_table_id;
use anydb_sys_table::global_entry_key;
use ordkey::KeyEncoder;

use crate::model::{ObjBlobRef, Placement};

/// Primary key of one mail domain row.
pub fn domain_pk(domain_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(domain_id).finish()
}

/// Unique local index value of a normalized domain name.
pub fn domain_name_index(domain_norm: &str) -> Vec<u8> {
  KeyEncoder::new().bytes(domain_norm.as_bytes()).finish()
}

/// Primary key of one domain check row.
pub fn domain_check_pk(domain_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(domain_id).finish()
}

/// Non-unique index value ordering checks by next check time.
pub fn domain_check_next_index(next_check_ms: u64) -> Vec<u8> {
  KeyEncoder::new().u64(next_check_ms).finish()
}

/// Primary key of one DKIM key slot.
pub fn dkim_pk(domain_id: u64, slot: u8) -> Vec<u8> {
  KeyEncoder::new().u64(domain_id).u8(slot).finish()
}

/// Primary key of one mail account.
pub fn account_pk(account_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(account_id).finish()
}

/// Unique index value of normalized local part inside one domain.
pub fn account_local_index(domain_id: u64, local_part_norm: &str) -> Vec<u8> {
  KeyEncoder::new()
    .u64(domain_id)
    .bytes(local_part_norm.as_bytes())
    .finish()
}

/// Non-unique index value linking a principal to its accounts.
pub fn account_principal_index(principal_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(principal_id).finish()
}

/// Primary key of one route rule.
pub fn route_rule_pk(domain_id: u64, priority: u32, rule_id: u64) -> Vec<u8> {
  KeyEncoder::new()
    .u64(domain_id)
    .u32(priority)
    .u64(rule_id)
    .finish()
}

/// Primary key of one mail message.
pub fn message_pk(account_id: u64, message_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(account_id).u64(message_id).finish()
}

/// Non-unique index value ordering account messages by descending receive time.
pub fn message_received_index(account_id: u64, received_ms: u64) -> Vec<u8> {
  KeyEncoder::new()
    .u64(account_id)
    .u64_desc(received_ms)
    .finish()
}

/// Non-unique index value ordering messages by folder and mailbox UID.
pub fn message_folder_index(account_id: u64, folder_id: u32, mailbox_uid: u64) -> Vec<u8> {
  KeyEncoder::new()
    .u64(account_id)
    .u32(folder_id)
    .u64(mailbox_uid)
    .finish()
}

/// Non-unique index value matching a hashed RFC Message-ID inside one domain.
pub fn message_rfc_index(domain_id: u64, rfc_message_id_hash: u64) -> Vec<u8> {
  KeyEncoder::new()
    .u64(domain_id)
    .u64(rfc_message_id_hash)
    .finish()
}

/// Primary key of one attachment row.
pub fn attachment_pk(account_id: u64, message_id: u64, part_idx: u16) -> Vec<u8> {
  KeyEncoder::new()
    .u64(account_id)
    .u64(message_id)
    .u16(part_idx)
    .finish()
}

/// Primary key of one outbox task.
pub fn outbox_pk(outbox_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(outbox_id).finish()
}

/// Non-unique scheduling index for outbox shard buckets.
pub fn outbox_dispatch_index(shard_bucket: u16, next_attempt_ms: u64) -> Vec<u8> {
  KeyEncoder::new()
    .u16(shard_bucket)
    .u64(next_attempt_ms)
    .finish()
}

/// Primary key of one host IP report.
pub fn host_ip_pk(host_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(host_id).finish()
}

/// Unique index value of a host name.
pub fn host_name_index(host_name: &str) -> Vec<u8> {
  KeyEncoder::new().bytes(host_name.as_bytes()).finish()
}

/// Primary key of one host health row.
pub fn host_health_pk(host_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(host_id).finish()
}

/// Primary key of one IP pool.
pub fn ip_pool_pk(pool_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(pool_id).finish()
}

/// Unique index value of a pool name.
pub fn pool_name_index(pool_name: &str) -> Vec<u8> {
  KeyEncoder::new().bytes(pool_name.as_bytes()).finish()
}

/// Primary key of one pool membership row.
pub fn pool_member_pk(pool_id: u64, host_id: u64, family_u8: u8, addr_key: &[u8]) -> Vec<u8> {
  KeyEncoder::new()
    .u64(pool_id)
    .u64(host_id)
    .u8(family_u8)
    .bytes(addr_key)
    .finish()
}

/// Primary key of one IPv6 lease.
pub fn v6_lease_pk(domain_id: u64, host_id: u64) -> Vec<u8> {
  KeyEncoder::new().u64(domain_id).u64(host_id).finish()
}

/// Unique index value of a leased IPv6 address.
pub fn v6_addr_index(ipv6_addr: &[u8; 16]) -> Vec<u8> {
  KeyEncoder::new().bytes(ipv6_addr).finish()
}

/// Global verified-domain CAS key.
pub fn domain_global_key(domain_norm: &str) -> Vec<u8> {
  global_entry_key(
    sys_table_id::MAIL_DOMAIN,
    domain_norm.to_ascii_lowercase().as_bytes(),
    &[],
  )
}

/// Global domain ownership value `(tenant_id, domain_id)`.
pub fn domain_global_value(tenant_id: u64, domain_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(16);
  out.extend_from_slice(&tenant_id.to_be_bytes());
  out.extend_from_slice(&domain_id.to_be_bytes());
  out
}

/// Deterministic raw `.eml` object key for one message.
pub fn raw_object_key(tenant_id: u64, account_id: u64, message_id: u64) -> String {
  format!("mail/{tenant_id}/{account_id}/{message_id}/raw.eml")
}

/// Deterministic attachment object key for one MIME part.
pub fn attachment_object_key(
  tenant_id: u64,
  account_id: u64,
  message_id: u64,
  part_idx: u16,
) -> String {
  format!("mail/{tenant_id}/{account_id}/{message_id}/part/{part_idx}")
}

/// Builds an object reference from deterministic key and payload metadata.
pub fn blob_ref(
  bucket_resource_id: u64,
  object_key: &str,
  data: &[u8],
  placement: Placement,
) -> ObjBlobRef {
  ObjBlobRef {
    bucket_resource_id,
    obj_key_hash: ihash::hash64(object_key.as_bytes()),
    size_byte: data.len() as u64,
    content_hash: ihash::hash256(data),
    placement,
  }
}
