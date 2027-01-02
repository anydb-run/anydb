//! Pure R03 control-plane row validators, outbox row encoding, and transaction helpers.

use anydb_spi_rel::{
  PutMode, RelErr, RelKey, RelResult, RelRow, RelTable, RelTxn, RowBuilder, RowBytes,
  static_row_aad_key,
};
use anydb_spi_type::{
  KeyspaceId, RowKeyAad, TenantId, normalize_fn_module_path, validate_fn_module_path,
};

use crate::{
  GrantRow, OutboxEntry, PRINCIPAL_KIND_MAX, PRINCIPAL_KIND_SYSTEM, PrincipalMemberRow,
  PrincipalRow, RESOURCE_STATE_ACTIVE, RESOURCE_STATE_PROVISIONING, RESOURCE_STATE_RETIRED,
  RESOURCE_STATE_RETIRING, ResourceRow, TriggerRuleRecord, WorkerSecretRow,
  tls_cert::normalize_tls_host,
};

/// Hard trigger hop depth ceiling aligned with `anydb_spi_tenant::HARD_MAX_DEPTH`.
pub const TRIGGER_HARD_MAX_DEPTH: u8 = 8;
const MAX_WORKER_NAME_LEN: usize = 255;
const MAX_WORKER_SECRET_KEY_LEN: usize = 128;
/// Capability bits assigned to built-in engine resource grants (`S3` read/write/delete/admin).
const GRANT_ENGINE_CAP_MASK: u64 = 0x0f;
/// Platform administration capability bits aligned with `anydb_spi_tenant` constants.
const GRANT_PLATFORM_CAP_MASK: u64 = (1u64 << 63) | (1u64 << 62);
/// Capability bits that no engine or platform role defines.
const GRANT_RESERVED_CAP_MASK: u64 = !(GRANT_ENGINE_CAP_MASK | GRANT_PLATFORM_CAP_MASK);
/// Platform cluster administrator capability bit value.
const GRANT_CLUSTER_ADMIN_BIT: u64 = 1u64 << 62;
/// Sentinel capability mask representing every capability bit.
const GRANT_ALL_CAP_MASK: u64 = u64::MAX;

/// Encoded `(kv_key, row_bytes)` pair for an outbox entry.
pub type OutboxKvRow = (Vec<u8>, Vec<u8>);

/// Validates a `db_user` (`PrincipalRow`) entry before a control-plane mutation.
pub fn validate_principal_row(row: &PrincipalRow, is_root_admin: bool) -> RelResult<()> {
  if row.tenant_id == 0 || row.principal_id == 0 {
    return Err(RelErr::TypeMismatch(Box::from(
      "zero tenant or principal id",
    )));
  }
  if row.name.trim().is_empty() {
    return Err(RelErr::TypeMismatch(Box::from(
      "principal name cannot be empty",
    )));
  }
  if row.kind > PRINCIPAL_KIND_MAX {
    return Err(RelErr::TypeMismatch(Box::from("invalid principal kind")));
  }
  if row.kind == PRINCIPAL_KIND_SYSTEM && !(is_root_admin && row.tenant_id == TenantId::ROOT.get())
  {
    return Err(RelErr::TypeMismatch(Box::from(
      "system principal requires root administrator scope",
    )));
  }
  Ok(())
}

/// Validates a `db_user_member` (`PrincipalMemberRow`) edge before a control-plane mutation.
pub fn validate_principal_member_row(row: &PrincipalMemberRow) -> RelResult<()> {
  if row.tenant_id == 0 || row.role_id == 0 || row.member_id == 0 {
    return Err(RelErr::TypeMismatch(Box::from(
      "zero id in principal_member",
    )));
  }
  if row.role_id == row.member_id {
    return Err(RelErr::AlreadyExists(Box::from(
      "principal_member role_id equals member_id",
    )));
  }
  Ok(())
}

/// Validates a `grant` (`GrantRow`) entry before a control-plane mutation.
pub fn validate_grant_row(row: &GrantRow, is_root_admin: bool) -> RelResult<()> {
  if row.tenant_id == 0
    || row.grant_id == 0
    || row.resource_id == Some(0)
    || row.grantor_id == Some(0)
    || row.principal_id == 0
  {
    return Err(RelErr::TypeMismatch(Box::from("zero id in grant")));
  }
  if row.cap_mask & GRANT_RESERVED_CAP_MASK != 0
    && !(is_root_admin && row.cap_mask == GRANT_ALL_CAP_MASK)
  {
    return Err(RelErr::TypeMismatch(Box::from(
      "grant cap_mask sets reserved capability bits",
    )));
  }
  if row.cap_mask != GRANT_ALL_CAP_MASK
    && row.cap_mask & GRANT_CLUSTER_ADMIN_BIT != 0
    && !(is_root_admin && row.tenant_id == TenantId::ROOT.get())
  {
    return Err(RelErr::TypeMismatch(Box::from(
      "cluster admin capability requires root administrator scope",
    )));
  }
  Ok(())
}

/// Validates a `resource` (`ResourceRow`) entry before a control-plane mutation.
pub fn validate_resource_row(row: &ResourceRow) -> RelResult<()> {
  if row.tenant_id == 0 || row.resource_id == 0 {
    return Err(RelErr::TypeMismatch(Box::from(
      "zero tenant or resource id",
    )));
  }
  if row.namespace.trim().is_empty() || row.name.trim().is_empty() {
    return Err(RelErr::TypeMismatch(Box::from(
      "resource namespace/name cannot be empty",
    )));
  }
  if !matches!(
    row.state,
    RESOURCE_STATE_ACTIVE
      | RESOURCE_STATE_RETIRING
      | RESOURCE_STATE_RETIRED
      | RESOURCE_STATE_PROVISIONING
  ) {
    return Err(RelErr::TypeMismatch(Box::from("invalid resource state")));
  }
  Ok(())
}

/// Validates a `trigger_rule` (`TriggerRuleRecord`) entry before a control-plane mutation.
pub fn validate_trigger_rule_row(row: &TriggerRuleRecord) -> RelResult<()> {
  if row.tenant_id == 0 || row.rule_id == 0 {
    return Err(RelErr::TypeMismatch(Box::from("zero tenant or rule id")));
  }
  let canonical_target = normalize_fn_module_path(&row.target_path)
    .map_err(|_| RelErr::TypeMismatch(Box::from("invalid trigger target_path")))?;
  if row.max_depth > TRIGGER_HARD_MAX_DEPTH {
    return Err(RelErr::TypeMismatch(Box::from(
      "trigger max_depth exceeds hard limit",
    )));
  }
  if row.timeout_ms == 0 {
    return Err(RelErr::TypeMismatch(Box::from(
      "trigger timeout_ms cannot be zero",
    )));
  }
  if row.max_attempts == 0 {
    return Err(RelErr::TypeMismatch(Box::from(
      "trigger max_attempts cannot be zero",
    )));
  }
  if row.tenant_id != TenantId::ROOT.get() {
    validate_non_root_target_path(row.tenant_id, &canonical_target)?;
    validate_non_root_source_prefix(row.tenant_id, &row.source_prefix)?;
  }
  Ok(())
}

fn validate_non_root_target_path(tenant_id: u64, target: &str) -> RelResult<()> {
  if target
    .bytes()
    .any(|b| matches!(b, b'*' | b'?' | b'#' | b':' | b'\0'))
  {
    return Err(RelErr::TypeMismatch(Box::from(
      "invalid wildcard or scope token in trigger target_path",
    )));
  }
  let mut segs = target.split('/');
  let first = segs.next().unwrap_or("");
  if first.starts_with('@') || first.eq_ignore_ascii_case("sys") {
    return Err(RelErr::TypeMismatch(Box::from(
      "non-root trigger target_path cannot reference system or cross-tenant route",
    )));
  }
  if matches!(target, "cert/scan" | "cert/push" | "cert/alert") {
    return Err(RelErr::TypeMismatch(Box::from(
      "non-root trigger target_path cannot invoke root cert handlers",
    )));
  }
  if matches!(first, "tenant" | "tenants" | "org" | "orgs")
    && let Some(second) = segs.next()
    && (second.starts_with('@')
      || second
        .strip_prefix('#')
        .unwrap_or(second)
        .parse::<u64>()
        .is_ok_and(|id| id != tenant_id))
  {
    return Err(RelErr::TypeMismatch(Box::from(
      "cross-tenant trigger target_path is forbidden",
    )));
  }
  Ok(())
}

fn validate_non_root_source_prefix(tenant_id: u64, source_prefix: &str) -> RelResult<()> {
  if source_prefix.is_empty() || source_prefix == "*" || source_prefix.starts_with("s3k/") {
    return Ok(());
  }
  if source_prefix
    .chars()
    .any(|ch| ch.is_whitespace() || ch.is_control() || matches!(ch, '\\' | '?'))
  {
    return Err(RelErr::TypeMismatch(Box::from(
      "invalid character in trigger source_prefix",
    )));
  }
  let (path_part, kind_part) = match source_prefix.split_once('#') {
    Some((path, kind)) => (path, Some(kind)),
    None => (source_prefix, None),
  };
  if path_part.is_empty() {
    return Err(RelErr::TypeMismatch(Box::from(
      "empty path in trigger source_prefix",
    )));
  }
  if let Some(kind) = kind_part
    && (kind.is_empty()
      || kind.contains('#')
      || kind.contains('/')
      || (kind != "*" && kind.contains('*')))
  {
    return Err(RelErr::TypeMismatch(Box::from(
      "invalid event kind filter in trigger source_prefix",
    )));
  }
  if path_part.split('/').any(|seg| matches!(seg, "." | "..")) {
    return Err(RelErr::TypeMismatch(Box::from(
      "path traversal segment in trigger source_prefix",
    )));
  }
  let mut segs = path_part.split('/');
  let first = segs.next().unwrap_or("");
  if first.starts_with('@') {
    return Err(RelErr::TypeMismatch(Box::from(
      "cross-tenant route prefix in trigger source_prefix",
    )));
  }
  if let Some(digits) = first.strip_prefix('#')
    && digits.parse::<u64>().ok() != Some(tenant_id)
  {
    return Err(RelErr::TypeMismatch(Box::from(
      "cross-tenant id prefix in trigger source_prefix",
    )));
  }
  if matches!(first, "tenant" | "tenants" | "org" | "orgs")
    && let Some(second) = segs.next()
    && (second.starts_with('@')
      || second == "*"
      || second
        .strip_prefix('#')
        .unwrap_or(second)
        .parse::<u64>()
        .is_ok_and(|id| id != tenant_id))
  {
    return Err(RelErr::TypeMismatch(Box::from(
      "cross-tenant source_prefix is forbidden",
    )));
  }
  if path_part == "sys/cert" {
    return Err(RelErr::TypeMismatch(Box::from(
      "sys/cert subscription requires a normalized domain",
    )));
  }
  if let Some(domain_part) = path_part.strip_prefix("sys/cert/") {
    if domain_part.contains('/') || normalize_tls_host(domain_part).as_deref() != Some(domain_part)
    {
      return Err(RelErr::TypeMismatch(Box::from(
        "invalid normalized domain in sys/cert trigger source_prefix",
      )));
    }
    if let Some(kind) = kind_part
      && !matches!(
        kind,
        "*" | "cert.issued" | "cert.renewed" | "cert.expiring" | "cert.failed"
      )
    {
      return Err(RelErr::TypeMismatch(Box::from(
        "invalid cert event kind in sys/cert trigger source_prefix",
      )));
    }
    return Ok(());
  }
  if let Some(prefix) = path_part.strip_suffix('*') {
    if prefix.contains('*') {
      return Err(RelErr::TypeMismatch(Box::from(
        "invalid wildcard placement in trigger source_prefix",
      )));
    }
  } else if path_part.contains('*') {
    return Err(RelErr::TypeMismatch(Box::from(
      "wildcard must trail trigger source_prefix",
    )));
  }
  Ok(())
}

fn is_valid_worker_name(raw: &str) -> bool {
  if raw.is_empty()
    || raw.len() > MAX_WORKER_NAME_LEN
    || raw.trim() != raw
    || raw.starts_with('/')
    || raw.ends_with('/')
  {
    return false;
  }
  validate_fn_module_path(raw).is_ok()
}

fn is_valid_worker_secret_key(raw: &str) -> bool {
  if raw.is_empty() || raw.len() > MAX_WORKER_SECRET_KEY_LEN {
    return false;
  }
  let mut bytes = raw.bytes();
  let Some(first) = bytes.next() else {
    return false;
  };
  if !(first.is_ascii_alphabetic() || first == b'_') {
    return false;
  }
  bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Validates a `worker_secret` (`WorkerSecretRow`) entry before a control-plane mutation.
pub fn validate_worker_secret_row(row: &WorkerSecretRow) -> RelResult<()> {
  if row.tenant_id == 0 {
    return Err(RelErr::TypeMismatch(Box::from(
      "zero tenant_id in worker_secret",
    )));
  }
  if !is_valid_worker_name(&row.worker_name) {
    return Err(RelErr::TypeMismatch(Box::from(
      "invalid worker_name in worker_secret",
    )));
  }
  if !is_valid_worker_secret_key(&row.secret_key) {
    return Err(RelErr::TypeMismatch(Box::from(
      "invalid secret_key in worker_secret",
    )));
  }
  if row.key_ver == 0 {
    return Err(RelErr::TypeMismatch(Box::from(
      "zero key_ver in worker_secret",
    )));
  }
  if row.ciphertext.is_empty() {
    return Err(RelErr::TypeMismatch(Box::from(
      "empty ciphertext in worker_secret",
    )));
  }
  Ok(())
}

/// Encodes one tenant-shard outbox row using `table`'s [`RelTable`] key layout and `row` codec.
pub fn encode_outbox_row_with<T: RelTable>(
  table: &T,
  origin: TenantId,
  entry: &OutboxEntry,
) -> RelResult<OutboxKvRow> {
  let mut key_parts = entry.key();
  key_parts.tenant_id = origin.get();
  let shard = key_parts.shard_key();
  let handle = key_parts.to_handle();
  let key = table.row_key(&shard, &handle)?.into_vec();
  let mut val = Vec::new();
  {
    let aad = RowKeyAad::new(KeyspaceId::default(), key.as_slice());
    let mut builder = RowBuilder::new_with_aad(&mut val, aad);
    entry.encode(&mut builder)?;
  }
  Ok((key, val))
}

/// Validates under explicit `is_root_admin` scope and strictly `CreateOnly`-inserts
/// a [`GrantRow`] inside an active `RelTxn`.
pub async fn insert_grant_scoped<T: RelTxn>(
  txn: &mut T,
  row: &GrantRow,
  is_root_admin: bool,
) -> RelResult<()> {
  validate_grant_row(row, is_root_admin)?;
  let key = row.key();
  let shard = key.shard_key();
  let handle = key.to_handle();
  let kv_key = static_row_aad_key(GrantRow::TABLE, shard.as_slice(), handle.as_slice())?;
  let mut encoded = Vec::new();
  let mut builder =
    RowBuilder::new_with_aad(&mut encoded, RowKeyAad::new(KeyspaceId::default(), &kv_key));
  row.encode(&mut builder)?;
  let bytes = RowBytes::new(handle.as_slice(), &encoded);
  txn
    .put(GrantRow::TABLE, &shard, bytes, PutMode::Insert)
    .await
}

/// Validates and strictly `CreateOnly`-inserts a [`GrantRow`] inside an active `RelTxn`.
///
/// Retained temporarily for external callers in `tenant/core` and `db/pg`;
/// new callers must use [`insert_grant_scoped`] with explicit `is_root_admin`.
pub async fn insert_grant<T: RelTxn>(txn: &mut T, row: &GrantRow) -> RelResult<()> {
  insert_grant_scoped(txn, row, true).await
}
