//! Zero-copy headers and bounds-checked codecs for Valkey HA metadata keys and payloads.

use core::{mem::size_of, str::from_utf8};

use anydb_base::{AuthCredential, EngineKind, RoleId, TenantId, WireReader, WireWriter};
use anydb_tenant::AclRecord;
use anydb_valkey_store::{
  SHA1_LEN, SYS_VALKEY_FUNC_END, SYS_VALKEY_SCRIPT_END, func_key, func_prefix, script_key,
};
use hipstr::LocalHipStr;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::big_endian::{U32, U64},
};

use crate::{
  acl::AclPolicy,
  auth::AclUserRecord,
  error::{Error, Result},
};

/// Number of high bits carrying the owning node in every wire `CLIENT ID`.
///
/// The full 32-bit random `cluster_node_id` is preserved, so a cross-node
/// `CLIENT KILL` never aliases a peer that differs only in its high bits.
pub const CLIENT_NODE_BIT: u32 = 32;
/// Number of middle bits carrying the owning worker core.
pub const CLIENT_CORE_BIT: u32 = 8;
/// Shift of the node field inside one wire `CLIENT ID`.
pub const CLIENT_NODE_SHIFT: u32 = 63 - CLIENT_NODE_BIT;
/// Shift of the core field inside one wire `CLIENT ID`.
pub const CLIENT_CORE_SHIFT: u32 = CLIENT_NODE_SHIFT - CLIENT_CORE_BIT;
/// Mask of the per-core sequence inside one wire `CLIENT ID`.
pub const CLIENT_SEQ_MASK: u64 = (1_u64 << CLIENT_CORE_SHIFT) - 1;
/// Mask of the node field inside one wire `CLIENT ID`.
pub const CLIENT_NODE_MASK: u64 = ((1_u64 << CLIENT_NODE_BIT) - 1) << CLIENT_NODE_SHIFT;
/// Mask of the core field inside one wire `CLIENT ID`.
pub const CLIENT_CORE_MASK: u64 = ((1_u64 << CLIENT_CORE_BIT) - 1) << CLIENT_CORE_SHIFT;
/// Tenant plus client tail appended to a catalog cancel-signal prefix.
pub const CANCEL_TAIL_LEN: usize = 16;

const ACL_ENC_VERSION: u8 = 1;
const FLAG_ENABLED: u8 = 1 << 0;
const FLAG_PASS_RESET: u8 = 1 << 1;
const FLAG_KNOWN_MASK: u8 = FLAG_ENABLED | FLAG_PASS_RESET;

const CRED_NONE: u8 = 0;
const CRED_AUTH_NONE: u8 = 1;
const CRED_SHA256: u8 = 2;
const SHA256_LEN: usize = 32;

/// Fixed big-endian metadata epoch value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct EpochVal {
  epoch: U64,
}

/// Fixed binary header of an encoded runtime ACL user payload.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct AclUserHead {
  version: u8,
  flag_bits: u8,
  cred_tag: u8,
}

/// Fixed binary header preceding one ACL rule pattern inside a payload.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct AclRuleHead {
  flag: U64,
  pat_len: U32,
}

const EPOCH_VAL_LEN: usize = size_of::<EpochVal>();
const ACL_USER_HEAD_LEN: usize = size_of::<AclUserHead>();
const ACL_RULE_HEAD_LEN: usize = size_of::<AclRuleHead>();

const _: () = assert!(EPOCH_VAL_LEN == 8);
const _: () = assert!(ACL_USER_HEAD_LEN == 3);
const _: () = assert!(ACL_RULE_HEAD_LEN == 12);

/// Half-open CDC range covering every tenant database map row.
#[must_use]
pub fn db_map_cdc_range() -> (Vec<u8>, Vec<u8>) {
  (
    anydb_valkey_store::SYS_VALKEY_DB_MAP.to_vec(),
    anydb_valkey_store::SYS_VALKEY_DB_MAP_END.to_vec(),
  )
}

/// Builds the half-open scan bounds of one tenant sparse database map.
#[must_use]
pub fn db_map_range(tenant_id: TenantId) -> (Vec<u8>, Vec<u8>) {
  let mut start = anydb_valkey_store::SYS_VALKEY_DB_MAP.to_vec();
  start.extend_from_slice(&tenant_id.get().to_be_bytes());
  let end = match tenant_id.get().checked_add(1) {
    Some(next_tid) => {
      let mut end = anydb_valkey_store::SYS_VALKEY_DB_MAP.to_vec();
      end.extend_from_slice(&next_tid.to_be_bytes());
      end
    }
    None => anydb_valkey_store::SYS_VALKEY_DB_MAP_END.to_vec(),
  };
  (start, end)
}

/// Logical database identifier carried by one sparse database map key.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when the key is not exactly one fixed row.
pub fn db_map_logical_id(key: &[u8]) -> Result<u64> {
  anydb_valkey_store::parse_db_map_key(key)
    .map(|(_, db_id)| db_id)
    .ok_or(Error::Protocol("corrupt valkey db map key"))
}

/// Builds the epoch row of one tenant Lua function registry.
#[must_use]
pub fn func_epoch_key(tenant_id: TenantId) -> Vec<u8> {
  func_key(tenant_id, b"")
}

/// Builds one tenant Lua function library key.
#[must_use]
pub fn func_entry_key(tenant_id: TenantId, lib_name: &[u8]) -> Vec<u8> {
  func_key(tenant_id, lib_name)
}

/// Builds the half-open scan bounds of one tenant function registry.
#[must_use]
pub fn func_range(tenant_id: TenantId) -> (Vec<u8>, Vec<u8>) {
  let start = func_prefix(tenant_id);
  let end = match tenant_id.get().checked_add(1) {
    Some(next_tid) => func_prefix(TenantId::new(next_tid)),
    None => SYS_VALKEY_FUNC_END.to_vec(),
  };
  (start, end)
}

/// Decoded `(tenant, is_shard, channel)` parts of one pub/sub registry key.
pub type PubSubKeyView = (TenantId, bool, Vec<u8>);

/// Validates and strips the tenant header from one function library key.
///
/// # Errors
///
/// Returns [`Error::Protocol`] for a foreign key or the reserved epoch row.
pub fn func_entry_name(tenant_id: TenantId, key: &[u8]) -> Result<&[u8]> {
  let prefix = func_prefix(tenant_id);
  let name = key
    .strip_prefix(prefix.as_slice())
    .ok_or(Error::Protocol("foreign valkey function key"))?;
  if name.is_empty() {
    return Err(Error::Protocol("reserved valkey function epoch key"));
  }
  Ok(name)
}

/// Builds the epoch row of one tenant script cache.
///
/// The key is exactly `SYS_VALKEY_SCRIPT || tenant_id` (eight bytes after the
/// prefix), so it is structurally distinct from the 36-byte
/// `(tenant, sha1, epoch)` entry rows. The flush range still covers both, but
/// [`crate::meta_kv`] skips this row when deleting the prefix.
#[must_use]
pub fn script_epoch_key(tenant_id: TenantId) -> Vec<u8> {
  let mut out = Vec::with_capacity(anydb_valkey_store::SYS_VALKEY_SCRIPT.len() + 8);
  out.extend_from_slice(anydb_valkey_store::SYS_VALKEY_SCRIPT);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Builds one script cache row under the current flush epoch.
#[must_use]
pub fn script_entry_key(tenant_id: TenantId, sha1: &[u8; SHA1_LEN], epoch: u64) -> Vec<u8> {
  script_key(tenant_id, sha1, epoch)
}

/// Builds the half-open scan bounds of one tenant script cache.
#[must_use]
pub fn script_range(tenant_id: TenantId) -> (Vec<u8>, Vec<u8>) {
  let start = script_epoch_key(tenant_id);
  let end = match tenant_id.get().checked_add(1) {
    Some(next_tid) => script_epoch_key(TenantId::new(next_tid)),
    None => SYS_VALKEY_SCRIPT_END.to_vec(),
  };
  (start, end)
}

/// Decodes the `(tenant, is_shard, channel)` head of one pub/sub row key.
///
/// # Errors
///
/// Returns [`Error::Protocol`] for a truncated or foreign registry row.
pub fn pubsub_row_parts(key: &[u8]) -> Result<PubSubKeyView> {
  anydb_valkey_store::parse_pubsub_key(key)
    .map(|(tenant_id, is_shard, channel, _)| (tenant_id, is_shard, channel.to_vec()))
    .ok_or(Error::Protocol("corrupt valkey pubsub key"))
}

/// Fixed origin head of one published message value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct PubSubValueHead {
  origin_node: U64,
  origin_core: U64,
}

const PUBSUB_VALUE_HEAD_LEN: usize = size_of::<PubSubValueHead>();
const _: () = assert!(PUBSUB_VALUE_HEAD_LEN == 16);

/// Fixed `(tenant, client)` tail of one catalog cancel-signal row key.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct CancelSignalTail {
  tenant_id: U64,
  client_id: U64,
}

const CANCEL_SIGNAL_TAIL_LEN: usize = size_of::<CancelSignalTail>();
const _: () = assert!(CANCEL_SIGNAL_TAIL_LEN == CANCEL_TAIL_LEN);

/// Encodes the origin node, origin core and payload of one published message.
#[must_use]
pub fn encode_pubsub_value(origin_node_id: u64, origin_core_id: u64, payload: &[u8]) -> Vec<u8> {
  let head = PubSubValueHead {
    origin_node: U64::new(origin_node_id),
    origin_core: U64::new(origin_core_id),
  };
  let mut out = Vec::with_capacity(PUBSUB_VALUE_HEAD_LEN + payload.len());
  out.extend_from_slice(head.as_bytes());
  out.extend_from_slice(payload);
  out
}

/// Decoded `(origin node, origin core, payload)` of one published message.
pub type PubSubValueView<'a> = (u64, u64, &'a [u8]);

/// Decodes one published message value.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when the fixed origin head is truncated.
pub fn decode_pubsub_value(raw: &[u8]) -> Result<PubSubValueView<'_>> {
  let (head, payload) = PubSubValueHead::ref_from_prefix(raw)
    .map_err(|_| Error::Protocol("truncated valkey pubsub value"))?;
  Ok((head.origin_node.get(), head.origin_core.get(), payload))
}

/// Builds the key of one cross-node client cancel signal addressed to a node.
///
/// The catalog table prefix already binds the target node, and the fixed tail
/// binds the target tenant and wire client identifier, so a consumer never acts
/// on a foreign tenant's session.
#[must_use]
pub fn cancel_signal_row_key(target_node_id: u64, tenant_id: TenantId, client_id: u64) -> Vec<u8> {
  let tail = CancelSignalTail {
    tenant_id: U64::new(tenant_id.get()),
    client_id: U64::new(client_id),
  };
  let mut out = anydb_catalog::cancel_signal_prefix(target_node_id);
  out.extend_from_slice(tail.as_bytes());
  out
}

/// Decodes the `(tenant, client)` tail of one cancel-signal row key.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when the key does not belong to the local node
/// prefix or its fixed tail is truncated.
pub fn decode_cancel_signal_tail(local_node_id: u64, key: &[u8]) -> Result<(TenantId, u64)> {
  let prefix = anydb_catalog::cancel_signal_prefix(local_node_id);
  let tail = key
    .strip_prefix(prefix.as_slice())
    .ok_or(Error::Protocol("foreign valkey cancel signal"))?;
  let tail = CancelSignalTail::ref_from_bytes(tail)
    .map_err(|_| Error::Protocol("corrupt valkey cancel signal"))?;
  Ok((TenantId::new(tail.tenant_id.get()), tail.client_id.get()))
}

/// Node identifier encoded in the high bits of one wire `CLIENT ID`.
#[inline]
#[must_use]
pub const fn client_node_id(client_id: u64) -> u64 {
  (client_id & CLIENT_NODE_MASK) >> CLIENT_NODE_SHIFT
}

/// Worker core encoded in the middle bits of one wire `CLIENT ID`.
#[inline]
#[must_use]
pub const fn client_core_id(client_id: u64) -> u32 {
  ((client_id & CLIENT_CORE_MASK) >> CLIENT_CORE_SHIFT) as u32
}

/// Builds one 63-bit wire `CLIENT ID` from its node, core and sequence fields.
///
/// The layout is 32 node bits, 8 core bits and 23 sequence bits. Bit 63 stays
/// clear, so the value always survives a signed wire conversion without
/// clamping; a single core can issue more than eight million identifiers
/// before its sequence wraps, and the full random node id is never truncated.
#[inline]
#[must_use]
pub const fn make_client_id(node_id: u64, core_id: u32, seq: u64) -> u64 {
  let node_part = (node_id << CLIENT_NODE_SHIFT) & CLIENT_NODE_MASK;
  let core_part = ((core_id as u64) << CLIENT_CORE_SHIFT) & CLIENT_CORE_MASK;
  let client_id = node_part | core_part | (seq & CLIENT_SEQ_MASK);
  if client_id == 0 { 1 } else { client_id }
}

/// Extracts the logical user key appended to one physical metadata key.
///
/// The exported physical key parser decodes the fixed `v{tid}{did}M{hash8}`
/// head, so this never repeats its byte offsets.
#[must_use]
pub fn cdc_logical_key(key: &[u8]) -> Option<&[u8]> {
  anydb_valkey_store::parse_meta_key(key).map(|view| view.key)
}

/// Extracts the `(tenant, physical database)` scope of one physical user key.
#[must_use]
pub fn user_key_scope(key: &[u8]) -> Option<(TenantId, u64)> {
  anydb_valkey_store::parse_user_key_scope(key).map(|(tenant, phys)| (tenant, phys.id()))
}

/// Encodes a metadata epoch counter in canonical big-endian layout.
#[must_use]
pub fn encode_epoch(epoch: u64) -> [u8; EPOCH_VAL_LEN] {
  let val = EpochVal {
    epoch: U64::new(epoch),
  };
  let mut out = [0_u8; EPOCH_VAL_LEN];
  out.copy_from_slice(val.as_bytes());
  out
}

/// Decodes a persisted metadata epoch (`0` only when the key is absent).
///
/// # Errors
///
/// Returns [`Error::Protocol`] when an existing value has a length other than 8 bytes.
pub fn decode_epoch(raw: Option<&[u8]>) -> Result<u64> {
  let Some(slice) = raw else {
    return Ok(0);
  };
  let val = EpochVal::ref_from_bytes(slice)
    .map_err(|_| Error::Protocol("corrupt valkey metadata epoch"))?;
  Ok(val.epoch.get())
}

/// Encodes one [`AclUserRecord`] into a compact bounds-checked binary payload.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when the credential variant is unsupported or rule lengths overflow `u32`.
pub fn encode_acl_user(tenant_id: TenantId, record: &AclUserRecord) -> Result<Vec<u8>> {
  let rule_cred = record.credential.as_ref().unwrap_or(&AuthCredential::None);
  let rule_li = record
    .policy
    .record_li(tenant_id, RoleId::new(1), rule_cred);
  let cred_tag = match &record.credential {
    None => CRED_NONE,
    Some(AuthCredential::None) => CRED_AUTH_NONE,
    Some(AuthCredential::ValkeySha256(_)) => CRED_SHA256,
    Some(_) => return Err(Error::Protocol("unsupported valkey ACL credential")),
  };
  let rule_cnt =
    u32::try_from(rule_li.len()).map_err(|_| Error::Protocol("valkey ACL rule count overflow"))?;
  let mut flag_bits = 0_u8;
  if record.enabled {
    flag_bits |= FLAG_ENABLED;
  }
  if record.pass_reset {
    flag_bits |= FLAG_PASS_RESET;
  }
  let head = AclUserHead {
    version: ACL_ENC_VERSION,
    flag_bits,
    cred_tag,
  };
  let mut writer = WireWriter::with_capacity(64 + rule_li.len() * 16);
  writer.buf.extend_from_slice(head.as_bytes());
  if let Some(AuthCredential::ValkeySha256(digest)) = &record.credential {
    writer.buf.extend_from_slice(digest);
  }
  writer.u32(rule_cnt);
  for rule in rule_li {
    let pat = rule.pattern.as_bytes();
    let pat_len =
      u32::try_from(pat.len()).map_err(|_| Error::Protocol("valkey ACL pattern too long"))?;
    let rule_head = AclRuleHead {
      flag: U64::new(rule.flag),
      pat_len: U32::new(pat_len),
    };
    writer.buf.extend_from_slice(rule_head.as_bytes());
    writer.buf.extend_from_slice(pat);
  }
  Ok(writer.buf)
}

/// Decodes one [`AclUserRecord`] stored under `SYS_TENANT_ACL_DOC`.
///
/// # Errors
///
/// Returns [`Error::Protocol`] on truncated buffers, unknown versions/tags,
/// invalid UTF-8/clauses, or trailing unparsed bytes.
pub fn decode_acl_user(
  tenant_id: TenantId,
  tenant_name: &str,
  name: &str,
  raw: &[u8],
) -> Result<AclUserRecord> {
  let (head, rest) = AclUserHead::ref_from_prefix(raw)
    .map_err(|_| Error::Protocol("corrupt valkey ACL user header"))?;
  if head.version != ACL_ENC_VERSION || (head.flag_bits & !FLAG_KNOWN_MASK) != 0 {
    return Err(Error::Protocol("unsupported valkey ACL user header"));
  }
  let mut reader = WireReader::new(rest);
  let credential = match head.cred_tag {
    CRED_NONE => None,
    CRED_AUTH_NONE => Some(AuthCredential::None),
    CRED_SHA256 => {
      let digest_slice = reader
        .take(SHA256_LEN)
        .map_err(|_| Error::Protocol("truncated valkey ACL sha256 digest"))?;
      let mut digest = [0_u8; SHA256_LEN];
      digest.copy_from_slice(digest_slice);
      Some(AuthCredential::ValkeySha256(digest))
    }
    _ => return Err(Error::Protocol("unknown valkey ACL credential tag")),
  };
  let cnt_u32 = reader
    .u32()
    .map_err(|_| Error::Protocol("truncated valkey ACL rule count"))?;
  let cnt = usize::try_from(cnt_u32).map_err(|_| Error::Protocol("valkey ACL count overflow"))?;
  if cnt > reader.remaining() / ACL_RULE_HEAD_LEN {
    return Err(Error::Protocol("corrupt valkey ACL rule count"));
  }
  let mut rule_li = Vec::with_capacity(cnt.min(256));
  let rule_cred = credential.as_ref().unwrap_or(&AuthCredential::None);
  for _ in 0..cnt {
    let head_slice = reader
      .take(ACL_RULE_HEAD_LEN)
      .map_err(|_| Error::Protocol("truncated valkey ACL rule header"))?;
    let rule_head = AclRuleHead::ref_from_bytes(head_slice)
      .map_err(|_| Error::Protocol("corrupt valkey ACL rule header"))?;
    let pat_len = usize::try_from(rule_head.pat_len.get())
      .map_err(|_| Error::Protocol("valkey ACL pattern length overflow"))?;
    let pat_slice = reader
      .take(pat_len)
      .map_err(|_| Error::Protocol("truncated valkey ACL rule pattern"))?;
    let pattern = from_utf8(pat_slice)
      .map_err(|_| Error::Protocol("invalid utf8 in valkey ACL pattern"))?
      .to_owned();
    rule_li.push(AclRecord {
      tenant_id,
      engine: EngineKind::Valkey,
      role_id: RoleId::new(1),
      pattern: LocalHipStr::from(pattern),
      flag: rule_head.flag.get(),
      credential: rule_cred.clone(),
    });
  }
  if !reader.is_empty() {
    return Err(Error::Protocol("trailing bytes in valkey ACL record"));
  }
  let policy = AclPolicy::try_from_record_li(&rule_li)?;
  Ok(AclUserRecord {
    tenant_name: LocalHipStr::from(tenant_name.to_owned()),
    name: LocalHipStr::from(name.to_owned()),
    enabled: (head.flag_bits & FLAG_ENABLED) != 0,
    policy,
    credential,
    pass_reset: (head.flag_bits & FLAG_PASS_RESET) != 0,
  })
}
