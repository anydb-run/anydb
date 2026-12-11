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

/// Fixed byte width of every Valkey system metadata table prefix.
pub const META_PREFIX_LEN: usize = 14;
/// Tenant ACL override epoch table prefix.
pub const ACE_PREFIX: &[u8; META_PREFIX_LEN] = b"SYS_VALKEY_ACE";
/// Tenant ACL override user payload table prefix.
pub const ACU_PREFIX: &[u8; META_PREFIX_LEN] = b"SYS_VALKEY_ACU";
/// Reserved channel carrying one cross-node client cancel request.
pub const CANCEL_CHANNEL: &[u8] = b"\x00valkey:cancel";
/// Node identifier width encoded in the high bits of every wire `CLIENT ID`.
pub const CLIENT_NODE_SHIFT: u32 = 48;
/// Mask of the node identifier inside one wire `CLIENT ID`.
pub const CLIENT_NODE_MASK: u64 = u64::MAX << CLIENT_NODE_SHIFT;

const ACL_ENC_VERSION: u8 = 1;
const FLAG_ENABLED: u8 = 1 << 0;
const FLAG_PASS_RESET: u8 = 1 << 1;
const FLAG_KNOWN_MASK: u8 = FLAG_ENABLED | FLAG_PASS_RESET;

const CRED_NONE: u8 = 0;
const CRED_AUTH_NONE: u8 = 1;
const CRED_SHA256: u8 = 2;
const SHA256_LEN: usize = 32;

/// Fixed prefix shared by tenant epoch keys and entry keys.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct TenantKeyHead {
  prefix: [u8; META_PREFIX_LEN],
  tenant_id: U64,
}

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

const TENANT_KEY_HEAD_LEN: usize = size_of::<TenantKeyHead>();
const EPOCH_VAL_LEN: usize = size_of::<EpochVal>();
const ACL_USER_HEAD_LEN: usize = size_of::<AclUserHead>();
const ACL_RULE_HEAD_LEN: usize = size_of::<AclRuleHead>();

const _: () = assert!(TENANT_KEY_HEAD_LEN == 22);
const _: () = assert!(EPOCH_VAL_LEN == 8);
const _: () = assert!(ACL_USER_HEAD_LEN == 3);
const _: () = assert!(ACL_RULE_HEAD_LEN == 12);

/// Builds a tenant-scoped epoch key under `prefix`.
#[must_use]
pub fn epoch_key(prefix: &[u8; META_PREFIX_LEN], tenant_id: TenantId) -> Vec<u8> {
  let head = TenantKeyHead {
    prefix: *prefix,
    tenant_id: U64::new(tenant_id.get()),
  };
  head.as_bytes().to_vec()
}

/// Builds a tenant-scoped named entry key under `prefix`.
#[must_use]
pub fn entry_key(prefix: &[u8; META_PREFIX_LEN], tenant_id: TenantId, name: &[u8]) -> Vec<u8> {
  let head = TenantKeyHead {
    prefix: *prefix,
    tenant_id: U64::new(tenant_id.get()),
  };
  let mut key = Vec::with_capacity(TENANT_KEY_HEAD_LEN.saturating_add(name.len()));
  key.extend_from_slice(head.as_bytes());
  key.extend_from_slice(name);
  key
}

/// Validates and strips the `(prefix, tenant_id)` header from an entry key.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when the key is truncated or belongs to another prefix or tenant.
pub fn strip_entry_name<'a>(
  prefix: &[u8; META_PREFIX_LEN],
  tenant_id: TenantId,
  key: &'a [u8],
) -> Result<&'a [u8]> {
  let (head, rest) = TenantKeyHead::ref_from_prefix(key)
    .map_err(|_| Error::Protocol("corrupt valkey metadata entry key"))?;
  if head.prefix != *prefix || head.tenant_id.get() != tenant_id.get() {
    return Err(Error::Protocol("foreign valkey metadata entry key"));
  }
  Ok(rest)
}

/// Builds the half-open `[start, end)` prefix scan bounds for a tenant table.
#[must_use]
pub fn tenant_prefix_range(
  prefix: &[u8; META_PREFIX_LEN],
  tenant_id: TenantId,
) -> (Vec<u8>, Vec<u8>) {
  let start = epoch_key(prefix, tenant_id);
  let end = match tenant_id.get().checked_add(1) {
    Some(next_tid) => epoch_key(prefix, TenantId::new(next_tid)),
    // The fixed table prefix is ASCII, so incrementing its last non-`0xFF`
    // byte yields a legal exclusive bound above every `tenant = u64::MAX` row.
    None => prefix_end(prefix),
  };
  (start, end)
}

/// Increments the last non-`0xFF` byte of one fixed prefix.
fn prefix_end(prefix: &[u8; META_PREFIX_LEN]) -> Vec<u8> {
  let mut out = prefix.to_vec();
  while let Some(last) = out.last_mut() {
    if *last == 0xFF {
      out.pop();
    } else {
      *last = last.saturating_add(1);
      return out;
    }
  }
  vec![0xFF]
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
  let tail = key
    .strip_prefix(anydb_valkey_store::SYS_VALKEY_DB_MAP)
    .ok_or(Error::Protocol("foreign valkey db map key"))?;
  if tail.len() != 16 {
    return Err(Error::Protocol("corrupt valkey db map key"));
  }
  let raw: [u8; 8] = tail
    .get(8..16)
    .ok_or(Error::Protocol("corrupt valkey db map key"))?
    .try_into()
    .map_err(|_| Error::Protocol("corrupt valkey db map key"))?;
  Ok(u64::from_be_bytes(raw))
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
#[must_use]
pub fn script_epoch_key(tenant_id: TenantId) -> Vec<u8> {
  script_key(tenant_id, &[0_u8; SHA1_LEN], 0)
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
  let raw = key
    .strip_prefix(anydb_valkey_store::SYS_VALKEY_PUBSUB)
    .ok_or(Error::Protocol("foreign valkey pubsub key"))?;
  let head_len = 8 + 1 + 8;
  if raw.len() < head_len {
    return Err(Error::Protocol("truncated valkey pubsub key"));
  }
  let tenant_raw = raw
    .get(..8)
    .ok_or(Error::Protocol("truncated valkey pubsub key"))?;
  let tenant = u64::from_be_bytes(
    tenant_raw
      .try_into()
      .map_err(|_| Error::Protocol("corrupt valkey pubsub tenant"))?,
  );
  let is_shard = *raw
    .get(8)
    .ok_or(Error::Protocol("truncated valkey pubsub key"))?;
  if is_shard > 1 {
    return Err(Error::Protocol("corrupt valkey pubsub channel class"));
  }
  let channel = raw
    .get(9..raw.len() - 8)
    .ok_or(Error::Protocol("truncated valkey pubsub key"))?;
  Ok((TenantId::new(tenant), is_shard == 1, channel.to_vec()))
}

/// Encodes the origin node and payload of one published message value.
#[must_use]
pub fn encode_pubsub_value(origin_node_id: u64, payload: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(8 + payload.len());
  out.extend_from_slice(&origin_node_id.to_be_bytes());
  out.extend_from_slice(payload);
  out
}

/// Decodes one published message value.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when the origin head is truncated.
pub fn decode_pubsub_value(raw: &[u8]) -> Result<(u64, &[u8])> {
  let (head, payload) = raw
    .split_at_checked(8)
    .ok_or(Error::Protocol("truncated valkey pubsub value"))?;
  let origin = u64::from_be_bytes(
    head
      .try_into()
      .map_err(|_| Error::Protocol("corrupt valkey pubsub origin"))?,
  );
  Ok((origin, payload))
}

/// Encodes one cross-node client cancel request.
#[must_use]
pub fn encode_cancel_signal(target_node_id: u64, client_id: u64) -> [u8; 16] {
  let mut out = [0_u8; 16];
  out[..8].copy_from_slice(&target_node_id.to_be_bytes());
  out[8..].copy_from_slice(&client_id.to_be_bytes());
  out
}

/// Decodes one cross-node client cancel request.
///
/// # Errors
///
/// Returns [`Error::Protocol`] unless the payload is exactly one fixed signal.
pub fn decode_cancel_signal(raw: &[u8]) -> Result<(u64, u64)> {
  if raw.len() != 16 {
    return Err(Error::Protocol("corrupt valkey cancel signal"));
  }
  let node = u64::from_be_bytes(
    raw[..8]
      .try_into()
      .map_err(|_| Error::Protocol("corrupt valkey cancel node"))?,
  );
  let client = u64::from_be_bytes(
    raw[8..]
      .try_into()
      .map_err(|_| Error::Protocol("corrupt valkey cancel client"))?,
  );
  Ok((node, client))
}

/// Node identifier encoded in the high bits of one wire `CLIENT ID`.
#[inline]
#[must_use]
pub const fn client_node_id(client_id: u64) -> u64 {
  (client_id & CLIENT_NODE_MASK) >> CLIENT_NODE_SHIFT
}

/// Extracts the logical user key appended to one physical metadata key.
///
/// The physical layout is `v{tid}{did}M{hash(k)}{k}`, so the bytes after the
/// fixed 26-byte head are exactly the key a blocked consumer registered.
#[must_use]
pub fn cdc_logical_key(key: &[u8]) -> Option<&[u8]> {
  if key.len() <= 26 || key.first() != Some(&b'v') || key.get(17) != Some(&b'M') {
    return None;
  }
  key.get(26..)
}

/// Extracts the `(tenant, database)` scope of one physical user key.
#[must_use]
pub fn user_key_scope(key: &[u8]) -> Option<(TenantId, u64)> {
  if key.len() < 17 || key.first() != Some(&b'v') {
    return None;
  }
  let tenant_raw: [u8; 8] = key.get(1..9)?.try_into().ok()?;
  let db_raw: [u8; 8] = key.get(9..17)?.try_into().ok()?;
  Some((
    TenantId::new(u64::from_be_bytes(tenant_raw)),
    u64::from_be_bytes(db_raw),
  ))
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

/// Decodes one [`AclUserRecord`] stored under `SYS_VALKEY_ACU`.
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
