//! Zero-copy headers and bounds-checked codecs for Valkey HA metadata keys and payloads.

use core::{mem::size_of, str::from_utf8};

use anydb_base::{AuthCredential, EngineKind, RoleId, TenantId, WireReader, WireWriter, strinc};
use anydb_tenant::AclRecord;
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
/// Tenant Lua function epoch table prefix.
pub const FNE_PREFIX: &[u8; META_PREFIX_LEN] = b"SYS_VALKEY_FNE";
/// Tenant Lua function library payload table prefix.
pub const FNL_PREFIX: &[u8; META_PREFIX_LEN] = b"SYS_VALKEY_FNL";
/// Tenant ACL override epoch table prefix.
pub const ACE_PREFIX: &[u8; META_PREFIX_LEN] = b"SYS_VALKEY_ACE";
/// Tenant ACL override user payload table prefix.
pub const ACU_PREFIX: &[u8; META_PREFIX_LEN] = b"SYS_VALKEY_ACU";
/// Tenant sparse logical database directory table prefix.
pub const DBM_PREFIX: &[u8; META_PREFIX_LEN] = b"SYS_VALKEY_DBM";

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

/// Fixed key layout of a sparse database directory entry.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct DbMapKey {
  prefix: [u8; META_PREFIX_LEN],
  tenant_id: U64,
  db_id: U64,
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
const DB_MAP_KEY_LEN: usize = size_of::<DbMapKey>();
const EPOCH_VAL_LEN: usize = size_of::<EpochVal>();
const ACL_USER_HEAD_LEN: usize = size_of::<AclUserHead>();
const ACL_RULE_HEAD_LEN: usize = size_of::<AclRuleHead>();

const _: () = assert!(TENANT_KEY_HEAD_LEN == 22);
const _: () = assert!(DB_MAP_KEY_LEN == 30);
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
    None => strinc(&start).unwrap_or_else(|| {
      let mut fallback = start.clone();
      fallback.push(0);
      fallback
    }),
  };
  (start, end)
}

/// Builds one sparse logical database directory key.
#[must_use]
pub fn db_map_key(tenant_id: TenantId, db_id: u64) -> Vec<u8> {
  let key = DbMapKey {
    prefix: *DBM_PREFIX,
    tenant_id: U64::new(tenant_id.get()),
    db_id: U64::new(db_id),
  };
  key.as_bytes().to_vec()
}

/// Decodes and validates a sparse logical database directory key.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when the key length, prefix or tenant fails validation.
pub fn decode_db_map_key(tenant_id: TenantId, raw: &[u8]) -> Result<u64> {
  let key =
    DbMapKey::ref_from_bytes(raw).map_err(|_| Error::Protocol("corrupt valkey db map key"))?;
  if key.prefix != *DBM_PREFIX || key.tenant_id.get() != tenant_id.get() {
    return Err(Error::Protocol("foreign valkey db map key"));
  }
  Ok(key.db_id.get())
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
