//! Generic `RelCatalog` / `RelTxn` column-slot cache and row accessors for
//! reading mail tables (`mail_domain`, `mail_domain_check`, `mail_dkim_key`,
//! `mail_cname_base`, `mail_host_ip`, `mail_host_health`) without depending
//! on `anydb_mail_core`.

use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  Handle, RelCatalog, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowBuilder,
  RowBytes, RowRange, ShardKey, SpiRowCodec, TableSchema,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{ColId, Datum, EngineId, RowCodec, RowRef, RowScratch, TenantId};
use anydb_store::KvRelTxn;

use crate::error::{Error, Result};

/// Mail domain verification state constants (mirroring `mail_domain_check.verify_state`).
pub const VERIFY_PENDING: u8 = 0;
/// Domain ownership and DNS checks passed.
pub const VERIFY_VERIFIED: u8 = 1;
/// Domain degraded after repeated failures.
pub const VERIFY_DEGRADED: u8 = 2;
/// Domain suspended by operator or gate.
pub const VERIFY_SUSPENDED: u8 = 3;

/// Active DKIM slot state constant (mirroring `mail_dkim_key.state`).
pub const DKIM_ACTIVE: u8 = 2;
/// RSA-2048 `(p, q)` secret byte length.
pub const RSA_PQ_SECRET_LEN: usize = mail_auth_core::RSA_PQ_LEN;
const NONCE_LEN: usize = 12;
const TAG_LEN: usize = 16;
const SECRET_OVERHEAD_LEN: usize = NONCE_LEN + TAG_LEN;
const STREAM_TAG: &[u8] = b"anydb/mail/dkim/stream/v1";
const AUTH_TAG: &[u8] = b"anydb/mail/dkim/auth/v1";
const GLOBAL_NAME_KIND_DOMAIN: u8 = 1;
const SCAN_BATCH_SIZE: usize = 256;

/// Local view of a `mail_domain` row read through generic `RelTxn`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailDomainView {
  /// Domain identifier.
  pub domain_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized domain name.
  pub domain_norm: String,
  /// Inherited CNAME base identifier.
  pub cname_base_id: u64,
  /// Ownership verification token.
  pub verify_token: Vec<u8>,
}

/// Local view of a `mail_cname_base` row read through generic `RelTxn`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailCnameBaseView {
  /// Base identifier.
  pub base_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized base domain name.
  pub base_domain_norm: String,
  /// Inheritance scope tag.
  pub scope: u8,
  /// Whether this is the root PTR base.
  pub is_root_ptr_base: bool,
  /// Whether NS delegation is verified.
  pub ns_verified: bool,
}

/// Local view of a `mail_dkim_key` row read through generic `RelTxn`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailDkimKeyView {
  /// Domain identifier.
  pub domain_id: u64,
  /// Slot index (`0` or `1`).
  pub slot: u8,
  /// Rotation state constant.
  pub state: u8,
  /// Monotonic key generation.
  pub generation: u32,
  /// Encryption key version.
  pub enc_key_ver: u8,
  /// Encrypted RSA secret blob.
  pub enc_secret: Vec<u8>,
}

/// Local view of a `mail_host_ip` row read through generic `RelTxn`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailHostIpView {
  /// Host identifier.
  pub host_id: u64,
  /// Host name.
  pub host_name: String,
  /// Optional `/64` IPv6 prefix.
  pub v6_prefix: Option<[u8; 8]>,
}

/// High-frequency `mail_domain_check` row view read/written via generic `RelTxn`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct VerifyDomainCheck {
  /// Domain identifier.
  pub domain_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Verify state constant.
  pub verify_state: u8,
  /// Whether sends are allowed.
  pub send_gate_ok: bool,
  /// Whether ownership proof passed.
  pub ownership_ok: bool,
  /// DKIM slot 1 check state.
  pub dkim_s1_ok: bool,
  /// DKIM slot 2 check state.
  pub dkim_s2_ok: bool,
  /// Reverse PTR state.
  pub rp_ok: bool,
  /// SPF state.
  pub spf_ok: bool,
  /// DMARC state.
  pub dmarc_ok: bool,
  /// MX state.
  pub mx_ok: bool,
  /// SPF lookup count.
  pub spf_lookup_cnt: u8,
  /// Consecutive check failure count.
  pub consecutive_fail_cnt: u16,
  /// Grace deadline before suspension.
  pub grace_until_ms: u64,
  /// Next scheduled check timestamp.
  pub next_check_ms: u64,
  /// Last check result code.
  pub last_check_code: u16,
  /// Last check timestamp.
  pub last_check_ms: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct MailDomainCols {
  pub domain_id: ColId,
  pub tenant_id: ColId,
  pub domain_norm: ColId,
  pub cname_base_id: ColId,
  pub verify_token: ColId,
}

#[derive(Debug, Clone, Copy)]
pub struct MailCnameBaseCols {
  pub base_id: ColId,
  pub tenant_id: ColId,
  pub base_domain_norm: ColId,
  pub scope: ColId,
  pub is_root_ptr_base: ColId,
  pub ns_verified: ColId,
}

#[derive(Debug, Clone, Copy)]
pub struct MailDkimKeyCols {
  pub domain_id: ColId,
  pub slot: ColId,
  pub generation: ColId,
  pub state: ColId,
  pub enc_key_ver: ColId,
  pub enc_secret: ColId,
}

#[derive(Debug, Clone, Copy)]
pub struct MailDomainCheckCols {
  pub domain_id: ColId,
  pub tenant_id: ColId,
  pub verify_state: ColId,
  pub send_gate_ok: ColId,
  pub ownership_ok: ColId,
  pub dkim_s1_ok: ColId,
  pub dkim_s2_ok: ColId,
  pub rp_ok: ColId,
  pub spf_ok: ColId,
  pub dmarc_ok: ColId,
  pub mx_ok: ColId,
  pub spf_lookup_cnt: ColId,
  pub consecutive_fail_cnt: ColId,
  pub grace_until_ms: ColId,
  pub next_check_ms: ColId,
  pub last_check_code: ColId,
  pub last_check_ms: ColId,
}

#[derive(Debug, Clone, Copy)]
pub struct MailHostIpCols {
  pub host_id: ColId,
  pub host_name: ColId,
  pub v6_prefix: ColId,
}

#[derive(Debug, Clone, Copy)]
pub struct MailHostHealthCols {
  pub host_id: ColId,
  pub tenant_id: ColId,
  pub health_state: ColId,
  pub v6_egress_ok: ColId,
  pub v6_ptr_ready: ColId,
  pub last_heartbeat_ms: ColId,
  pub last_self_check_ms: ColId,
  pub last_ptr_check_ms: ColId,
}

/// Cached `ColId` slots resolved at startup from `RelCatalog::static_schema`.
#[derive(Debug, Clone, Copy)]
pub struct MailVerifyCols {
  /// Cached slots for `mail_domain` (32).
  pub domain: MailDomainCols,
  /// Cached slots for `mail_cname_base` (18).
  pub cname_base: MailCnameBaseCols,
  /// Cached slots for `mail_dkim_key` (34).
  pub dkim_key: MailDkimKeyCols,
  /// Cached slots for `mail_domain_check` (33).
  pub domain_check: MailDomainCheckCols,
  /// Cached slots for `mail_host_ip` (40).
  pub host_ip: MailHostIpCols,
  /// Cached slots for `mail_host_health` (41).
  pub host_health: MailHostHealthCols,
}

fn find_col(schema: &'static TableSchema, name: &'static str) -> Result<ColId> {
  schema
    .col_li
    .iter()
    .find(|col| col.name == name)
    .map(|col| col.col_id)
    .ok_or(Error::Config("missing expected mail column in static schema"))
}

fn require_schema<C: RelCatalog>(
  catalog: &C,
  table_id: anydb_spi_type::TableId,
) -> Result<&'static TableSchema> {
  catalog
    .static_schema(table_id)
    .ok_or(Error::Config("missing mail static schema in RelCatalog"))
}

impl MailVerifyCols {
  /// Resolves and caches all required mail column IDs from `catalog` at startup.
  pub fn from_catalog<C: RelCatalog>(catalog: &C) -> Result<Self> {
    let dom = require_schema(catalog, sys_table_id::MAIL_DOMAIN)?;
    let cb = require_schema(catalog, sys_table_id::MAIL_CNAME_BASE)?;
    let dkim = require_schema(catalog, sys_table_id::MAIL_DKIM_KEY)?;
    let chk = require_schema(catalog, sys_table_id::MAIL_DOMAIN_CHECK)?;
    let hip = require_schema(catalog, sys_table_id::MAIL_HOST_IP)?;
    let hh = require_schema(catalog, sys_table_id::MAIL_HOST_HEALTH)?;

    Ok(Self {
      domain: MailDomainCols {
        domain_id: find_col(dom, "domain_id")?,
        tenant_id: find_col(dom, "tenant_id")?,
        domain_norm: find_col(dom, "domain_norm")?,
        cname_base_id: find_col(dom, "cname_base_id")?,
        verify_token: find_col(dom, "verify_token")?,
      },
      cname_base: MailCnameBaseCols {
        base_id: find_col(cb, "base_id")?,
        tenant_id: find_col(cb, "tenant_id")?,
        base_domain_norm: find_col(cb, "base_domain_norm")?,
        scope: find_col(cb, "scope")?,
        is_root_ptr_base: find_col(cb, "is_root_ptr_base")?,
        ns_verified: find_col(cb, "ns_verified")?,
      },
      dkim_key: MailDkimKeyCols {
        domain_id: find_col(dkim, "domain_id")?,
        slot: find_col(dkim, "slot")?,
        generation: find_col(dkim, "generation")?,
        state: find_col(dkim, "state")?,
        enc_key_ver: find_col(dkim, "enc_key_ver")?,
        enc_secret: find_col(dkim, "enc_secret")?,
      },
      domain_check: MailDomainCheckCols {
        domain_id: find_col(chk, "domain_id")?,
        tenant_id: find_col(chk, "tenant_id")?,
        verify_state: find_col(chk, "verify_state")?,
        send_gate_ok: find_col(chk, "send_gate_ok")?,
        ownership_ok: find_col(chk, "ownership_ok")?,
        dkim_s1_ok: find_col(chk, "dkim_s1_ok")?,
        dkim_s2_ok: find_col(chk, "dkim_s2_ok")?,
        rp_ok: find_col(chk, "rp_ok")?,
        spf_ok: find_col(chk, "spf_ok")?,
        dmarc_ok: find_col(chk, "dmarc_ok")?,
        mx_ok: find_col(chk, "mx_ok")?,
        spf_lookup_cnt: find_col(chk, "spf_lookup_cnt")?,
        consecutive_fail_cnt: find_col(chk, "consecutive_fail_cnt")?,
        grace_until_ms: find_col(chk, "grace_until_ms")?,
        next_check_ms: find_col(chk, "next_check_ms")?,
        last_check_code: find_col(chk, "last_check_code")?,
        last_check_ms: find_col(chk, "last_check_ms")?,
      },
      host_ip: MailHostIpCols {
        host_id: find_col(hip, "host_id")?,
        host_name: find_col(hip, "host_name")?,
        v6_prefix: find_col(hip, "v6_prefix")?,
      },
      host_health: MailHostHealthCols {
        host_id: find_col(hh, "host_id")?,
        tenant_id: find_col(hh, "tenant_id")?,
        health_state: find_col(hh, "health_state")?,
        v6_egress_ok: find_col(hh, "v6_egress_ok")?,
        v6_ptr_ready: find_col(hh, "v6_ptr_ready")?,
        last_heartbeat_ms: find_col(hh, "last_heartbeat_ms")?,
        last_self_check_ms: find_col(hh, "last_self_check_ms")?,
        last_ptr_check_ms: find_col(hh, "last_ptr_check_ms")?,
      },
    })
  }
}

fn decode_row_ref<T>(val: &[u8], f: impl FnOnce(&RowRef<'_>) -> Result<T>) -> Result<T> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], val, &[], &mut scratch)
    .map_err(|_| Error::Config("malformed mail row encoding"))?;
  let mut col_li = Vec::with_capacity(decoded.len());
  let mut datum_li = Vec::with_capacity(decoded.len());
  for (cid, datum) in decoded.iter() {
    col_li.push(cid);
    datum_li.push(datum);
  }
  f(&RowRef::new(&col_li, &datum_li))
}

fn get_u64(row: &RowRef<'_>, col: ColId) -> Result<u64> {
  match row.get(col) {
    Some(Datum::Uint8(v)) => Ok(v),
    _ => Err(Error::Config("expected u64 mail column")),
  }
}

fn get_u32(row: &RowRef<'_>, col: ColId) -> Result<u32> {
  match row.get(col) {
    Some(Datum::Uint4(v)) => Ok(v),
    _ => Err(Error::Config("expected u32 mail column")),
  }
}

fn get_u16(row: &RowRef<'_>, col: ColId) -> Result<u16> {
  match row.get(col) {
    Some(Datum::Uint2(v)) => Ok(v),
    _ => Err(Error::Config("expected u16 mail column")),
  }
}

fn get_u8(row: &RowRef<'_>, col: ColId) -> Result<u8> {
  match row.get(col) {
    Some(Datum::Uint1(v)) => Ok(v),
    _ => Err(Error::Config("expected u8 mail column")),
  }
}

fn get_bool(row: &RowRef<'_>, col: ColId) -> Result<bool> {
  match row.get(col) {
    Some(Datum::Bool(v)) => Ok(v),
    _ => Err(Error::Config("expected bool mail column")),
  }
}

fn get_str(row: &RowRef<'_>, col: ColId) -> Result<String> {
  match row.get(col) {
    Some(Datum::Text(v)) => Ok(v.to_owned()),
    _ => Err(Error::Config("expected text mail column")),
  }
}

fn get_bytes(row: &RowRef<'_>, col: ColId) -> Result<Vec<u8>> {
  match row.get(col) {
    Some(Datum::Bytea(v)) => Ok(v.to_vec()),
    _ => Err(Error::Config("expected bytea mail column")),
  }
}

fn get_opt_bytes(row: &RowRef<'_>, col: ColId) -> Result<Option<Vec<u8>>> {
  match row.get(col) {
    None | Some(Datum::Null) => Ok(None),
    Some(Datum::Bytea(v)) => Ok(Some(v.to_vec())),
    _ => Err(Error::Config("expected optional bytea mail column")),
  }
}

pub(crate) fn dkim_key_handle(domain_id: u64, slot: u8) -> Handle {
  let mut buf = Vec::with_capacity(9);
  buf.extend_from_slice(&ordkey::encode_u64_arr(domain_id));
  buf.extend_from_slice(&ordkey::encode_u8_arr(slot));
  Handle::new(buf)
}

pub(crate) async fn read_domain<T: RelTxn>(
  txn: &T,
  cols: &MailDomainCols,
  tenant_id: TenantId,
  domain_id: u64,
) -> Result<Option<MailDomainView>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let handle = Handle::from_i64(domain_id as i64);
  let proj = [
    cols.domain_id,
    cols.tenant_id,
    cols.domain_norm,
    cols.cname_base_id,
    cols.verify_token,
  ];
  let Some(buf) = txn
    .get(sys_table_id::MAIL_DOMAIN, &shard, &handle, &proj)
    .await?
  else {
    return Ok(None);
  };
  decode_row_ref(buf.val(), |row| {
    Ok(Some(MailDomainView {
      domain_id: get_u64(row, cols.domain_id)?,
      tenant_id: get_u64(row, cols.tenant_id)?,
      domain_norm: get_str(row, cols.domain_norm)?,
      cname_base_id: get_u64(row, cols.cname_base_id)?,
      verify_token: get_bytes(row, cols.verify_token)?,
    }))
  })
}

pub(crate) async fn read_cname_base<T: RelTxn>(
  txn: &T,
  cols: &MailCnameBaseCols,
  tenant_id: TenantId,
  base_id: u64,
) -> Result<Option<MailCnameBaseView>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let handle = Handle::from_i64(base_id as i64);
  let proj = [
    cols.base_id,
    cols.tenant_id,
    cols.base_domain_norm,
    cols.scope,
    cols.is_root_ptr_base,
    cols.ns_verified,
  ];
  let Some(buf) = txn
    .get(sys_table_id::MAIL_CNAME_BASE, &shard, &handle, &proj)
    .await?
  else {
    return Ok(None);
  };
  decode_row_ref(buf.val(), |row| {
    Ok(Some(MailCnameBaseView {
      base_id: get_u64(row, cols.base_id)?,
      tenant_id: get_u64(row, cols.tenant_id)?,
      base_domain_norm: get_str(row, cols.base_domain_norm)?,
      scope: get_u8(row, cols.scope)?,
      is_root_ptr_base: get_bool(row, cols.is_root_ptr_base)?,
      ns_verified: get_bool(row, cols.ns_verified)?,
    }))
  })
}

pub(crate) async fn read_dkim_key<T: RelTxn>(
  txn: &T,
  cols: &MailDkimKeyCols,
  tenant_id: TenantId,
  domain_id: u64,
  slot: u8,
) -> Result<Option<MailDkimKeyView>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let handle = dkim_key_handle(domain_id, slot);
  let proj = [
    cols.domain_id,
    cols.slot,
    cols.generation,
    cols.state,
    cols.enc_key_ver,
    cols.enc_secret,
  ];
  let Some(buf) = txn
    .get(sys_table_id::MAIL_DKIM_KEY, &shard, &handle, &proj)
    .await?
  else {
    return Ok(None);
  };
  decode_row_ref(buf.val(), |row| {
    Ok(Some(MailDkimKeyView {
      domain_id: get_u64(row, cols.domain_id)?,
      slot: get_u8(row, cols.slot)?,
      generation: get_u32(row, cols.generation)?,
      state: get_u8(row, cols.state)?,
      enc_key_ver: get_u8(row, cols.enc_key_ver)?,
      enc_secret: get_bytes(row, cols.enc_secret)?,
    }))
  })
}

pub(crate) async fn read_domain_check<T: RelTxn>(
  txn: &T,
  cols: &MailDomainCheckCols,
  tenant_id: TenantId,
  domain_id: u64,
) -> Result<Option<VerifyDomainCheck>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let handle = Handle::from_i64(domain_id as i64);
  let Some(buf) = txn
    .get(sys_table_id::MAIL_DOMAIN_CHECK, &shard, &handle, &[])
    .await?
  else {
    return Ok(None);
  };
  decode_row_ref(buf.val(), |row| {
    Ok(Some(VerifyDomainCheck {
      domain_id: get_u64(row, cols.domain_id)?,
      tenant_id: get_u64(row, cols.tenant_id)?,
      verify_state: get_u8(row, cols.verify_state)?,
      send_gate_ok: get_bool(row, cols.send_gate_ok)?,
      ownership_ok: get_bool(row, cols.ownership_ok)?,
      dkim_s1_ok: get_bool(row, cols.dkim_s1_ok)?,
      dkim_s2_ok: get_bool(row, cols.dkim_s2_ok)?,
      rp_ok: get_bool(row, cols.rp_ok)?,
      spf_ok: get_bool(row, cols.spf_ok)?,
      dmarc_ok: get_bool(row, cols.dmarc_ok)?,
      mx_ok: get_bool(row, cols.mx_ok)?,
      spf_lookup_cnt: get_u8(row, cols.spf_lookup_cnt)?,
      consecutive_fail_cnt: get_u16(row, cols.consecutive_fail_cnt)?,
      grace_until_ms: get_u64(row, cols.grace_until_ms)?,
      next_check_ms: get_u64(row, cols.next_check_ms)?,
      last_check_code: get_u16(row, cols.last_check_code)?,
      last_check_ms: get_u64(row, cols.last_check_ms)?,
    }))
  })
}

pub(crate) async fn write_domain_check<T: RelTxn>(
  txn: &mut T,
  cols: &MailDomainCheckCols,
  tenant_id: TenantId,
  check: &VerifyDomainCheck,
) -> Result<()> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let handle = Handle::from_i64(check.domain_id as i64);
  let mut val = Vec::new();
  let mut b = RowBuilder::new(&mut val);
  b.start_row(17);
  b.push_col(cols.domain_id, Datum::Uint8(check.domain_id));
  b.push_col(cols.tenant_id, Datum::Uint8(tenant_id.get()));
  b.push_col(cols.verify_state, Datum::Uint1(check.verify_state));
  b.push_col(cols.send_gate_ok, Datum::Bool(check.send_gate_ok));
  b.push_col(cols.ownership_ok, Datum::Bool(check.ownership_ok));
  b.push_col(cols.dkim_s1_ok, Datum::Bool(check.dkim_s1_ok));
  b.push_col(cols.dkim_s2_ok, Datum::Bool(check.dkim_s2_ok));
  b.push_col(cols.rp_ok, Datum::Bool(check.rp_ok));
  b.push_col(cols.spf_ok, Datum::Bool(check.spf_ok));
  b.push_col(cols.dmarc_ok, Datum::Bool(check.dmarc_ok));
  b.push_col(cols.mx_ok, Datum::Bool(check.mx_ok));
  b.push_col(cols.spf_lookup_cnt, Datum::Uint1(check.spf_lookup_cnt));
  b.push_col(
    cols.consecutive_fail_cnt,
    Datum::Uint2(check.consecutive_fail_cnt),
  );
  b.push_col(cols.grace_until_ms, Datum::Uint8(check.grace_until_ms));
  b.push_col(cols.next_check_ms, Datum::Uint8(check.next_check_ms));
  b.push_col(cols.last_check_code, Datum::Uint2(check.last_check_code));
  b.push_col(cols.last_check_ms, Datum::Uint8(check.last_check_ms));
  let bytes = RowBytes::new(handle.as_slice(), &val);
  if txn
    .get(sys_table_id::MAIL_DOMAIN_CHECK, &shard, &handle, &[])
    .await?
    .is_some()
  {
    txn
      .update(sys_table_id::MAIL_DOMAIN_CHECK, &shard, &handle, bytes)
      .await?;
  } else {
    txn
      .insert(sys_table_id::MAIL_DOMAIN_CHECK, &shard, bytes)
      .await?;
  }
  Ok(())
}

pub(crate) async fn scan_host_ips<S: KvStore + Clone>(
  txn: &KvRelTxn<S>,
  cols: &MailHostIpCols,
) -> Result<Vec<MailHostIpView>> {
  let shard = ShardKey::from_u64(TenantId::ROOT.get());
  let mut scan = txn
    .scan(
      sys_table_id::MAIL_HOST_IP,
      &RowRange::all_in_shard(shard, usize::MAX),
    )
    .await?;
  let mut batch = RowBatch::new();
  let mut out = Vec::new();
  loop {
    let cnt = scan.next_batch(&mut batch, SCAN_BATCH_SIZE).await?;
    if cnt == 0 {
      break;
    }
    for raw in batch.iter() {
      let host = decode_row_ref(raw.val, |row| {
        let v6_prefix = match get_opt_bytes(row, cols.v6_prefix)? {
          Some(bytes) => {
            let arr: [u8; 8] = bytes
              .as_slice()
              .try_into()
              .map_err(|_| Error::Config("malformed host v6_prefix"))?;
            Some(arr)
          }
          None => None,
        };
        Ok(MailHostIpView {
          host_id: get_u64(row, cols.host_id)?,
          host_name: get_str(row, cols.host_name)?,
          v6_prefix,
        })
      })?;
      out.push(host);
    }
  }
  Ok(out)
}

pub(crate) async fn update_host_ptr_ready<T: RelTxn>(
  txn: &mut T,
  cols: &MailHostHealthCols,
  host_id: u64,
  ok: bool,
  now_ms: u64,
) -> Result<()> {
  let shard = ShardKey::from_u64(TenantId::ROOT.get());
  let handle = Handle::from_i64(host_id as i64);
  let existing = txn
    .get(sys_table_id::MAIL_HOST_HEALTH, &shard, &handle, &[])
    .await?;
  let (health_state, v6_egress_ok, last_heartbeat_ms, last_self_check_ms) = match existing {
    Some(buf) => decode_row_ref(buf.val(), |row| {
      Ok((
        get_u8(row, cols.health_state)?,
        get_bool(row, cols.v6_egress_ok)?,
        get_u64(row, cols.last_heartbeat_ms)?,
        get_u64(row, cols.last_self_check_ms)?,
      ))
    })?,
    None => (0, false, 0, 0),
  };
  let mut val = Vec::new();
  let mut b = RowBuilder::new(&mut val);
  b.start_row(8);
  b.push_col(cols.host_id, Datum::Uint8(host_id));
  b.push_col(cols.tenant_id, Datum::Uint8(TenantId::ROOT.get()));
  b.push_col(cols.health_state, Datum::Uint1(health_state));
  b.push_col(cols.v6_egress_ok, Datum::Bool(v6_egress_ok));
  b.push_col(cols.v6_ptr_ready, Datum::Bool(ok));
  b.push_col(cols.last_heartbeat_ms, Datum::Uint8(last_heartbeat_ms));
  b.push_col(cols.last_self_check_ms, Datum::Uint8(last_self_check_ms));
  b.push_col(cols.last_ptr_check_ms, Datum::Uint8(now_ms));
  let bytes = RowBytes::new(handle.as_slice(), &val);
  if txn
    .get(sys_table_id::MAIL_HOST_HEALTH, &shard, &handle, &[])
    .await?
    .is_some()
  {
    txn
      .update(sys_table_id::MAIL_HOST_HEALTH, &shard, &handle, bytes)
      .await?;
  } else {
    txn
      .insert(sys_table_id::MAIL_HOST_HEALTH, &shard, bytes)
      .await?;
  }
  Ok(())
}

pub(crate) async fn claim_global_domain<T: RelTxn>(
  txn: &mut T,
  tenant_id: TenantId,
  domain_id: u64,
  domain_norm: &str,
) -> Result<bool> {
  let key = GlobalNameRowKey {
    kind: GLOBAL_NAME_KIND_DOMAIN,
    engine_id: EngineId::MAIL.get(),
    name: domain_norm.to_owned(),
  };
  if let Some(existing) = GlobalNameRow::get(txn, &key).await? {
    return Ok(existing.tenant_id == tenant_id.get() && existing.subject_id == domain_id);
  }
  let row = GlobalNameRow {
    kind: GLOBAL_NAME_KIND_DOMAIN,
    engine_id: EngineId::MAIL.get(),
    name: domain_norm.to_owned(),
    tenant_id: tenant_id.get(),
    subject_id: domain_id,
  };
  let handle = row.key().to_handle().into_vec();
  let mut val = Vec::new();
  let mut builder = RowBuilder::new(&mut val);
  row.encode(&mut builder);
  match txn
    .insert(
      GlobalNameRow::TABLE,
      &ShardKey::empty(),
      RowBytes::new(&handle, &val),
    )
    .await
  {
    Ok(()) => Ok(true),
    Err(anydb_spi_rel::RelErr::AlreadyExists(_)) => {
      if let Some(existing) = GlobalNameRow::get(txn, &key).await? {
        Ok(existing.tenant_id == tenant_id.get() && existing.subject_id == domain_id)
      } else {
        Ok(false)
      }
    }
    Err(err) => Err(err.into()),
  }
}

pub(crate) fn decrypt_dkim_rsa_secret(
  tenant_id: u64,
  domain_id: u64,
  slot: u8,
  generation: u32,
  enc_key_ver: u8,
  blob: &[u8],
) -> Result<Vec<u8>> {
  if blob.len() < SECRET_OVERHEAD_LEN {
    return Err(Error::Crypto);
  }
  let mut aad = Vec::with_capacity(22);
  aad.extend_from_slice(&tenant_id.to_be_bytes());
  aad.extend_from_slice(&domain_id.to_be_bytes());
  aad.push(slot);
  aad.extend_from_slice(&generation.to_be_bytes());
  aad.push(enc_key_ver);

  let mut seed_input = b"anydb/mail/dkim/seed/v1".to_vec();
  seed_input.extend_from_slice(&aad);
  let key_seed = ihash::hash256(&seed_input);

  let nonce: [u8; NONCE_LEN] = blob[..NONCE_LEN].try_into().map_err(|_| Error::Crypto)?;
  let ciphertext = &blob[NONCE_LEN..blob.len() - TAG_LEN];
  let tag = &blob[blob.len() - TAG_LEN..];

  let mut auth_in =
    Vec::with_capacity(AUTH_TAG.len() + key_seed.len() + NONCE_LEN + aad.len() + ciphertext.len());
  auth_in.extend_from_slice(AUTH_TAG);
  auth_in.extend_from_slice(&key_seed);
  auth_in.extend_from_slice(&nonce);
  auth_in.extend_from_slice(&aad);
  auth_in.extend_from_slice(ciphertext);
  let expected_digest = ihash::hash256(&auth_in);
  let mut diff = 0u8;
  for (a, b) in tag.iter().zip(expected_digest[..TAG_LEN].iter()) {
    diff |= a ^ b;
  }
  if diff != 0 {
    return Err(Error::Crypto);
  }

  let mut plain = ciphertext.to_vec();
  let mut counter = 0u64;
  let mut offset = 0usize;
  while offset < plain.len() {
    let mut stream_in =
      Vec::with_capacity(STREAM_TAG.len() + key_seed.len() + NONCE_LEN + aad.len() + 8);
    stream_in.extend_from_slice(STREAM_TAG);
    stream_in.extend_from_slice(&key_seed);
    stream_in.extend_from_slice(&nonce);
    stream_in.extend_from_slice(&aad);
    stream_in.extend_from_slice(&counter.to_be_bytes());
    let block = ihash::hash256(&stream_in);
    let take = (plain.len() - offset).min(block.len());
    for (dst, src) in plain[offset..offset + take]
      .iter_mut()
      .zip(block[..take].iter())
    {
      *dst ^= *src;
    }
    offset += take;
    counter = counter.saturating_add(1);
  }

  if plain.len() != RSA_PQ_SECRET_LEN {
    return Err(Error::Crypto);
  }
  let pq: [u8; RSA_PQ_SECRET_LEN] = plain.as_slice().try_into().map_err(|_| Error::Crypto)?;
  let _ = mail_auth_core::rsa_pq_from_bytes(&pq).map_err(|_| Error::Crypto)?;
  Ok(plain)
}
