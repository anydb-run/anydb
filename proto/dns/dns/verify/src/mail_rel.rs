//! Generic `RelCatalog` / `RelTxn` column-slot cache and row accessors for
//! reading mail tables (`mail_domain`, `mail_domain_check`, `mail_dkim_key`,
//! `mail_cname_base`, `mail_host_ip`, `mail_host_health`) without depending
//! on `anydb_mail_core`.

use anydb_dns_core::{
  GLOBAL_NAME_KIND_MAIL_DOMAIN, GLOBAL_NAME_KIND_MAIL_DOMAIN_ID, dkim_key_handle, load_tenant_row,
  scope_allowed, tenant_candidates,
};
use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  Handle, PutMode, RelErr, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowBuilder,
  RowBytes, RowRange, ShardKey, decode_row_ref_at, get_bool, get_bytes, get_opt_bytes, get_str,
  get_u8, get_u16, get_u32, get_u64, static_row_aad_key,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{
  ColId, Datum, EngineId, KeyspaceId, RowKeyAad, RowScratch, TenantId, cname_slug,
};
use anydb_store::{KvRelEngine, KvRelTxn};

use crate::error::Result;

#[path = "mail_rel_cols.rs"]
mod cols;
pub use crate::queue::MailVerifyQueueCols;

/// Mail domain bind mode: inbound receiving only (`bind_mode = 1`).
pub const BIND_MODE_RECV_ONLY: u8 = 1;
/// Mail domain bind mode: outbound sending only (`bind_mode = 2`).
pub const BIND_MODE_SEND_ONLY: u8 = 2;
/// Mail domain bind mode: both inbound receiving and outbound sending (`bind_mode = 3`).
pub const BIND_MODE_BOTH: u8 = 3;

/// Mail domain verification state constants (mirroring `mail_domain_check` gate states).
pub const VERIFY_PENDING: u8 = 0;
/// Domain ownership and DNS checks passed.
pub const VERIFY_VERIFIED: u8 = 1;
/// Domain degraded after repeated failures.
pub const VERIFY_DEGRADED: u8 = 2;
/// Domain suspended by operator or gate.
pub const VERIFY_SUSPENDED: u8 = 3;
/// Pending verification expired after 7 days (`next_check_ms = 0`).
pub const VERIFY_EXPIRED: u8 = 4;

/// Verification trigger kind: periodic patrol.
pub const TRIGGER_KIND_SCHEDULED: u8 = 1;
/// Verification trigger kind: user manual refresh.
pub const TRIGGER_KIND_MANUAL: u8 = 2;
/// Verification trigger kind: automatic 5m/15m/30m follow-up after manual refresh.
pub const TRIGGER_KIND_FOLLOWUP: u8 = 3;
/// Verification trigger kind: initial binding fast-window check.
pub const TRIGGER_KIND_BINDING: u8 = 4;

/// Active DKIM slot state constant (mirroring `mail_dkim_key.state`).
pub const DKIM_ACTIVE: u8 = 2;
/// RSA-2048 `(p, q)` secret byte length.
pub const RSA_PQ_SECRET_LEN: usize = mail_auth_core::RSA_PQ_LEN;
const SCAN_BATCH_SIZE: usize = 256;

/// Local view of a `mail_domain` row read through generic `RelTxn`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailDomainView {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized domain name.
  pub domain_norm: String,
  /// Delegated CNAME base identifier (`0` when the domain is not delegated).
  pub cname_base_id: u64,
  /// Ownership verification token.
  pub verify_token: Vec<u8>,
  /// Domain bind mode (`BIND_MODE_RECV_ONLY`, `BIND_MODE_SEND_ONLY`, `BIND_MODE_BOTH`).
  pub bind_mode: u8,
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

pub(crate) use anydb_rel_sys::DomainCheckRecord as VerifyDomainCheck;

#[derive(Debug, Clone, Copy)]
pub struct MailDomainCols {
  pub domain_id: ColId,
  pub tenant_id: ColId,
  pub domain_norm: ColId,
  pub cname_base_id: ColId,
  pub verify_token: ColId,
  pub bind_mode: ColId,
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
  pub recv_verify_state: ColId,
  pub recv_gate_ok: ColId,
  pub recv_fail_cnt: ColId,
  pub recv_grace_until_ms: ColId,
  pub send_verify_state: ColId,
  pub send_gate_ok: ColId,
  pub send_fail_cnt: ColId,
  pub send_grace_until_ms: ColId,
  pub ownership_ok: ColId,
  pub dkim_s1_ok: ColId,
  pub dkim_s2_ok: ColId,
  pub rp_ok: ColId,
  pub spf_ok: ColId,
  pub dmarc_ok: ColId,
  pub mx_ok: ColId,
  pub spf_lookup_cnt: ColId,
  pub next_check_ms: ColId,
  pub last_check_code: ColId,
  pub last_check_ms: ColId,
  pub manual_window_start_ms: ColId,
  pub manual_refresh_cnt: ColId,
  pub last_manual_refresh_ms: ColId,
  pub followup_remaining: ColId,
  pub pending_since_ms: ColId,
  pub last_trigger_kind: ColId,
  pub last_err_detail: ColId,
  pub lease_owner: ColId,
  pub lease_until_ms: ColId,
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
  /// Optional cached slots for `mail_verify_queue` (57) when registered in `RelCatalog`.
  pub queue: Option<MailVerifyQueueCols>,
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
    cols.tenant_id,
    cols.domain_norm,
    cols.cname_base_id,
    cols.verify_token,
    cols.bind_mode,
  ];
  let Some(buf) = txn
    .get(sys_table_id::MAIL_DOMAIN, &shard, &handle, &proj)
    .await?
  else {
    return Ok(None);
  };
  let mut scratch = RowScratch::new();
  Ok(Some(decode_row_ref_at(
    sys_table_id::MAIL_DOMAIN,
    shard.as_slice(),
    handle.as_slice(),
    buf.val(),
    &mut scratch,
    |row| {
      Ok(MailDomainView {
        tenant_id: get_u64(row, cols.tenant_id)?,
        domain_norm: get_str(row, cols.domain_norm)?.to_owned(),
        cname_base_id: get_u64(row, cols.cname_base_id)?,
        verify_token: get_bytes(row, cols.verify_token)?.to_vec(),
        bind_mode: get_u8(row, cols.bind_mode)?,
      })
    },
  )?))
}

/// Loads `base_domain_norm` of `mail_cname_base` row `base_id`.
///
/// Candidates are searched from the owning tenant up through intermediate ancestors
/// to `TenantId::ROOT`, skipping any row whose scope cannot be inherited.
pub(crate) async fn read_cname_base_domain<S: KvStore + Clone, T: RelTxn>(
  rel: &KvRelEngine<S>,
  txn: &T,
  cols: &MailCnameBaseCols,
  tenant_id: TenantId,
  base_id: u64,
) -> Result<Option<String>> {
  let row = load_tenant_row(rel, txn, tenant_id).await?;
  let had_row = row.is_some();
  let candidate_li = tenant_candidates(tenant_id, None, row.as_ref())?;
  let handle = Handle::from_i64(base_id as i64);
  let proj = [cols.base_domain_norm, cols.scope];
  let mut scratch = RowScratch::new();
  for candidate in candidate_li {
    let shard = ShardKey::from_u64(candidate.get());
    let Some(buf) = txn
      .get(sys_table_id::MAIL_CNAME_BASE, &shard, &handle, &proj)
      .await?
    else {
      continue;
    };
    let (base_domain, scope) = decode_row_ref_at(
      sys_table_id::MAIL_CNAME_BASE,
      shard.as_slice(),
      handle.as_slice(),
      buf.val(),
      &mut scratch,
      |row| {
        Ok((
          get_str(row, cols.base_domain_norm)?.to_owned(),
          get_u8(row, cols.scope)?,
        ))
      },
    )?;
    if !scope_allowed(Some(scope), candidate, tenant_id, None, had_row) {
      continue;
    }
    return Ok(Some(base_domain));
  }
  Ok(None)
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
  let mut scratch = RowScratch::new();
  Ok(Some(decode_row_ref_at(
    sys_table_id::MAIL_DKIM_KEY,
    shard.as_slice(),
    handle.as_slice(),
    buf.val(),
    &mut scratch,
    |row| {
      Ok(MailDkimKeyView {
        domain_id: get_u64(row, cols.domain_id)?,
        slot: get_u8(row, cols.slot)?,
        generation: get_u32(row, cols.generation)?,
        state: get_u8(row, cols.state)?,
        enc_key_ver: get_u8(row, cols.enc_key_ver)?,
        enc_secret: get_bytes(row, cols.enc_secret)?.to_vec(),
      })
    },
  )?))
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
  let mut scratch = RowScratch::new();
  Ok(Some(decode_row_ref_at(
    sys_table_id::MAIL_DOMAIN_CHECK,
    shard.as_slice(),
    handle.as_slice(),
    buf.val(),
    &mut scratch,
    |row| {
      Ok(VerifyDomainCheck {
        domain_id: get_u64(row, cols.domain_id)?,
        tenant_id: get_u64(row, cols.tenant_id)?,
        recv_verify_state: get_u8(row, cols.recv_verify_state)?,
        recv_gate_ok: get_bool(row, cols.recv_gate_ok)?,
        recv_fail_cnt: get_u16(row, cols.recv_fail_cnt)?,
        recv_grace_until_ms: get_u64(row, cols.recv_grace_until_ms)?,
        send_verify_state: get_u8(row, cols.send_verify_state)?,
        send_gate_ok: get_bool(row, cols.send_gate_ok)?,
        send_fail_cnt: get_u16(row, cols.send_fail_cnt)?,
        send_grace_until_ms: get_u64(row, cols.send_grace_until_ms)?,
        ownership_ok: get_bool(row, cols.ownership_ok)?,
        dkim_s1_ok: get_bool(row, cols.dkim_s1_ok)?,
        dkim_s2_ok: get_bool(row, cols.dkim_s2_ok)?,
        rp_ok: get_bool(row, cols.rp_ok)?,
        spf_ok: get_bool(row, cols.spf_ok)?,
        dmarc_ok: get_bool(row, cols.dmarc_ok)?,
        mx_ok: get_bool(row, cols.mx_ok)?,
        spf_lookup_cnt: get_u8(row, cols.spf_lookup_cnt)?,
        next_check_ms: get_u64(row, cols.next_check_ms)?,
        last_check_code: get_u16(row, cols.last_check_code)?,
        last_check_ms: get_u64(row, cols.last_check_ms)?,
        manual_window_start_ms: get_u64(row, cols.manual_window_start_ms)?,
        manual_refresh_cnt: get_u16(row, cols.manual_refresh_cnt)?,
        last_manual_refresh_ms: get_u64(row, cols.last_manual_refresh_ms)?,
        followup_remaining: get_u8(row, cols.followup_remaining)?,
        pending_since_ms: get_u64(row, cols.pending_since_ms)?,
        last_trigger_kind: get_u8(row, cols.last_trigger_kind)?,
        last_err_detail: get_str(row, cols.last_err_detail)?.to_owned(),
        lease_owner: get_u64(row, cols.lease_owner)?,
        lease_until_ms: get_u64(row, cols.lease_until_ms)?,
      })
    },
  )?))
}

pub(crate) async fn write_domain_check<T: RelTxn>(
  txn: &mut T,
  cols: &MailDomainCheckCols,
  tenant_id: TenantId,
  check: &VerifyDomainCheck,
) -> Result<()> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let handle = Handle::from_i64(check.domain_id as i64);
  let kv_key = static_row_aad_key(
    sys_table_id::MAIL_DOMAIN_CHECK,
    shard.as_slice(),
    handle.as_slice(),
  )?;
  let mut val = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut b = RowBuilder::new_with_aad(&mut val, aad);
  b.start_row(30);
  b.push_col(cols.domain_id, Datum::Uint8(check.domain_id))?;
  b.push_col(cols.tenant_id, Datum::Uint8(tenant_id.get()))?;
  b.push_col(
    cols.recv_verify_state,
    Datum::Uint1(check.recv_verify_state),
  )?;
  b.push_col(cols.recv_gate_ok, Datum::Bool(check.recv_gate_ok))?;
  b.push_col(cols.recv_fail_cnt, Datum::Uint2(check.recv_fail_cnt))?;
  b.push_col(
    cols.recv_grace_until_ms,
    Datum::Uint8(check.recv_grace_until_ms),
  )?;
  b.push_col(
    cols.send_verify_state,
    Datum::Uint1(check.send_verify_state),
  )?;
  b.push_col(cols.send_gate_ok, Datum::Bool(check.send_gate_ok))?;
  b.push_col(cols.send_fail_cnt, Datum::Uint2(check.send_fail_cnt))?;
  b.push_col(
    cols.send_grace_until_ms,
    Datum::Uint8(check.send_grace_until_ms),
  )?;
  b.push_col(cols.ownership_ok, Datum::Bool(check.ownership_ok))?;
  b.push_col(cols.dkim_s1_ok, Datum::Bool(check.dkim_s1_ok))?;
  b.push_col(cols.dkim_s2_ok, Datum::Bool(check.dkim_s2_ok))?;
  b.push_col(cols.rp_ok, Datum::Bool(check.rp_ok))?;
  b.push_col(cols.spf_ok, Datum::Bool(check.spf_ok))?;
  b.push_col(cols.dmarc_ok, Datum::Bool(check.dmarc_ok))?;
  b.push_col(cols.mx_ok, Datum::Bool(check.mx_ok))?;
  b.push_col(cols.spf_lookup_cnt, Datum::Uint1(check.spf_lookup_cnt))?;
  b.push_col(cols.next_check_ms, Datum::Uint8(check.next_check_ms))?;
  b.push_col(cols.last_check_code, Datum::Uint2(check.last_check_code))?;
  b.push_col(cols.last_check_ms, Datum::Uint8(check.last_check_ms))?;
  b.push_col(
    cols.manual_window_start_ms,
    Datum::Uint8(check.manual_window_start_ms),
  )?;
  b.push_col(
    cols.manual_refresh_cnt,
    Datum::Uint2(check.manual_refresh_cnt),
  )?;
  b.push_col(
    cols.last_manual_refresh_ms,
    Datum::Uint8(check.last_manual_refresh_ms),
  )?;
  b.push_col(
    cols.followup_remaining,
    Datum::Uint1(check.followup_remaining),
  )?;
  b.push_col(cols.pending_since_ms, Datum::Uint8(check.pending_since_ms))?;
  b.push_col(
    cols.last_trigger_kind,
    Datum::Uint1(check.last_trigger_kind),
  )?;
  b.push_col(cols.last_err_detail, Datum::Text(&check.last_err_detail))?;
  b.push_col(cols.lease_owner, Datum::Uint8(check.lease_owner))?;
  b.push_col(cols.lease_until_ms, Datum::Uint8(check.lease_until_ms))?;
  let bytes = RowBytes::new(handle.as_slice(), &val);
  txn
    .put(
      sys_table_id::MAIL_DOMAIN_CHECK,
      &shard,
      bytes,
      PutMode::Upsert,
    )
    .await?;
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
  // One scratch buffer decodes every row of the scan without per-row allocation.
  let mut scratch = RowScratch::new();
  let mut out = Vec::new();
  loop {
    let cnt = scan.next_batch(&mut batch, SCAN_BATCH_SIZE).await?;
    if cnt == 0 {
      break;
    }
    for raw in batch.iter() {
      let host = decode_row_ref_at(
        sys_table_id::MAIL_HOST_IP,
        raw.shard,
        raw.handle,
        raw.val,
        &mut scratch,
        |row| {
          let v6_prefix = get_opt_bytes(row, cols.v6_prefix)?
            .map(<[u8; 8]>::try_from)
            .transpose()
            .map_err(|_| RelErr::TypeMismatch(Box::from("malformed host v6_prefix")))?;
          Ok(MailHostIpView {
            host_id: get_u64(row, cols.host_id)?,
            host_name: get_str(row, cols.host_name)?.to_owned(),
            v6_prefix,
          })
        },
      )?;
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
  let mut scratch = RowScratch::new();
  let (health_state, v6_egress_ok, last_heartbeat_ms, last_self_check_ms) = match existing {
    Some(buf) => decode_row_ref_at(
      sys_table_id::MAIL_HOST_HEALTH,
      shard.as_slice(),
      handle.as_slice(),
      buf.val(),
      &mut scratch,
      |row| {
        Ok((
          get_u8(row, cols.health_state)?,
          get_bool(row, cols.v6_egress_ok)?,
          get_u64(row, cols.last_heartbeat_ms)?,
          get_u64(row, cols.last_self_check_ms)?,
        ))
      },
    )?,
    None => (0, false, 0, 0),
  };
  let kv_key = static_row_aad_key(
    sys_table_id::MAIL_HOST_HEALTH,
    shard.as_slice(),
    handle.as_slice(),
  )?;
  let mut val = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut b = RowBuilder::new_with_aad(&mut val, aad);
  b.start_row(8);
  b.push_col(cols.host_id, Datum::Uint8(host_id))?;
  b.push_col(cols.tenant_id, Datum::Uint8(TenantId::ROOT.get()))?;
  b.push_col(cols.health_state, Datum::Uint1(health_state))?;
  b.push_col(cols.v6_egress_ok, Datum::Bool(v6_egress_ok))?;
  b.push_col(cols.v6_ptr_ready, Datum::Bool(ok))?;
  b.push_col(cols.last_heartbeat_ms, Datum::Uint8(last_heartbeat_ms))?;
  b.push_col(cols.last_self_check_ms, Datum::Uint8(last_self_check_ms))?;
  b.push_col(cols.last_ptr_check_ms, Datum::Uint8(now_ms))?;
  let bytes = RowBytes::new(handle.as_slice(), &val);
  txn
    .put(
      sys_table_id::MAIL_HOST_HEALTH,
      &shard,
      bytes,
      PutMode::Upsert,
    )
    .await?;
  Ok(())
}

pub(crate) async fn claim_global_domain<T: RelTxn>(
  txn: &mut T,
  tenant_id: TenantId,
  domain_id: u64,
  domain_norm: &str,
) -> Result<bool> {
  let key = GlobalNameRowKey {
    kind: GLOBAL_NAME_KIND_MAIL_DOMAIN,
    engine_id: EngineId::MAIL.get(),
    name: domain_norm.to_owned(),
  };
  let slug_key = GlobalNameRowKey {
    kind: GLOBAL_NAME_KIND_MAIL_DOMAIN_ID,
    engine_id: EngineId::MAIL.get(),
    name: cname_slug(domain_id),
  };
  let mut inserted_name = false;
  let claimed = if let Some(existing) = GlobalNameRow::get(txn, &key).await? {
    existing.tenant_id == tenant_id.get() && existing.subject_id == domain_id
  } else {
    let row = GlobalNameRow {
      kind: GLOBAL_NAME_KIND_MAIL_DOMAIN,
      engine_id: EngineId::MAIL.get(),
      name: domain_norm.to_owned(),
      tenant_id: tenant_id.get(),
      subject_id: domain_id,
    };
    let row_key_parts = row.key();
    let handle = row_key_parts.to_handle().into_vec();
    let shard = ShardKey::empty();
    let kv_key = static_row_aad_key(GlobalNameRow::TABLE, shard.as_slice(), handle.as_slice())?;
    let mut val = Vec::new();
    let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
    let mut builder = RowBuilder::new_with_aad(&mut val, aad);
    row.encode(&mut builder)?;
    match txn
      .put(
        GlobalNameRow::TABLE,
        &ShardKey::empty(),
        RowBytes::new(&handle, &val),
        PutMode::Insert,
      )
      .await
    {
      Ok(()) => {
        inserted_name = true;
        true
      }
      Err(RelErr::AlreadyExists(_)) => {
        if let Some(existing) = GlobalNameRow::get(txn, &key).await? {
          existing.tenant_id == tenant_id.get() && existing.subject_id == domain_id
        } else {
          false
        }
      }
      Err(err) => return Err(err.into()),
    }
  };
  if !claimed {
    return Ok(false);
  }
  let slug_claimed = if let Some(existing) = GlobalNameRow::get(txn, &slug_key).await? {
    existing.tenant_id == tenant_id.get() && existing.subject_id == domain_id
  } else {
    let id_row = GlobalNameRow {
      kind: GLOBAL_NAME_KIND_MAIL_DOMAIN_ID,
      engine_id: EngineId::MAIL.get(),
      name: cname_slug(domain_id),
      tenant_id: tenant_id.get(),
      subject_id: domain_id,
    };
    let id_handle = id_row.key().to_handle().into_vec();
    let shard = ShardKey::empty();
    let kv_key = static_row_aad_key(GlobalNameRow::TABLE, shard.as_slice(), id_handle.as_slice())?;
    let mut id_val = Vec::new();
    let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
    let mut builder = RowBuilder::new_with_aad(&mut id_val, aad);
    id_row.encode(&mut builder)?;
    match txn
      .put(
        GlobalNameRow::TABLE,
        &ShardKey::empty(),
        RowBytes::new(&id_handle, &id_val),
        PutMode::Insert,
      )
      .await
    {
      Ok(()) => true,
      Err(RelErr::AlreadyExists(_)) => {
        if let Some(existing) = GlobalNameRow::get(txn, &slug_key).await? {
          existing.tenant_id == tenant_id.get() && existing.subject_id == domain_id
        } else {
          false
        }
      }
      Err(err) => return Err(err.into()),
    }
  };
  if !slug_claimed {
    if inserted_name {
      GlobalNameRow::remove(txn, &key).await?;
    }
    return Ok(false);
  }
  Ok(true)
}
