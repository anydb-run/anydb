//! Dynamic `TableSchema` column maps and row codecs for `mail.*` PG control-plane views
//! and SQL operations without adding a compile-time dependency on `anydb_mail_core`.

use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  Handle, PutMode, RelCatalog, RelErr, RelResult, RowBuilder, RowBytes, RowKeyAad, ShardKey,
  TableSchema, decode_row_ref_with_aad, get_bool, get_bytes, get_str, get_u8, get_u16, get_u32,
  get_u64,
  ordkey::{encode_bytes, encode_u8_arr, encode_u32_arr, encode_u64_arr},
  static_row_aad_key,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{ColId, Datum, DecodedRow, KeyspaceId, RowScratch, TableId};
use anydb_store::{KvRelEngine, KvRelTable, SqlTxn};

use super::mail_views::verify_queue_bucket;

/// Decodes a static row after verifying checksum bound to its physical location.
pub(crate) fn decode_row_ref_at<'a, T>(
  schema: &TableSchema,
  shard: &ShardKey,
  handle: impl AsRef<[u8]>,
  raw: &'a [u8],
  scratch: &'a mut RowScratch,
  f: impl FnOnce(&DecodedRow<'a>) -> RelResult<T>,
) -> RelResult<T> {
  let kv_key = static_row_aad_key(schema.table_id, shard.as_slice(), handle.as_ref())?;
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  decode_row_ref_with_aad(raw, scratch, aad, f)
}

pub(crate) const SCAN_BATCH: usize = 256;

pub(super) fn find_col(schema: &TableSchema, name: &str) -> RelResult<ColId> {
  schema
    .col_li
    .iter()
    .find(|col| col.name == name)
    .map(|col| col.col_id)
    .ok_or_else(|| {
      RelErr::TypeMismatch(Box::from(format!(
        "missing column {}.{}",
        schema.name, name
      )))
    })
}

pub(super) fn opt_u64(row: &DecodedRow<'_>, col: ColId) -> RelResult<Option<u64>> {
  match row.get(col) {
    None | Some(Datum::Null) => Ok(None),
    Some(Datum::Uint8(v)) => Ok(Some(v)),
    _ => Err(RelErr::TypeMismatch(Box::from("expected optional u64"))),
  }
}

pub(super) fn opt_u16(row: &DecodedRow<'_>, col: ColId) -> RelResult<Option<u16>> {
  match row.get(col) {
    None | Some(Datum::Null) => Ok(None),
    Some(Datum::Uint2(v)) => Ok(Some(v)),
    _ => Err(RelErr::TypeMismatch(Box::from("expected optional u16"))),
  }
}

pub(super) fn req_i16(row: &DecodedRow<'_>, col: ColId) -> RelResult<i16> {
  match row.get(col) {
    Some(Datum::Int2(v)) => Ok(v),
    _ => Err(RelErr::TypeMismatch(Box::from("expected i16"))),
  }
}

pub(super) fn req_i64(row: &DecodedRow<'_>, col: ColId) -> RelResult<i64> {
  match row.get(col) {
    Some(Datum::Int8(v)) => Ok(v),
    _ => Err(RelErr::TypeMismatch(Box::from("expected i64"))),
  }
}

pub(crate) fn schema_required<B: KvStore + Clone>(
  rel: &KvRelEngine<B>,
  table_id: TableId,
) -> RelResult<&'static TableSchema> {
  rel.static_schema(table_id).ok_or_else(|| {
    RelErr::NotFound(Box::from(format!(
      "mail static table id {} is not registered",
      table_id.get()
    )))
  })
}

pub(crate) async fn get_by_handle<B: KvStore>(
  table: &KvRelTable,
  txn: &mut SqlTxn<B>,
  shard: &ShardKey,
  handle: &Handle,
) -> RelResult<Option<Vec<u8>>> {
  let mut start = handle.as_slice().to_vec();
  let rows = table.scan_sql(txn, shard, &mut start, 1).await?;
  let Some((found, val)) = rows.into_iter().next() else {
    return Ok(None);
  };
  if found.as_slice() == handle.as_slice() {
    Ok(Some(val))
  } else {
    Ok(None)
  }
}

pub(crate) async fn scan_all_in_shard<B: KvStore>(
  table: &KvRelTable,
  txn: &mut SqlTxn<B>,
  shard: &ShardKey,
  primary: bool,
) -> RelResult<Vec<(Vec<u8>, Vec<u8>)>> {
  let mut start = Vec::new();
  let mut out = Vec::new();
  loop {
    let batch = if primary {
      table
        .scan_sql_primary(txn, shard, &mut start, SCAN_BATCH)
        .await?
    } else {
      table.scan_sql(txn, shard, &mut start, SCAN_BATCH).await?
    };
    out.extend(batch);
    if start.is_empty() {
      break;
    }
  }
  Ok(out)
}

pub(crate) fn alloc_handle(category: u8) -> Handle {
  Handle::from(encode_u8_arr(category).to_vec())
}

pub(crate) fn route_rule_handle(domain_id: u64, priority: u32, rule_id: u64) -> Handle {
  let mut buf = Vec::with_capacity(20);
  buf.extend_from_slice(&encode_u64_arr(domain_id));
  buf.extend_from_slice(&encode_u32_arr(priority));
  buf.extend_from_slice(&encode_u64_arr(rule_id));
  Handle::from(buf)
}

pub(crate) fn forward_dest_handle(dest_norm: &str) -> Handle {
  let mut buf = Vec::with_capacity(dest_norm.len() + 2);
  encode_bytes(dest_norm.as_bytes(), &mut buf);
  Handle::from(buf)
}

pub(crate) fn forward_token_handle(token_hash: &[u8]) -> Handle {
  let mut buf = Vec::with_capacity(token_hash.len() + 2);
  encode_bytes(token_hash, &mut buf);
  Handle::from(buf)
}

pub(crate) fn quota_member_handle(member_kind: u8, member_id: u64) -> Handle {
  let mut buf = Vec::with_capacity(9);
  buf.extend_from_slice(&encode_u8_arr(member_kind));
  buf.extend_from_slice(&encode_u64_arr(member_id));
  Handle::from(buf)
}

pub(crate) fn daily_quota_handle(scope_kind: u8, scope_id: u64) -> Handle {
  let mut buf = Vec::with_capacity(9);
  buf.extend_from_slice(&encode_u8_arr(scope_kind));
  buf.extend_from_slice(&encode_u64_arr(scope_id));
  Handle::from(buf)
}

pub(crate) fn suppression_handle(account_id: u64, rcpt_norm: &str) -> Handle {
  let mut buf = Vec::with_capacity(10 + rcpt_norm.len());
  buf.extend_from_slice(&encode_u64_arr(account_id));
  encode_bytes(rcpt_norm.as_bytes(), &mut buf);
  Handle::from(buf)
}

pub(crate) fn verify_queue_handle(due_ms: u64, tenant_id: u64, domain_id: u64) -> Handle {
  let mut buf = Vec::with_capacity(24);
  buf.extend_from_slice(&encode_u64_arr(due_ms));
  buf.extend_from_slice(&encode_u64_arr(tenant_id));
  buf.extend_from_slice(&encode_u64_arr(domain_id));
  Handle::from(buf)
}

/// Synchronizes `mail_verify_queue` (57) inside `txn` when `next_check_ms` transitions.
pub(crate) async fn sync_verify_queue_in_txn<B: KvStore + Clone>(
  rel: &KvRelEngine<B>,
  txn: &mut SqlTxn<B>,
  tenant_id: u64,
  domain_id: u64,
  old_due_ms: u64,
  new_due_ms: u64,
) -> RelResult<()> {
  if old_due_ms == new_due_ms {
    return Ok(());
  }
  let Some(schema) = rel.static_schema(sys_table_id::MAIL_VERIFY_QUEUE) else {
    return Ok(());
  };
  let mut table = rel.table_handle(sys_table_id::MAIL_VERIFY_QUEUE)?;
  let bucket_id = verify_queue_bucket(domain_id);
  let shard = ShardKey::new(encode_u8_arr(bucket_id).to_vec());
  if old_due_ms > 0 {
    let old_handle = verify_queue_handle(old_due_ms, tenant_id, domain_id);
    match table.delete_sql(txn, &shard, old_handle.as_slice()).await {
      Ok(()) | Err(RelErr::NotFound(_)) => {}
      Err(err) => return Err(err),
    }
  }
  if new_due_ms > 0 {
    let c_bucket = find_col(schema, "bucket_id")?;
    let c_due = find_col(schema, "due_ms")?;
    let c_tid = find_col(schema, "tenant_id")?;
    let c_did = find_col(schema, "domain_id")?;
    let handle = verify_queue_handle(new_due_ms, tenant_id, domain_id);
    let mut val = Vec::new();
    let aad_key = static_row_aad_key(schema.table_id, shard.as_slice(), handle.as_slice())?;
    let mut b = RowBuilder::new_with_aad(&mut val, RowKeyAad::new(KeyspaceId::default(), &aad_key));
    b.start_row(4);
    b.push_col(c_bucket, Datum::Uint1(bucket_id))?;
    b.push_col(c_due, Datum::Uint8(new_due_ms))?;
    b.push_col(c_tid, Datum::Uint8(tenant_id))?;
    b.push_col(c_did, Datum::Uint8(domain_id))?;
    table
      .put_sql(
        txn,
        &shard,
        RowBytes::new(handle.as_slice(), &val),
        PutMode::Upsert,
      )
      .await?;
  }
  Ok(())
}

#[derive(Debug, Clone)]
pub(crate) struct MailDomainRow {
  pub(crate) domain_id: u64,
  pub(crate) tenant_id: u64,
  pub(crate) domain_norm: String,
  pub(crate) cname_base_id: u64,
  pub(crate) verify_token: Vec<u8>,
  pub(crate) ipv4_pool_id: u64,
  pub(crate) preferred_host_id: Option<u64>,
  pub(crate) user_send_enabled: bool,
  pub(crate) user_recv_enabled: bool,
  pub(crate) bind_mode: u8,
  pub(crate) dns_manage_mode: u8,
  pub(crate) default_forward_base_id: u64,
  pub(crate) quota_group_id: u64,
  pub(crate) daily_send_quota: u32,
  pub(crate) created_ms: u64,
  pub(crate) updated_ms: u64,
}

impl MailDomainRow {
  pub(crate) fn decode(
    schema: &TableSchema,
    shard: &ShardKey,
    handle: impl AsRef<[u8]>,
    raw: &[u8],
  ) -> RelResult<Self> {
    let mut s = RowScratch::new();
    decode_row_ref_at(schema, shard, handle, raw, &mut s, |r| {
      Ok(Self {
        domain_id: get_u64(r, find_col(schema, "domain_id")?)?,
        tenant_id: get_u64(r, find_col(schema, "tenant_id")?)?,
        domain_norm: get_str(r, find_col(schema, "domain_norm")?)?.to_owned(),
        cname_base_id: get_u64(r, find_col(schema, "cname_base_id")?)?,
        verify_token: get_bytes(r, find_col(schema, "verify_token")?)?.to_vec(),
        ipv4_pool_id: get_u64(r, find_col(schema, "ipv4_pool_id")?)?,
        preferred_host_id: opt_u64(r, find_col(schema, "preferred_host_id")?)?,
        user_send_enabled: get_bool(r, find_col(schema, "user_send_enabled")?)?,
        user_recv_enabled: get_bool(r, find_col(schema, "user_recv_enabled")?)?,
        bind_mode: get_u8(r, find_col(schema, "bind_mode")?)?,
        dns_manage_mode: get_u8(r, find_col(schema, "dns_manage_mode")?)?,
        default_forward_base_id: get_u64(r, find_col(schema, "default_forward_base_id")?)?,
        quota_group_id: get_u64(r, find_col(schema, "quota_group_id")?)?,
        daily_send_quota: get_u32(r, find_col(schema, "daily_send_quota")?)?,
        created_ms: get_u64(r, find_col(schema, "created_ms")?)?,
        updated_ms: get_u64(r, find_col(schema, "updated_ms")?)?,
      })
    })
  }

  pub(crate) fn encode(
    &self,
    schema: &TableSchema,
    shard: &[u8],
    handle: &[u8],
  ) -> RelResult<Vec<u8>> {
    let mut buf = Vec::new();
    let aad_key = static_row_aad_key(schema.table_id, shard, handle)?;
    let mut b = RowBuilder::new_with_aad(&mut buf, RowKeyAad::new(KeyspaceId::default(), &aad_key));
    b.start_row(16);
    b.push_col(find_col(schema, "domain_id")?, Datum::Uint8(self.domain_id))?;
    b.push_col(find_col(schema, "tenant_id")?, Datum::Uint8(self.tenant_id))?;
    b.push_col(
      find_col(schema, "domain_norm")?,
      Datum::Text(&self.domain_norm),
    )?;
    b.push_col(
      find_col(schema, "cname_base_id")?,
      Datum::Uint8(self.cname_base_id),
    )?;
    b.push_col(
      find_col(schema, "verify_token")?,
      Datum::Bytea(&self.verify_token),
    )?;
    b.push_col(
      find_col(schema, "ipv4_pool_id")?,
      Datum::Uint8(self.ipv4_pool_id),
    )?;
    b.push_col(
      find_col(schema, "preferred_host_id")?,
      self.preferred_host_id.map_or(Datum::Null, Datum::Uint8),
    )?;
    b.push_col(
      find_col(schema, "user_send_enabled")?,
      Datum::Bool(self.user_send_enabled),
    )?;
    b.push_col(
      find_col(schema, "user_recv_enabled")?,
      Datum::Bool(self.user_recv_enabled),
    )?;
    b.push_col(find_col(schema, "bind_mode")?, Datum::Uint1(self.bind_mode))?;
    b.push_col(
      find_col(schema, "dns_manage_mode")?,
      Datum::Uint1(self.dns_manage_mode),
    )?;
    b.push_col(
      find_col(schema, "default_forward_base_id")?,
      Datum::Uint8(self.default_forward_base_id),
    )?;
    b.push_col(
      find_col(schema, "quota_group_id")?,
      Datum::Uint8(self.quota_group_id),
    )?;
    b.push_col(
      find_col(schema, "daily_send_quota")?,
      Datum::Uint4(self.daily_send_quota),
    )?;
    b.push_col(
      find_col(schema, "created_ms")?,
      Datum::Uint8(self.created_ms),
    )?;
    b.push_col(
      find_col(schema, "updated_ms")?,
      Datum::Uint8(self.updated_ms),
    )?;
    Ok(buf)
  }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct MailDomainCheckRow {
  pub(crate) domain_id: u64,
  pub(crate) tenant_id: u64,
  pub(crate) recv_verify_state: u8,
  pub(crate) recv_gate_ok: bool,
  pub(crate) recv_fail_cnt: u16,
  pub(crate) recv_grace_until_ms: u64,
  pub(crate) send_verify_state: u8,
  pub(crate) send_gate_ok: bool,
  pub(crate) send_fail_cnt: u16,
  pub(crate) send_grace_until_ms: u64,
  pub(crate) ownership_ok: bool,
  pub(crate) dkim_s1_ok: bool,
  pub(crate) dkim_s2_ok: bool,
  pub(crate) rp_ok: bool,
  pub(crate) spf_ok: bool,
  pub(crate) dmarc_ok: bool,
  pub(crate) mx_ok: bool,
  pub(crate) spf_lookup_cnt: u8,
  pub(crate) next_check_ms: u64,
  pub(crate) last_check_code: u16,
  pub(crate) last_check_ms: u64,
  pub(crate) manual_window_start_ms: u64,
  pub(crate) manual_refresh_cnt: u16,
  pub(crate) last_manual_refresh_ms: u64,
  pub(crate) followup_remaining: u8,
  pub(crate) pending_since_ms: u64,
  pub(crate) last_trigger_kind: u8,
  pub(crate) last_err_detail: String,
  pub(crate) lease_owner: u64,
  pub(crate) lease_until_ms: u64,
}

impl MailDomainCheckRow {
  pub(crate) fn decode(
    schema: &TableSchema,
    shard: &ShardKey,
    handle: impl AsRef<[u8]>,
    raw: &[u8],
  ) -> RelResult<Self> {
    let mut s = RowScratch::new();
    decode_row_ref_at(schema, shard, handle, raw, &mut s, |r| {
      Ok(Self {
        domain_id: get_u64(r, find_col(schema, "domain_id")?)?,
        tenant_id: get_u64(r, find_col(schema, "tenant_id")?)?,
        recv_verify_state: get_u8(r, find_col(schema, "recv_verify_state")?)?,
        recv_gate_ok: get_bool(r, find_col(schema, "recv_gate_ok")?)?,
        recv_fail_cnt: get_u16(r, find_col(schema, "recv_fail_cnt")?)?,
        recv_grace_until_ms: get_u64(r, find_col(schema, "recv_grace_until_ms")?)?,
        send_verify_state: get_u8(r, find_col(schema, "send_verify_state")?)?,
        send_gate_ok: get_bool(r, find_col(schema, "send_gate_ok")?)?,
        send_fail_cnt: get_u16(r, find_col(schema, "send_fail_cnt")?)?,
        send_grace_until_ms: get_u64(r, find_col(schema, "send_grace_until_ms")?)?,
        ownership_ok: get_bool(r, find_col(schema, "ownership_ok")?)?,
        dkim_s1_ok: get_bool(r, find_col(schema, "dkim_s1_ok")?)?,
        dkim_s2_ok: get_bool(r, find_col(schema, "dkim_s2_ok")?)?,
        rp_ok: get_bool(r, find_col(schema, "rp_ok")?)?,
        spf_ok: get_bool(r, find_col(schema, "spf_ok")?)?,
        dmarc_ok: get_bool(r, find_col(schema, "dmarc_ok")?)?,
        mx_ok: get_bool(r, find_col(schema, "mx_ok")?)?,
        spf_lookup_cnt: get_u8(r, find_col(schema, "spf_lookup_cnt")?)?,
        next_check_ms: get_u64(r, find_col(schema, "next_check_ms")?)?,
        last_check_code: get_u16(r, find_col(schema, "last_check_code")?)?,
        last_check_ms: get_u64(r, find_col(schema, "last_check_ms")?)?,
        manual_window_start_ms: get_u64(r, find_col(schema, "manual_window_start_ms")?)?,
        manual_refresh_cnt: get_u16(r, find_col(schema, "manual_refresh_cnt")?)?,
        last_manual_refresh_ms: get_u64(r, find_col(schema, "last_manual_refresh_ms")?)?,
        followup_remaining: get_u8(r, find_col(schema, "followup_remaining")?)?,
        pending_since_ms: get_u64(r, find_col(schema, "pending_since_ms")?)?,
        last_trigger_kind: get_u8(r, find_col(schema, "last_trigger_kind")?)?,
        last_err_detail: get_str(r, find_col(schema, "last_err_detail")?)?.to_owned(),
        lease_owner: get_u64(r, find_col(schema, "lease_owner")?)?,
        lease_until_ms: get_u64(r, find_col(schema, "lease_until_ms")?)?,
      })
    })
  }

  pub(crate) fn encode(
    &self,
    schema: &TableSchema,
    shard: &[u8],
    handle: &[u8],
  ) -> RelResult<Vec<u8>> {
    let mut buf = Vec::new();
    let aad_key = static_row_aad_key(schema.table_id, shard, handle)?;
    let mut b = RowBuilder::new_with_aad(&mut buf, RowKeyAad::new(KeyspaceId::default(), &aad_key));
    b.start_row(30);
    b.push_col(find_col(schema, "domain_id")?, Datum::Uint8(self.domain_id))?;
    b.push_col(find_col(schema, "tenant_id")?, Datum::Uint8(self.tenant_id))?;
    b.push_col(
      find_col(schema, "recv_verify_state")?,
      Datum::Uint1(self.recv_verify_state),
    )?;
    b.push_col(
      find_col(schema, "recv_gate_ok")?,
      Datum::Bool(self.recv_gate_ok),
    )?;
    b.push_col(
      find_col(schema, "recv_fail_cnt")?,
      Datum::Uint2(self.recv_fail_cnt),
    )?;
    b.push_col(
      find_col(schema, "recv_grace_until_ms")?,
      Datum::Uint8(self.recv_grace_until_ms),
    )?;
    b.push_col(
      find_col(schema, "send_verify_state")?,
      Datum::Uint1(self.send_verify_state),
    )?;
    b.push_col(
      find_col(schema, "send_gate_ok")?,
      Datum::Bool(self.send_gate_ok),
    )?;
    b.push_col(
      find_col(schema, "send_fail_cnt")?,
      Datum::Uint2(self.send_fail_cnt),
    )?;
    b.push_col(
      find_col(schema, "send_grace_until_ms")?,
      Datum::Uint8(self.send_grace_until_ms),
    )?;
    b.push_col(
      find_col(schema, "ownership_ok")?,
      Datum::Bool(self.ownership_ok),
    )?;
    b.push_col(
      find_col(schema, "dkim_s1_ok")?,
      Datum::Bool(self.dkim_s1_ok),
    )?;
    b.push_col(
      find_col(schema, "dkim_s2_ok")?,
      Datum::Bool(self.dkim_s2_ok),
    )?;
    b.push_col(find_col(schema, "rp_ok")?, Datum::Bool(self.rp_ok))?;
    b.push_col(find_col(schema, "spf_ok")?, Datum::Bool(self.spf_ok))?;
    b.push_col(find_col(schema, "dmarc_ok")?, Datum::Bool(self.dmarc_ok))?;
    b.push_col(find_col(schema, "mx_ok")?, Datum::Bool(self.mx_ok))?;
    b.push_col(
      find_col(schema, "spf_lookup_cnt")?,
      Datum::Uint1(self.spf_lookup_cnt),
    )?;
    b.push_col(
      find_col(schema, "next_check_ms")?,
      Datum::Uint8(self.next_check_ms),
    )?;
    b.push_col(
      find_col(schema, "last_check_code")?,
      Datum::Uint2(self.last_check_code),
    )?;
    b.push_col(
      find_col(schema, "last_check_ms")?,
      Datum::Uint8(self.last_check_ms),
    )?;
    b.push_col(
      find_col(schema, "manual_window_start_ms")?,
      Datum::Uint8(self.manual_window_start_ms),
    )?;
    b.push_col(
      find_col(schema, "manual_refresh_cnt")?,
      Datum::Uint2(self.manual_refresh_cnt),
    )?;
    b.push_col(
      find_col(schema, "last_manual_refresh_ms")?,
      Datum::Uint8(self.last_manual_refresh_ms),
    )?;
    b.push_col(
      find_col(schema, "followup_remaining")?,
      Datum::Uint1(self.followup_remaining),
    )?;
    b.push_col(
      find_col(schema, "pending_since_ms")?,
      Datum::Uint8(self.pending_since_ms),
    )?;
    b.push_col(
      find_col(schema, "last_trigger_kind")?,
      Datum::Uint1(self.last_trigger_kind),
    )?;
    b.push_col(
      find_col(schema, "last_err_detail")?,
      Datum::Text(&self.last_err_detail),
    )?;
    b.push_col(
      find_col(schema, "lease_owner")?,
      Datum::Uint8(self.lease_owner),
    )?;
    b.push_col(
      find_col(schema, "lease_until_ms")?,
      Datum::Uint8(self.lease_until_ms),
    )?;
    Ok(buf)
  }
}

#[derive(Debug, Clone)]
pub(crate) struct MailRouteRuleRow {
  pub(crate) domain_id: u64,
  pub(crate) priority: u32,
  pub(crate) rule_id: u64,
  pub(crate) tenant_id: u64,
  pub(crate) match_kind: u8,
  pub(crate) match_pattern: String,
  pub(crate) action: u8,
  pub(crate) action_target: String,
  pub(crate) stop_on_match: bool,
  pub(crate) enabled: bool,
}

impl MailRouteRuleRow {
  pub(crate) fn decode(
    schema: &TableSchema,
    shard: &ShardKey,
    handle: impl AsRef<[u8]>,
    raw: &[u8],
  ) -> RelResult<Self> {
    let mut s = RowScratch::new();
    decode_row_ref_at(schema, shard, handle, raw, &mut s, |r| {
      Ok(Self {
        domain_id: get_u64(r, find_col(schema, "domain_id")?)?,
        priority: get_u32(r, find_col(schema, "priority")?)?,
        rule_id: get_u64(r, find_col(schema, "rule_id")?)?,
        tenant_id: get_u64(r, find_col(schema, "tenant_id")?)?,
        match_kind: get_u8(r, find_col(schema, "match_kind")?)?,
        match_pattern: get_str(r, find_col(schema, "match_pattern")?)?.to_owned(),
        action: get_u8(r, find_col(schema, "action")?)?,
        action_target: get_str(r, find_col(schema, "action_target")?)?.to_owned(),
        stop_on_match: get_bool(r, find_col(schema, "stop_on_match")?)?,
        enabled: get_bool(r, find_col(schema, "enabled")?)?,
      })
    })
  }

  pub(crate) fn encode(
    &self,
    schema: &TableSchema,
    shard: &[u8],
    handle: &[u8],
  ) -> RelResult<Vec<u8>> {
    let mut buf = Vec::new();
    let aad_key = static_row_aad_key(schema.table_id, shard, handle)?;
    let mut b = RowBuilder::new_with_aad(&mut buf, RowKeyAad::new(KeyspaceId::default(), &aad_key));
    b.start_row(10);
    b.push_col(find_col(schema, "domain_id")?, Datum::Uint8(self.domain_id))?;
    b.push_col(find_col(schema, "priority")?, Datum::Uint4(self.priority))?;
    b.push_col(find_col(schema, "rule_id")?, Datum::Uint8(self.rule_id))?;
    b.push_col(find_col(schema, "tenant_id")?, Datum::Uint8(self.tenant_id))?;
    b.push_col(
      find_col(schema, "match_kind")?,
      Datum::Uint1(self.match_kind),
    )?;
    b.push_col(
      find_col(schema, "match_pattern")?,
      Datum::Text(&self.match_pattern),
    )?;
    b.push_col(find_col(schema, "action")?, Datum::Uint1(self.action))?;
    b.push_col(
      find_col(schema, "action_target")?,
      Datum::Text(&self.action_target),
    )?;
    b.push_col(
      find_col(schema, "stop_on_match")?,
      Datum::Bool(self.stop_on_match),
    )?;
    b.push_col(find_col(schema, "enabled")?, Datum::Bool(self.enabled))?;
    Ok(buf)
  }
}

mod records;
pub(crate) use records::*;
