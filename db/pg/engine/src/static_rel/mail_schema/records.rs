//! Additional row decoders and encoders for mail control-plane views and operations.

use anydb_spi_rel::{
  RelResult, RowBuilder, RowKeyAad, ShardKey, TableSchema, get_bool, get_bytes, get_str, get_u8,
  get_u16, get_u32, get_u64, static_row_aad_key,
};
use anydb_spi_type::{Datum, KeyspaceId, RowScratch};

use super::{decode_row_ref_at, find_col, opt_u16, opt_u64, req_i16, req_i64};

pub(crate) struct MailForwardDestRow {
  pub(crate) tenant_id: u64,
  pub(crate) dest_norm: String,
  pub(crate) dest_id: u64,
  pub(crate) verify_token_hash: Vec<u8>,
  pub(crate) verify_state: u8,
  pub(crate) token_expires_ms: u64,
  pub(crate) verify_outbox_id: u64,
  pub(crate) resend_window_start_ms: u64,
  pub(crate) resend_cnt: u32,
  pub(crate) last_sent_ms: u64,
  pub(crate) verified_ms: u64,
  pub(crate) verified_ip: String,
  pub(crate) revoked_reason: u8,
  pub(crate) optout_cooldown_until_ms: u64,
  pub(crate) admin_bypass: bool,
  pub(crate) created_ms: u64,
  pub(crate) updated_ms: u64,
}

impl MailForwardDestRow {
  pub(crate) fn decode(
    schema: &TableSchema,
    shard: &ShardKey,
    handle: impl AsRef<[u8]>,
    raw: &[u8],
  ) -> RelResult<Self> {
    let mut s = RowScratch::new();
    decode_row_ref_at(schema, shard, handle, raw, &mut s, |r| {
      Ok(Self {
        tenant_id: get_u64(r, find_col(schema, "tenant_id")?)?,
        dest_norm: get_str(r, find_col(schema, "dest_norm")?)?.to_owned(),
        dest_id: get_u64(r, find_col(schema, "dest_id")?)?,
        verify_token_hash: get_bytes(r, find_col(schema, "verify_token_hash")?)?.to_vec(),
        verify_state: get_u8(r, find_col(schema, "verify_state")?)?,
        token_expires_ms: get_u64(r, find_col(schema, "token_expires_ms")?)?,
        verify_outbox_id: get_u64(r, find_col(schema, "verify_outbox_id")?)?,
        resend_window_start_ms: get_u64(r, find_col(schema, "resend_window_start_ms")?)?,
        resend_cnt: get_u32(r, find_col(schema, "resend_cnt")?)?,
        last_sent_ms: get_u64(r, find_col(schema, "last_sent_ms")?)?,
        verified_ms: get_u64(r, find_col(schema, "verified_ms")?)?,
        verified_ip: get_str(r, find_col(schema, "verified_ip")?)?.to_owned(),
        revoked_reason: get_u8(r, find_col(schema, "revoked_reason")?)?,
        optout_cooldown_until_ms: get_u64(r, find_col(schema, "optout_cooldown_until_ms")?)?,
        admin_bypass: get_bool(r, find_col(schema, "admin_bypass")?)?,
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
    b.start_row(17);
    b.push_col(find_col(schema, "tenant_id")?, Datum::Uint8(self.tenant_id))?;
    b.push_col(find_col(schema, "dest_norm")?, Datum::Text(&self.dest_norm))?;
    b.push_col(find_col(schema, "dest_id")?, Datum::Uint8(self.dest_id))?;
    b.push_col(
      find_col(schema, "verify_token_hash")?,
      Datum::Bytea(&self.verify_token_hash),
    )?;
    b.push_col(
      find_col(schema, "verify_state")?,
      Datum::Uint1(self.verify_state),
    )?;
    b.push_col(
      find_col(schema, "token_expires_ms")?,
      Datum::Uint8(self.token_expires_ms),
    )?;
    b.push_col(
      find_col(schema, "verify_outbox_id")?,
      Datum::Uint8(self.verify_outbox_id),
    )?;
    b.push_col(
      find_col(schema, "resend_window_start_ms")?,
      Datum::Uint8(self.resend_window_start_ms),
    )?;
    b.push_col(
      find_col(schema, "resend_cnt")?,
      Datum::Uint4(self.resend_cnt),
    )?;
    b.push_col(
      find_col(schema, "last_sent_ms")?,
      Datum::Uint8(self.last_sent_ms),
    )?;
    b.push_col(
      find_col(schema, "verified_ms")?,
      Datum::Uint8(self.verified_ms),
    )?;
    b.push_col(
      find_col(schema, "verified_ip")?,
      Datum::Text(&self.verified_ip),
    )?;
    b.push_col(
      find_col(schema, "revoked_reason")?,
      Datum::Uint1(self.revoked_reason),
    )?;
    b.push_col(
      find_col(schema, "optout_cooldown_until_ms")?,
      Datum::Uint8(self.optout_cooldown_until_ms),
    )?;
    b.push_col(
      find_col(schema, "admin_bypass")?,
      Datum::Bool(self.admin_bypass),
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

#[derive(Debug, Clone)]
pub(crate) struct MailQuotaGroupRow {
  pub(crate) tenant_id: u64,
  pub(crate) group_id: u64,
  pub(crate) group_name: String,
  pub(crate) daily_send_limit: u32,
  pub(crate) daily_send_byte_limit: u64,
  pub(crate) daily_forward_limit: u32,
  pub(crate) burst_per_min: u32,
  pub(crate) reset_tz_offset_min: i16,
  pub(crate) enabled: bool,
  pub(crate) created_ms: u64,
  pub(crate) updated_ms: u64,
}

impl MailQuotaGroupRow {
  pub(crate) fn decode(
    schema: &TableSchema,
    shard: &ShardKey,
    handle: impl AsRef<[u8]>,
    raw: &[u8],
  ) -> RelResult<Self> {
    let mut s = RowScratch::new();
    decode_row_ref_at(schema, shard, handle, raw, &mut s, |r| {
      Ok(Self {
        tenant_id: get_u64(r, find_col(schema, "tenant_id")?)?,
        group_id: get_u64(r, find_col(schema, "group_id")?)?,
        group_name: get_str(r, find_col(schema, "group_name")?)?.to_owned(),
        daily_send_limit: get_u32(r, find_col(schema, "daily_send_limit")?)?,
        daily_send_byte_limit: get_u64(r, find_col(schema, "daily_send_byte_limit")?)?,
        daily_forward_limit: get_u32(r, find_col(schema, "daily_forward_limit")?)?,
        burst_per_min: get_u32(r, find_col(schema, "burst_per_min")?)?,
        reset_tz_offset_min: req_i16(r, find_col(schema, "reset_tz_offset_min")?)?,
        enabled: get_bool(r, find_col(schema, "enabled")?)?,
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
    b.start_row(11);
    b.push_col(find_col(schema, "tenant_id")?, Datum::Uint8(self.tenant_id))?;
    b.push_col(find_col(schema, "group_id")?, Datum::Uint8(self.group_id))?;
    b.push_col(
      find_col(schema, "group_name")?,
      Datum::Text(&self.group_name),
    )?;
    b.push_col(
      find_col(schema, "daily_send_limit")?,
      Datum::Uint4(self.daily_send_limit),
    )?;
    b.push_col(
      find_col(schema, "daily_send_byte_limit")?,
      Datum::Uint8(self.daily_send_byte_limit),
    )?;
    b.push_col(
      find_col(schema, "daily_forward_limit")?,
      Datum::Uint4(self.daily_forward_limit),
    )?;
    b.push_col(
      find_col(schema, "burst_per_min")?,
      Datum::Uint4(self.burst_per_min),
    )?;
    b.push_col(
      find_col(schema, "reset_tz_offset_min")?,
      Datum::Int2(self.reset_tz_offset_min),
    )?;
    b.push_col(find_col(schema, "enabled")?, Datum::Bool(self.enabled))?;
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

#[derive(Debug, Clone)]
pub(crate) struct MailDailyQuotaRow {
  pub(crate) tenant_id: u64,
  pub(crate) scope_kind: u8,
  pub(crate) scope_id: u64,
  pub(crate) day_bucket: u32,
  pub(crate) sent_cnt: u32,
  pub(crate) sent_byte: u64,
  pub(crate) recv_cnt: u32,
  pub(crate) recv_byte: u64,
  pub(crate) forward_cnt: u32,
  pub(crate) updated_ms: u64,
}

impl MailDailyQuotaRow {
  pub(crate) fn decode(
    schema: &TableSchema,
    shard: &ShardKey,
    handle: impl AsRef<[u8]>,
    raw: &[u8],
  ) -> RelResult<Self> {
    let mut s = RowScratch::new();
    decode_row_ref_at(schema, shard, handle, raw, &mut s, |r| {
      Ok(Self {
        tenant_id: get_u64(r, find_col(schema, "tenant_id")?)?,
        scope_kind: get_u8(r, find_col(schema, "scope_kind")?)?,
        scope_id: get_u64(r, find_col(schema, "scope_id")?)?,
        day_bucket: get_u32(r, find_col(schema, "day_bucket")?)?,
        sent_cnt: get_u32(r, find_col(schema, "sent_cnt")?)?,
        sent_byte: get_u64(r, find_col(schema, "sent_byte")?)?,
        recv_cnt: get_u32(r, find_col(schema, "recv_cnt")?)?,
        recv_byte: get_u64(r, find_col(schema, "recv_byte")?)?,
        forward_cnt: get_u32(r, find_col(schema, "forward_cnt")?)?,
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
    b.start_row(10);
    b.push_col(find_col(schema, "tenant_id")?, Datum::Uint8(self.tenant_id))?;
    b.push_col(
      find_col(schema, "scope_kind")?,
      Datum::Uint1(self.scope_kind),
    )?;
    b.push_col(find_col(schema, "scope_id")?, Datum::Uint8(self.scope_id))?;
    b.push_col(
      find_col(schema, "day_bucket")?,
      Datum::Uint4(self.day_bucket),
    )?;
    b.push_col(find_col(schema, "sent_cnt")?, Datum::Uint4(self.sent_cnt))?;
    b.push_col(find_col(schema, "sent_byte")?, Datum::Uint8(self.sent_byte))?;
    b.push_col(find_col(schema, "recv_cnt")?, Datum::Uint4(self.recv_cnt))?;
    b.push_col(find_col(schema, "recv_byte")?, Datum::Uint8(self.recv_byte))?;
    b.push_col(
      find_col(schema, "forward_cnt")?,
      Datum::Uint4(self.forward_cnt),
    )?;
    b.push_col(
      find_col(schema, "updated_ms")?,
      Datum::Uint8(self.updated_ms),
    )?;
    Ok(buf)
  }
}

pub(crate) struct MailOutboxViewRow {
  pub(crate) outbox_id: u64,
  pub(crate) tenant_id: u64,
  pub(crate) domain_id: u64,
  pub(crate) account_id: Option<u64>,
  pub(crate) message_id: u64,
  pub(crate) envelope_from: String,
  pub(crate) rcpt_domain: String,
  pub(crate) state: u8,
  pub(crate) attempt_cnt: u16,
  pub(crate) next_attempt_ms: u64,
  pub(crate) last_host_id: Option<u64>,
  pub(crate) last_mx_host: String,
  pub(crate) last_smtp_code: Option<u16>,
  pub(crate) last_err_code: u16,
  pub(crate) hop_depth: u8,
  pub(crate) created_ms: u64,
  pub(crate) updated_ms: u64,
}

impl MailOutboxViewRow {
  pub(crate) fn decode(
    schema: &TableSchema,
    shard: &ShardKey,
    handle: impl AsRef<[u8]>,
    raw: &[u8],
  ) -> RelResult<Self> {
    let mut s = RowScratch::new();
    decode_row_ref_at(schema, shard, handle, raw, &mut s, |r| {
      Ok(Self {
        outbox_id: get_u64(r, find_col(schema, "outbox_id")?)?,
        tenant_id: get_u64(r, find_col(schema, "tenant_id")?)?,
        domain_id: get_u64(r, find_col(schema, "domain_id")?)?,
        account_id: opt_u64(r, find_col(schema, "account_id")?)?,
        message_id: get_u64(r, find_col(schema, "message_id")?)?,
        envelope_from: get_str(r, find_col(schema, "envelope_from")?)?.to_owned(),
        rcpt_domain: get_str(r, find_col(schema, "rcpt_domain")?)?.to_owned(),
        state: get_u8(r, find_col(schema, "state")?)?,
        attempt_cnt: get_u16(r, find_col(schema, "attempt_cnt")?)?,
        next_attempt_ms: get_u64(r, find_col(schema, "next_attempt_ms")?)?,
        last_host_id: opt_u64(r, find_col(schema, "last_host_id")?)?,
        last_mx_host: get_str(r, find_col(schema, "last_mx_host")?)?.to_owned(),
        last_smtp_code: opt_u16(r, find_col(schema, "last_smtp_code")?)?,
        last_err_code: get_u16(r, find_col(schema, "last_err_code")?)?,
        hop_depth: get_u8(r, find_col(schema, "hop_depth")?)?,
        created_ms: get_u64(r, find_col(schema, "created_ms")?)?,
        updated_ms: get_u64(r, find_col(schema, "updated_ms")?)?,
      })
    })
  }
}

pub(crate) struct UsageViewRow {
  pub(crate) tenant_id: u64,
  pub(crate) subject_kind: u8,
  pub(crate) subject_id: u64,
  pub(crate) engine_id: u16,
  pub(crate) granularity: u8,
  pub(crate) period_or_hour_ts: u64,
  pub(crate) obj_cnt: i64,
  pub(crate) byte_cnt: i64,
  pub(crate) req_cnt: u64,
  pub(crate) in_byte: u64,
  pub(crate) out_byte: u64,
  pub(crate) sealed: bool,
}

impl UsageViewRow {
  pub(crate) fn decode_delta(
    schema: &TableSchema,
    shard: &ShardKey,
    handle: impl AsRef<[u8]>,
    raw: &[u8],
  ) -> RelResult<Self> {
    let mut s = RowScratch::new();
    decode_row_ref_at(schema, shard, handle, raw, &mut s, |r| {
      Ok(Self {
        tenant_id: get_u64(r, find_col(schema, "tenant_id")?)?,
        subject_kind: get_u8(r, find_col(schema, "subject_kind")?)?,
        subject_id: get_u64(r, find_col(schema, "subject_id")?)?,
        engine_id: get_u16(r, find_col(schema, "engine_id")?)?,
        granularity: 0,
        period_or_hour_ts: get_u64(r, find_col(schema, "hour_ts")?)?,
        obj_cnt: req_i64(r, find_col(schema, "obj_cnt")?)?,
        byte_cnt: req_i64(r, find_col(schema, "byte_cnt")?)?,
        req_cnt: get_u64(r, find_col(schema, "req_cnt")?)?,
        in_byte: get_u64(r, find_col(schema, "in_byte")?)?,
        out_byte: get_u64(r, find_col(schema, "out_byte")?)?,
        sealed: get_bool(r, find_col(schema, "sealed")?)?,
      })
    })
  }

  pub(crate) fn decode_rollup(
    schema: &TableSchema,
    shard: &ShardKey,
    handle: impl AsRef<[u8]>,
    raw: &[u8],
  ) -> RelResult<Self> {
    let mut s = RowScratch::new();
    decode_row_ref_at(schema, shard, handle, raw, &mut s, |r| {
      Ok(Self {
        tenant_id: get_u64(r, find_col(schema, "tenant_id")?)?,
        subject_kind: get_u8(r, find_col(schema, "subject_kind")?)?,
        subject_id: get_u64(r, find_col(schema, "subject_id")?)?,
        engine_id: get_u16(r, find_col(schema, "engine_id")?)?,
        granularity: get_u8(r, find_col(schema, "granularity")?)?,
        period_or_hour_ts: get_u64(r, find_col(schema, "period_ts")?)?,
        obj_cnt: req_i64(r, find_col(schema, "obj_cnt")?)?,
        byte_cnt: req_i64(r, find_col(schema, "byte_cnt")?)?,
        req_cnt: get_u64(r, find_col(schema, "req_cnt")?)?,
        in_byte: get_u64(r, find_col(schema, "in_byte")?)?,
        out_byte: get_u64(r, find_col(schema, "out_byte")?)?,
        sealed: false,
      })
    })
  }
}

pub(crate) fn decode_cname_base_domain(
  schema: &TableSchema,
  shard: &ShardKey,
  handle: impl AsRef<[u8]>,
  raw: &[u8],
) -> RelResult<(u64, String)> {
  let mut s = RowScratch::new();
  decode_row_ref_at(schema, shard, handle, raw, &mut s, |r| {
    Ok((
      get_u64(r, find_col(schema, "base_id")?)?,
      get_str(r, find_col(schema, "base_domain_norm")?)?.to_owned(),
    ))
  })
}

pub(crate) fn decode_quota_member(
  schema: &TableSchema,
  shard: &ShardKey,
  handle: impl AsRef<[u8]>,
  raw: &[u8],
) -> RelResult<(u8, u64, u64)> {
  let mut s = RowScratch::new();
  decode_row_ref_at(schema, shard, handle, raw, &mut s, |r| {
    Ok((
      get_u8(r, find_col(schema, "member_kind")?)?,
      get_u64(r, find_col(schema, "member_id")?)?,
      get_u64(r, find_col(schema, "group_id")?)?,
    ))
  })
}

pub(crate) struct QuotaMemberRowSpec {
  pub(crate) tenant_id: u64,
  pub(crate) member_kind: u8,
  pub(crate) member_id: u64,
  pub(crate) group_id: u64,
  pub(crate) created_ms: u64,
}

pub(crate) fn encode_quota_member(
  schema: &TableSchema,
  shard: &[u8],
  handle: &[u8],
  spec: &QuotaMemberRowSpec,
) -> RelResult<Vec<u8>> {
  let mut buf = Vec::new();
  let aad_key = static_row_aad_key(schema.table_id, shard, handle)?;
  let mut b = RowBuilder::new_with_aad(&mut buf, RowKeyAad::new(KeyspaceId::default(), &aad_key));
  b.start_row(5);
  b.push_col(find_col(schema, "tenant_id")?, Datum::Uint8(spec.tenant_id))?;
  b.push_col(
    find_col(schema, "member_kind")?,
    Datum::Uint1(spec.member_kind),
  )?;
  b.push_col(find_col(schema, "member_id")?, Datum::Uint8(spec.member_id))?;
  b.push_col(find_col(schema, "group_id")?, Datum::Uint8(spec.group_id))?;
  b.push_col(
    find_col(schema, "created_ms")?,
    Datum::Uint8(spec.created_ms),
  )?;
  Ok(buf)
}

pub(crate) struct ForwardTokenIdxEntry<'a> {
  pub(crate) token_hash: &'a [u8],
  pub(crate) tenant_id: u64,
  pub(crate) dest_norm: &'a str,
  pub(crate) token_kind: u8,
  pub(crate) expires_ms: u64,
  pub(crate) used_ms: u64,
}

pub(crate) fn encode_forward_token_idx(
  schema: &TableSchema,
  shard: &[u8],
  handle: &[u8],
  entry: &ForwardTokenIdxEntry<'_>,
) -> RelResult<Vec<u8>> {
  let mut buf = Vec::new();
  let aad_key = static_row_aad_key(schema.table_id, shard, handle)?;
  let mut b = RowBuilder::new_with_aad(&mut buf, RowKeyAad::new(KeyspaceId::default(), &aad_key));
  b.start_row(6);
  b.push_col(
    find_col(schema, "token_hash")?,
    Datum::Bytea(entry.token_hash),
  )?;
  b.push_col(
    find_col(schema, "tenant_id")?,
    Datum::Uint8(entry.tenant_id),
  )?;
  b.push_col(find_col(schema, "dest_norm")?, Datum::Text(entry.dest_norm))?;
  b.push_col(
    find_col(schema, "token_kind")?,
    Datum::Uint1(entry.token_kind),
  )?;
  b.push_col(
    find_col(schema, "expires_ms")?,
    Datum::Uint8(entry.expires_ms),
  )?;
  b.push_col(find_col(schema, "used_ms")?, Datum::Uint8(entry.used_ms))?;
  Ok(buf)
}

pub(crate) struct MailAccountRow {
  pub(crate) account_id: u64,
  pub(crate) tenant_id: u64,
  pub(crate) domain_id: u64,
  pub(crate) local_part_norm: String,
  pub(crate) principal_id: Option<u64>,
  pub(crate) pw_hash: Vec<u8>,
  pub(crate) storage_quota_byte: u64,
  pub(crate) storage_used_byte: u64,
  pub(crate) daily_send_limit: u32,
  pub(crate) send_enabled: bool,
  pub(crate) recv_enabled: bool,
  pub(crate) enabled: bool,
  pub(crate) created_ms: u64,
  pub(crate) updated_ms: u64,
}

impl MailAccountRow {
  pub(crate) fn decode(
    schema: &TableSchema,
    shard: &ShardKey,
    handle: impl AsRef<[u8]>,
    raw: &[u8],
    with_pw_hash: bool,
  ) -> RelResult<Self> {
    let mut s = RowScratch::new();
    decode_row_ref_at(schema, shard, handle, raw, &mut s, |r| {
      let pw_hash = if with_pw_hash {
        get_bytes(r, find_col(schema, "pw_hash")?)?.to_vec()
      } else {
        Vec::new()
      };
      Ok(Self {
        account_id: get_u64(r, find_col(schema, "account_id")?)?,
        tenant_id: get_u64(r, find_col(schema, "tenant_id")?)?,
        domain_id: get_u64(r, find_col(schema, "domain_id")?)?,
        local_part_norm: get_str(r, find_col(schema, "local_part_norm")?)?.to_owned(),
        principal_id: opt_u64(r, find_col(schema, "principal_id")?)?,
        pw_hash,
        storage_quota_byte: get_u64(r, find_col(schema, "storage_quota_byte")?)?,
        storage_used_byte: get_u64(r, find_col(schema, "storage_used_byte")?)?,
        daily_send_limit: get_u32(r, find_col(schema, "daily_send_limit")?)?,
        send_enabled: get_bool(r, find_col(schema, "send_enabled")?)?,
        recv_enabled: get_bool(r, find_col(schema, "recv_enabled")?)?,
        enabled: get_bool(r, find_col(schema, "enabled")?)?,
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
    b.start_row(14);
    b.push_col(
      find_col(schema, "account_id")?,
      Datum::Uint8(self.account_id),
    )?;
    b.push_col(find_col(schema, "tenant_id")?, Datum::Uint8(self.tenant_id))?;
    b.push_col(find_col(schema, "domain_id")?, Datum::Uint8(self.domain_id))?;
    b.push_col(
      find_col(schema, "local_part_norm")?,
      Datum::Text(&self.local_part_norm),
    )?;
    b.push_col(
      find_col(schema, "principal_id")?,
      self.principal_id.map_or(Datum::Null, Datum::Uint8),
    )?;
    b.push_col(find_col(schema, "pw_hash")?, Datum::Bytea(&self.pw_hash))?;
    b.push_col(
      find_col(schema, "storage_quota_byte")?,
      Datum::Uint8(self.storage_quota_byte),
    )?;
    b.push_col(
      find_col(schema, "storage_used_byte")?,
      Datum::Uint8(self.storage_used_byte),
    )?;
    b.push_col(
      find_col(schema, "daily_send_limit")?,
      Datum::Uint4(self.daily_send_limit),
    )?;
    b.push_col(
      find_col(schema, "send_enabled")?,
      Datum::Bool(self.send_enabled),
    )?;
    b.push_col(
      find_col(schema, "recv_enabled")?,
      Datum::Bool(self.recv_enabled),
    )?;
    b.push_col(find_col(schema, "enabled")?, Datum::Bool(self.enabled))?;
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

pub(crate) type ForwardTokenIdxTuple = (u64, String, u8, u64, u64);

pub(crate) fn decode_forward_token_idx(
  schema: &TableSchema,
  shard: &ShardKey,
  handle: impl AsRef<[u8]>,
  raw: &[u8],
) -> RelResult<ForwardTokenIdxTuple> {
  let mut s = RowScratch::new();
  decode_row_ref_at(schema, shard, handle, raw, &mut s, |r| {
    Ok((
      get_u64(r, find_col(schema, "tenant_id")?)?,
      get_str(r, find_col(schema, "dest_norm")?)?.to_owned(),
      get_u8(r, find_col(schema, "token_kind")?)?,
      get_u64(r, find_col(schema, "expires_ms")?)?,
      get_u64(r, find_col(schema, "used_ms")?)?,
    ))
  })
}
