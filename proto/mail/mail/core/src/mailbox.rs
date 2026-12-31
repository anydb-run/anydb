//! Mail accounts, route rules and outbox creation.

use std::result::Result as StdResult;

use anydb_spi_kv::{KvErr, KvStore, WriteCond};
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  RelErr, RelIndex, RelKey, RelRow, RelStaticTable, RelTxn, ShardKey, mail_cycle_fence_key,
};
use anydb_spi_type::{Datum, IndexId, TenantId};

use crate::{
  domain::normalize_forward_dest,
  error::{Error, Result},
  folder::init_system_folders_in_txn,
  model::{
    ACTION_FORWARD, ACTION_MAILBOX, AccountRecord, AccountRecordKey, MAX_MAIL_HOP_DEPTH,
    MailDomainRecord, MailDomainRecordKey, OUTBOX_PENDING, ObjBlobRef, OutboxRecord,
    OutboxRecordKey, QUOTA_SCOPE_ACCOUNT, QUOTA_SCOPE_DOMAIN, RouteRuleRecord,
  },
  model_infra::MailAllocCategory,
  platform::{MailPlane, RelTxnRawWriter},
  quota::{BurstPermit, ForwardQuotaReq, QuotaBumpReq, check_and_bump_quota_in_txn},
  route_cycle::check_route_cycle_dfs,
  sync::load_or_init_sync_state_in_txn,
};

const ACCOUNT_IDX_LOCAL: IndexId = IndexId::new(1);
const ROUTE_CYCLE_RETRY_LIMIT: usize = 8;

fn route_cycle_fence_key() -> Result<Vec<u8>> {
  Ok(mail_cycle_fence_key(
    &TenantId::ROOT.get().to_be_bytes(),
    RouteRuleRecord::TABLE,
  )?)
}

fn next_fence_seq(prev: Option<&[u8]>) -> [u8; 8] {
  let cur = prev
    .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
    .map_or(0, u64::from_le_bytes);
  cur.wrapping_add(1).to_le_bytes()
}

/// Request arguments for creating one mail account.
pub struct CreateAccountReq<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning domain identifier.
  pub domain_id: u64,
  /// Raw local part before normalization.
  pub local_part: &'a str,
  /// Plaintext password hashed on insert.
  pub password: &'a [u8],
  /// Optional linked login principal.
  pub principal_id: Option<u64>,
  /// Per-account storage quota in bytes; `0` means unlimited.
  pub storage_quota_byte: u64,
  /// Creation timestamp.
  pub now_ms: u64,
}

/// Request arguments for creating one route rule.
pub struct RouteRuleReq<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning domain identifier.
  pub domain_id: u64,
  /// Rule priority, lower wins.
  pub priority: u32,
  /// Match kind constant.
  pub match_kind: u8,
  /// Match pattern.
  pub match_pattern: &'a str,
  /// Action constant.
  pub action: u8,
  /// Optional action target text.
  pub action_target: &'a str,
  /// Whether matching stops further rules.
  pub stop_on_match: bool,
}

/// Request arguments for scheduling one outbox task.
pub struct OutboxReq<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Sending domain identifier.
  pub domain_id: u64,
  /// Optional sending account identifier.
  pub account_id: Option<u64>,
  /// Message identifier.
  pub message_id: u64,
  /// Envelope sender.
  pub envelope_from: &'a str,
  /// Destination recipient domain.
  pub rcpt_domain: &'a str,
  /// Destination recipient addresses.
  pub rcpt_to_li: &'a [String],
  /// Raw message object reference.
  pub raw_blob_ref: ObjBlobRef,
  /// Causal trace identifier.
  pub trace_id: u64,
  /// Causal hop depth.
  pub hop_depth: u8,
  /// Creation timestamp.
  pub now_ms: u64,
}

#[derive(Default)]
struct OutboxCreateOpts {
  explicit_id: Option<u64>,
  charge_account: bool,
  charge_domain: bool,
  forward_quota: Option<(u32, u64)>,
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Creates one mail account with an insert-time 49-byte DRS KDF hash.
  pub async fn create_account(&self, req: &CreateAccountReq<'_>) -> Result<AccountRecord> {
    let tenant_id = req.tenant_id;
    let domain_id = req.domain_id;
    let now_ms = req.now_ms;
    let local_norm = req.local_part.trim().to_ascii_lowercase();
    if local_norm.is_empty()
      || local_norm.len() > 64
      || !local_norm.bytes().all(|byte| {
        byte.is_ascii_lowercase()
          || byte.is_ascii_digit()
          || matches!(byte, b'.' | b'_' | b'-' | b'+')
      })
    {
      return Err(Error::InvalidArgument("local part syntax"));
    }
    if self.get_domain(tenant_id, domain_id).await?.is_none() {
      return Err(Error::NotFound);
    }
    if self
      .account_by_local(tenant_id, domain_id, &local_norm)
      .await?
      .is_some()
    {
      return Err(Error::Conflict);
    }
    let account_id = self.alloc_id(MailAllocCategory::Account).await?;
    let pw_hash = drs_kdf::hash(req.password)?;
    let record = AccountRecord {
      account_id,
      tenant_id: tenant_id.get(),
      domain_id,
      local_part_norm: local_norm,
      principal_id: req.principal_id,
      pw_hash: pw_hash.to_vec(),
      storage_quota_byte: req.storage_quota_byte,
      storage_used_byte: 0,
      daily_send_limit: 500,
      send_enabled: true,
      recv_enabled: true,
      enabled: true,
      created_ms: now_ms,
      updated_ms: now_ms,
    };
    let mut txn = self.begin_for(tenant_id, AccountRecord::TABLE).await?;
    let stage_res: Result<()> = async {
      AccountRecord::put(&mut txn, &record).await?;
      init_system_folders_in_txn(&mut txn, tenant_id, account_id, now_ms).await?;
      let _ = load_or_init_sync_state_in_txn(&mut txn, tenant_id, account_id, now_ms).await?;
      Ok(())
    }
    .await;
    if let Err(err) = stage_res {
      let _ = txn.rollback().await;
      return Err(err);
    }
    txn.commit().await?;
    Ok(record)
  }

  /// Replaces one account password with a fresh 49-byte DRS KDF hash.
  pub async fn set_account_password(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    password: &[u8],
    now_ms: u64,
  ) -> Result<AccountRecord> {
    let Some(mut account) = self.get_account(tenant_id, account_id).await? else {
      return Err(Error::NotFound);
    };
    account.pw_hash = drs_kdf::hash(password)?.to_vec();
    account.updated_ms = now_ms;
    self.put_account(tenant_id, &account).await?;
    Ok(account)
  }

  /// Loads one account row.
  pub async fn get_account(
    &self,
    tenant_id: TenantId,
    account_id: u64,
  ) -> Result<Option<AccountRecord>> {
    let txn = self.begin_for(tenant_id, AccountRecord::TABLE).await?;
    let key = AccountRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
    };
    let row_res = AccountRecord::get(&txn, &key).await;
    let _ = txn.rollback().await;
    Ok(row_res?)
  }

  pub(crate) async fn put_account(
    &self,
    tenant_id: TenantId,
    record: &AccountRecord,
  ) -> Result<()> {
    let mut row = record.clone();
    row.tenant_id = tenant_id.get();
    let mut txn = self.begin_for(tenant_id, AccountRecord::TABLE).await?;
    if let Err(err) = AccountRecord::put(&mut txn, &row).await {
      let _ = txn.rollback().await;
      return Err(err.into());
    }
    txn.commit().await?;
    Ok(())
  }

  /// Looks up an account by normalized `(domain_id, local_part)`.
  pub async fn account_by_local(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    local_part: &str,
  ) -> Result<Option<AccountRecord>> {
    let local_norm = local_part.trim().to_ascii_lowercase();
    let txn = self.begin_for(tenant_id, AccountRecord::TABLE).await?;
    let res: Result<Option<AccountRecord>> = async {
      let key_li = [
        Datum::Uint8(tenant_id.get()),
        Datum::Uint8(domain_id),
        Datum::Text(local_norm.as_str()),
      ];
      let shard = ShardKey::from_u64(tenant_id.get());
      let handle_li = txn
        .lookup(AccountRecord::TABLE, &shard, ACCOUNT_IDX_LOCAL, &key_li)
        .await?;
      for handle in handle_li {
        let decoded = AccountRecordKey::decode(handle.as_slice())?;
        let key = AccountRecordKey {
          tenant_id: tenant_id.get(),
          account_id: decoded.account_id,
        };
        if let Some(account) = AccountRecord::get(&txn, &key).await?
          && account.domain_id == domain_id
          && account.local_part_norm == local_norm
        {
          return Ok(Some(account));
        }
      }
      Ok(None)
    }
    .await;
    let _ = txn.rollback().await;
    res
  }

  /// Creates one priority-ordered route rule inside `domain_id`.
  pub async fn create_route_rule(&self, req: &RouteRuleReq<'_>) -> Result<RouteRuleRecord> {
    if req.action != ACTION_FORWARD {
      let rule_id = self.alloc_id(MailAllocCategory::RouteRule).await?;
      let record = RouteRuleRecord {
        domain_id: req.domain_id,
        priority: req.priority,
        rule_id,
        tenant_id: req.tenant_id.get(),
        match_kind: req.match_kind,
        match_pattern: req.match_pattern.trim().to_ascii_lowercase(),
        action: req.action,
        action_target: req.action_target.to_owned(),
        stop_on_match: req.stop_on_match,
        enabled: true,
      };
      let mut txn = self
        .begin_for(req.tenant_id, RouteRuleRecord::TABLE)
        .await?;
      if let Err(err) = RouteRuleRecord::put(&mut txn, &record).await {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
      txn.commit().await?;
      return Ok(record);
    }

    let norm = normalize_forward_dest(req.action_target)?;
    if !self.is_forward_dest_allowed(req.tenant_id, &norm).await? {
      return Err(Error::PermissionDenied);
    }
    let _cycle_guard = self.route_cycle_gate.lock().await;
    let fence_key = route_cycle_fence_key()?;
    let mut cached_rule_id: Option<u64> = None;

    for attempt in 0..ROUTE_CYCLE_RETRY_LIMIT {
      let mut txn = self
        .begin_for(req.tenant_id, RouteRuleRecord::TABLE)
        .await?;
      let fence_seq = match txn.get_raw(&fence_key).await {
        Ok(prev) => next_fence_seq(prev.as_deref()),
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
      };
      if let Err(err) = check_route_cycle_dfs(self, req, &norm).await {
        let _ = txn.rollback().await;
        return Err(err);
      }
      let rule_id = match cached_rule_id {
        Some(id) => id,
        None => match self.alloc_id(MailAllocCategory::RouteRule).await {
          Ok(id) => {
            cached_rule_id = Some(id);
            id
          }
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        },
      };
      let record = RouteRuleRecord {
        domain_id: req.domain_id,
        priority: req.priority,
        rule_id,
        tenant_id: req.tenant_id.get(),
        match_kind: req.match_kind,
        match_pattern: req.match_pattern.trim().to_ascii_lowercase(),
        action: req.action,
        action_target: norm.clone(),
        stop_on_match: req.stop_on_match,
        enabled: true,
      };
      if let Err(err) = RouteRuleRecord::put(&mut txn, &record).await {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
      if let Err(err) = txn.put_raw_cond(fence_key.clone(), fence_seq.to_vec(), WriteCond::None) {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
      match txn.commit().await {
        Ok(_) => return Ok(record),
        Err(RelErr::Kv(kv))
          if matches!(*kv, KvErr::Conflict | KvErr::VersionMismatch)
            && attempt + 1 < ROUTE_CYCLE_RETRY_LIMIT =>
        {
          continue;
        }
        Err(err) => return Err(err.into()),
      }
    }
    Err(Error::Conflict)
  }

  /// Lists all enabled and disabled route rules for `domain_id` sorted by priority.
  pub async fn route_rules_of(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
  ) -> Result<Vec<RouteRuleRecord>> {
    let txn = self.begin_for(tenant_id, RouteRuleRecord::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let rows_res = self.scan_shard_rows::<RouteRuleRecord>(&txn, &shard).await;
    let _ = txn.rollback().await;
    let mut out: Vec<RouteRuleRecord> = rows_res?
      .into_iter()
      .filter(|rule| rule.domain_id == domain_id)
      .collect();
    out.sort_by_key(|rule| (rule.priority, rule.rule_id));
    Ok(out)
  }

  fn build_outbox_record(outbox_id: u64, req: &OutboxReq<'_>) -> OutboxRecord {
    OutboxRecord {
      outbox_id,
      tenant_id: req.tenant_id.get(),
      shard_bucket: (outbox_id % 64) as u16,
      domain_id: req.domain_id,
      account_id: req.account_id,
      message_id: req.message_id,
      envelope_from: req.envelope_from.to_owned(),
      rcpt_domain: req.rcpt_domain.to_owned(),
      rcpt_to_raw: icode::encode(&req.rcpt_to_li.to_vec()),
      raw_blob_raw: icode::encode(&req.raw_blob_ref),
      state: OUTBOX_PENDING,
      attempt_cnt: 0,
      next_attempt_ms: req.now_ms,
      lease_owner_host_id: 0,
      lease_until_ms: 0,
      fence_token: 0,
      last_host_id: None,
      last_src_v4_raw: None,
      last_src_v6_raw: None,
      last_mx_host: String::new(),
      last_smtp_code: None,
      last_err_code: 0,
      trace_id: req.trace_id,
      hop_depth: req.hop_depth,
      created_ms: req.now_ms,
      updated_ms: req.now_ms,
    }
  }

  /// Allocates an identifier and builds an [`OutboxRecord`] without committing.
  pub async fn alloc_outbox_record(&self, req: &OutboxReq<'_>) -> Result<OutboxRecord> {
    if req.hop_depth >= MAX_MAIL_HOP_DEPTH {
      return Err(Error::LoopDepthExceeded);
    }
    let outbox_id = self.alloc_id(MailAllocCategory::Outbox).await?;
    Ok(Self::build_outbox_record(outbox_id, req))
  }

  async fn create_outbox_inner<F, E>(
    &self,
    opts: OutboxCreateOpts,
    req: &OutboxReq<'_>,
    mut stage: F,
  ) -> StdResult<OutboxRecord, E>
  where
    F: FnMut(&mut RelTxnRawWriter<'_, S>, &OutboxRecord) -> StdResult<(), E>,
    E: From<Error>,
  {
    if req.hop_depth >= MAX_MAIL_HOP_DEPTH {
      return Err(Error::LoopDepthExceeded.into());
    }
    let tenant_id = req.tenant_id;
    let outbox_id = match opts.explicit_id {
      Some(0) => return Err(Error::InvalidArgument("zero outbox_id").into()),
      Some(id) => id,
      None => self.alloc_id(MailAllocCategory::Outbox).await?,
    };
    let record = Self::build_outbox_record(outbox_id, req);
    let mut txn = self.begin_for(tenant_id, OutboxRecord::TABLE).await?;
    let delta = u32::try_from(req.rcpt_to_li.len().max(1)).map_err(|_| Error::QuotaExceeded)?;

    if opts.charge_account
      && let Some(account_id) = req.account_id
    {
      let acct_key = AccountRecordKey {
        tenant_id: tenant_id.get(),
        account_id,
      };
      let account = match AccountRecord::get(&txn, &acct_key).await {
        Ok(Some(account)) => account,
        Ok(None) => {
          let _ = txn.rollback().await;
          return Err(Error::NotFound.into());
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(Error::from(err).into());
        }
      };
      if let Err(err) = check_and_bump_quota_in_txn(
        &mut txn,
        QuotaBumpReq {
          tenant_id,
          scope_kind: QUOTA_SCOPE_ACCOUNT,
          scope_id: account_id,
          limit: account.daily_send_limit,
          delta,
          now_ms: req.now_ms,
        },
      )
      .await
      {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    }

    if opts.charge_domain && (req.account_id.is_none() || opts.charge_account) {
      let dom_key = MailDomainRecordKey {
        tenant_id: tenant_id.get(),
        domain_id: req.domain_id,
      };
      let domain_opt = match MailDomainRecord::get(&txn, &dom_key).await {
        Ok(opt) => opt,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(Error::from(err).into());
        }
      };
      if let Some(domain) = domain_opt
        && let Err(err) = check_and_bump_quota_in_txn(
          &mut txn,
          QuotaBumpReq {
            tenant_id,
            scope_kind: QUOTA_SCOPE_DOMAIN,
            scope_id: domain.domain_id,
            limit: domain.daily_send_quota,
            delta,
            now_ms: req.now_ms,
          },
        )
        .await
      {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    }

    let burst_permit: Option<BurstPermit> =
      if let Some((rcpt_cnt, payload_byte)) = opts.forward_quota {
        match self
          .check_and_bump_forward_quota_in_txn(
            &mut txn,
            ForwardQuotaReq {
              tenant_id,
              domain_id: req.domain_id,
              rcpt_cnt,
              payload_byte,
              now_ms: req.now_ms,
            },
          )
          .await
        {
          Ok(permit) => Some(permit),
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err.into());
          }
        }
      } else {
        None
      };

    if let Err(err) = OutboxRecord::put(&mut txn, &record).await {
      let _ = txn.rollback().await;
      return Err(Error::from(err).into());
    }
    let mut writer = RelTxnRawWriter::new(&mut txn);
    if let Err(err) = stage(&mut writer, &record) {
      let _ = txn.rollback().await;
      return Err(err);
    }
    txn.commit().await.map_err(Error::from)?;
    if let Some(permit) = burst_permit {
      permit.commit();
    }
    Ok(record)
  }

  /// Creates one scheduled outbox delivery task while running `stage` inside the same `KvRelTxn`.
  pub async fn create_outbox_with<F, E>(
    &self,
    req: &OutboxReq<'_>,
    stage: F,
  ) -> StdResult<OutboxRecord, E>
  where
    F: FnMut(&mut RelTxnRawWriter<'_, S>, &OutboxRecord) -> StdResult<(), E>,
    E: From<Error>,
  {
    self
      .create_outbox_inner(
        OutboxCreateOpts {
          charge_domain: true,
          ..OutboxCreateOpts::default()
        },
        req,
        stage,
      )
      .await
  }

  /// Creates one scheduled outbox delivery task using a caller-allocated `outbox_id`
  /// while charging applicable daily send quotas and running `stage` in the same `KvRelTxn`.
  pub async fn create_outbox_with_id<F, E>(
    &self,
    outbox_id: u64,
    req: &OutboxReq<'_>,
    stage: F,
  ) -> StdResult<OutboxRecord, E>
  where
    F: FnMut(&mut RelTxnRawWriter<'_, S>, &OutboxRecord) -> StdResult<(), E>,
    E: From<Error>,
  {
    self
      .create_outbox_inner(
        OutboxCreateOpts {
          explicit_id: Some(outbox_id),
          charge_account: true,
          charge_domain: true,
          forward_quota: None,
        },
        req,
        stage,
      )
      .await
  }

  /// Creates one forwarded outbox delivery task using a caller-allocated `outbox_id`
  /// without re-charging daily account or domain quotas already deducted by
  /// `check_and_bump_forward_quota` (`EM1_02`).
  pub async fn create_forward_outbox_with_id<F, E>(
    &self,
    outbox_id: u64,
    req: &OutboxReq<'_>,
    stage: F,
  ) -> StdResult<OutboxRecord, E>
  where
    F: FnMut(&mut RelTxnRawWriter<'_, S>, &OutboxRecord) -> StdResult<(), E>,
    E: From<Error>,
  {
    self
      .create_outbox_inner(
        OutboxCreateOpts {
          explicit_id: Some(outbox_id),
          ..OutboxCreateOpts::default()
        },
        req,
        stage,
      )
      .await
  }

  /// Creates one forwarded outbox delivery task using a caller-allocated `outbox_id`
  /// while atomically checking and bumping forward quotas inside the same `KvRelTxn`.
  pub async fn create_forward_outbox_with_quota_and_id<F, E>(
    &self,
    outbox_id: u64,
    rcpt_cnt: u32,
    payload_byte: u64,
    req: &OutboxReq<'_>,
    stage: F,
  ) -> StdResult<OutboxRecord, E>
  where
    F: FnMut(&mut RelTxnRawWriter<'_, S>, &OutboxRecord) -> StdResult<(), E>,
    E: From<Error>,
  {
    self
      .create_outbox_inner(
        OutboxCreateOpts {
          explicit_id: Some(outbox_id),
          forward_quota: Some((rcpt_cnt, payload_byte)),
          ..OutboxCreateOpts::default()
        },
        req,
        stage,
      )
      .await
  }

  /// Creates one system Null Reverse-Path outbox delivery task (such as an RFC 3464 DSN)
  /// without charging daily domain or account send quotas (`RV58_02`).
  pub async fn create_system_outbox_with_id<F, E>(
    &self,
    outbox_id: u64,
    req: &OutboxReq<'_>,
    stage: F,
  ) -> StdResult<OutboxRecord, E>
  where
    F: FnMut(&mut RelTxnRawWriter<'_, S>, &OutboxRecord) -> StdResult<(), E>,
    E: From<Error>,
  {
    if !req.envelope_from.trim().is_empty() || req.account_id.is_some() {
      return Err(Error::InvalidArgument("system outbox requires null reverse-path").into());
    }
    self
      .create_outbox_inner(
        OutboxCreateOpts {
          explicit_id: Some(outbox_id),
          ..OutboxCreateOpts::default()
        },
        req,
        stage,
      )
      .await
  }

  /// Creates one scheduled outbox delivery task.
  pub async fn create_outbox(&self, req: &OutboxReq<'_>) -> Result<OutboxRecord> {
    self
      .create_outbox_with(req, |_, _| Ok::<(), Error>(()))
      .await
  }

  /// Loads one outbox row.
  pub async fn get_outbox(
    &self,
    tenant_id: TenantId,
    outbox_id: u64,
  ) -> Result<Option<OutboxRecord>> {
    let txn = self.begin_for(tenant_id, OutboxRecord::TABLE).await?;
    let key = OutboxRecordKey {
      tenant_id: tenant_id.get(),
      outbox_id,
    };
    let row_res = OutboxRecord::get(&txn, &key).await;
    let _ = txn.rollback().await;
    Ok(row_res?)
  }

  /// Lists all outbox rows inside `tenant_id`.
  pub async fn list_outbox(&self, tenant_id: TenantId) -> Result<Vec<OutboxRecord>> {
    let txn = self.begin_for(tenant_id, OutboxRecord::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let res = self.scan_shard_rows::<OutboxRecord>(&txn, &shard).await;
    let _ = txn.rollback().await;
    res
  }

  /// Creates a minimal mailbox route action for a domain.
  pub async fn add_mailbox_route(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    priority: u32,
    pattern: &str,
    account_id: u64,
  ) -> Result<RouteRuleRecord> {
    self
      .create_route_rule(&RouteRuleReq {
        tenant_id,
        domain_id,
        priority,
        match_kind: 0,
        match_pattern: pattern,
        action: ACTION_MAILBOX,
        action_target: &account_id.to_string(),
        stop_on_match: true,
      })
      .await
  }
}
