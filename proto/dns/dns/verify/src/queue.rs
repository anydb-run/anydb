//! 16-bucket distributed DNS verification queue, lease claiming, manual refresh rate limits,
//! and soft/hard failure state-machine transitions (`EM1_08`).

use anydb_dns_core::conflict_backoff_wait;
use anydb_rel_sys::{VERIFY_QUEUE_BUCKET_CNT, verify_queue_bucket};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{
  CdcMode, Handle, KeyBuilder, PutMode, RelCatalog, RelErr, RelKey, RelResult, RelRow, RelScan,
  RelStaticTable, RelTxn, RowBatch, RowBuilder, RowBytes, RowKeyAad, RowRange, ShardKey,
  StaticHandleLayout, StaticTable, TableKind, TableSchema, WritePolicy, get_u16, get_u64,
  ordkey::{decode_u64_arr, encode_u8_arr, encode_u64_arr},
  static_row_aad_key,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{
  ColId, ColSchema, DatabaseId, Datum, DecodedRow, KeyspaceId, SchemaId, SqlType, TableId, TenantId,
};
use anydb_store::KvRelEngine;

use crate::{
  config::VerifyConfig,
  error::{Error, Result},
  mail_rel::{
    MailVerifyCols, TRIGGER_KIND_FOLLOWUP, TRIGGER_KIND_MANUAL, VERIFY_DEGRADED, VERIFY_EXPIRED,
    VERIFY_PENDING, VERIFY_SUSPENDED, VERIFY_VERIFIED, VerifyDomainCheck, read_domain,
    read_domain_check, write_domain_check,
  },
};

/// Static table identifier for per-tenant hourly manual DNS refresh quota.
pub const TENANT_MANUAL_QUOTA_TABLE: TableId = TableId::new(59);
const MANUAL_WINDOW_MS: u64 = 3_600_000;
const QUEUE_SCAN_PAGE: usize = 64;
const MAX_MANUAL_CLAIM_RETRIES: u32 = 64;
const MAX_QUEUE_CLAIM_RETRIES: usize = 64;

/// Primary and shard key for `mail_verify_tenant_quota` (table 59).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct TenantManualQuotaRowKey {
  /// Owning tenant identifier.
  pub tenant_id: u64,
}

impl RelKey for TenantManualQuotaRowKey {
  fn encode(&self, out: &mut KeyBuilder<'_>) {
    out.push_i64_be(self.tenant_id as i64);
  }

  fn decode(bytes: &[u8]) -> RelResult<Self> {
    let arr: [u8; 8] = bytes
      .try_into()
      .map_err(|_| RelErr::TypeMismatch(Box::from("expected 8-byte int handle")))?;
    Ok(Self {
      tenant_id: u64::from_be_bytes(arr) ^ (1_u64 << 63),
    })
  }

  fn shard_key(&self) -> ShardKey {
    ShardKey::from_u64(self.tenant_id)
  }
}

/// Single-row per-tenant hourly manual DNS refresh quota counter (`mail_verify_tenant_quota`, id 59).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TenantManualQuotaRow {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Start timestamp of the current 1-hour tenant quota window in milliseconds.
  pub window_start_ms: u64,
  /// Manual refreshes consumed inside `window_start_ms`.
  pub refresh_cnt: u16,
  /// Latest manual refresh timestamp in milliseconds.
  pub updated_ms: u64,
}

impl StaticTable for TenantManualQuotaRow {
  const SCHEMA: TableSchema = TableSchema {
    table_id: TENANT_MANUAL_QUOTA_TABLE,
    name: "mail_verify_tenant_quota",
    kind: TableKind::Static,
    shard_by: &[ColId::new(1)],
    col_li: &[
      ColSchema::new(ColId::new(1), "tenant_id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(2), "window_start_ms", SqlType::Uint8, true),
      ColSchema::new(ColId::new(3), "refresh_cnt", SqlType::Uint2, true),
      ColSchema::new(ColId::new(4), "updated_ms", SqlType::Uint8, true),
    ],
    handle: StaticHandleLayout::IntPk(ColId::new(1)),
    index_li: &[],
    cdc_mode: CdcMode::None,
    write_policy: WritePolicy::ControlPlaneOnly,
    hidden_col_li: &[],
  };
}

impl RelRow for TenantManualQuotaRow {
  const TABLE: TableId = TENANT_MANUAL_QUOTA_TABLE;
  type Key = TenantManualQuotaRowKey;

  fn key(&self) -> Self::Key {
    TenantManualQuotaRowKey {
      tenant_id: self.tenant_id,
    }
  }

  fn encode(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    let mark = out.len();
    out.start_schema(Self::SCHEMA.col_li);
    let res = (|| {
      out.push_col(ColId::new(1), Datum::Uint8(self.tenant_id))?;
      out.push_col(ColId::new(2), Datum::Uint8(self.window_start_ms))?;
      out.push_col(ColId::new(3), Datum::Uint2(self.refresh_cnt))?;
      out.push_col(ColId::new(4), Datum::Uint8(self.updated_ms))
    })();
    if res.is_err() {
      out.truncate(mark);
    }
    res
  }

  fn decode(row: &DecodedRow<'_>) -> RelResult<Self> {
    Ok(Self {
      tenant_id: get_u64(row, ColId::new(1))?,
      window_start_ms: get_u64(row, ColId::new(2))?,
      refresh_cnt: get_u16(row, ColId::new(3))?,
      updated_ms: get_u64(row, ColId::new(4))?,
    })
  }
}

/// Static schema descriptor for `mail_verify_tenant_quota` (id 59).
pub const TENANT_MANUAL_QUOTA_SCHEMA: TableSchema = TenantManualQuotaRow::SCHEMA;

fn ensure_tenant_quota_table<S: KvStore + Clone>(rel: &KvRelEngine<S>) {
  if rel.static_schema(TenantManualQuotaRow::TABLE).is_none() {
    rel.register_static_table(&TENANT_MANUAL_QUOTA_SCHEMA);
    rel.register_table(
      TENANT_MANUAL_QUOTA_SCHEMA
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );
  }
}

/// Applies deterministic `+/-jitter_pct%` spread to steady periodic intervals (`>= 60_000ms`).
#[inline]
#[must_use]
pub fn apply_jitter(base_ms: u64, jitter_pct: u8, seed: u64) -> u64 {
  if base_ms < 60_000 || jitter_pct == 0 {
    return base_ms;
  }
  let pct = u64::from(jitter_pct.min(50));
  let hash = hio_ctrl::splitmix64(seed);
  let max_delta = base_ms.saturating_mul(pct) / 100;
  if max_delta == 0 {
    return base_ms;
  }
  let span = max_delta.saturating_mul(2).saturating_add(1);
  let offset = hash % span;
  base_ms.saturating_sub(max_delta).saturating_add(offset)
}

#[derive(Debug, Clone, Copy)]
pub struct MailVerifyQueueCols {
  pub bucket_id: ColId,
  pub due_ms: ColId,
  pub tenant_id: ColId,
  pub domain_id: ColId,
}

impl MailVerifyQueueCols {
  pub(crate) fn from_schema(schema: &'static TableSchema) -> Result<Self> {
    let find = |name: &'static str| -> Result<ColId> {
      schema
        .col_li
        .iter()
        .find(|col| col.name == name)
        .map(|col| col.col_id)
        .ok_or(Error::Config(
          "missing expected column in mail_verify_queue",
        ))
    };
    Ok(Self {
      bucket_id: find("bucket_id")?,
      due_ms: find("due_ms")?,
      tenant_id: find("tenant_id")?,
      domain_id: find("domain_id")?,
    })
  }
}

fn queue_handle(due_ms: u64, tenant_id: u64, domain_id: u64) -> Handle {
  let mut buf = Vec::with_capacity(24);
  buf.extend_from_slice(&encode_u64_arr(due_ms));
  buf.extend_from_slice(&encode_u64_arr(tenant_id));
  buf.extend_from_slice(&encode_u64_arr(domain_id));
  Handle::from(buf)
}

fn decode_queue_handle(bytes: &[u8]) -> Option<(u64, u64, u64)> {
  if bytes.len() != 24 {
    return None;
  }
  let due: [u8; 8] = bytes[0..8].try_into().ok()?;
  let tid: [u8; 8] = bytes[8..16].try_into().ok()?;
  let did: [u8; 8] = bytes[16..24].try_into().ok()?;
  Some((
    decode_u64_arr(due),
    decode_u64_arr(tid),
    decode_u64_arr(did),
  ))
}

/// Atomically moves a domain's scheduled due timestamp inside `mail_verify_queue` (table 57).
///
/// Entries with `due_ms == 0` (expired or disabled) are never inserted so cold domains
/// consume zero queue scan work.
pub(crate) async fn sync_verify_queue_in_txn<T: RelTxn>(
  txn: &mut T,
  qcols: Option<&MailVerifyQueueCols>,
  prev_due_ms: u64,
  next_due_ms: u64,
  tenant_id: TenantId,
  domain_id: u64,
) -> Result<()> {
  let Some(cols) = qcols else {
    return Ok(());
  };
  let next_clean = if next_due_ms == u64::MAX {
    0
  } else {
    next_due_ms
  };
  if prev_due_ms == next_clean && next_clean > 0 {
    return Ok(());
  }
  let bucket_id = verify_queue_bucket(domain_id);
  let shard = ShardKey::new(encode_u8_arr(bucket_id).to_vec());
  if prev_due_ms > 0 && prev_due_ms < u64::MAX {
    let old_handle = queue_handle(prev_due_ms, tenant_id.get(), domain_id);
    if txn
      .get(sys_table_id::MAIL_VERIFY_QUEUE, &shard, &old_handle, &[])
      .await?
      .is_some()
    {
      txn
        .delete(sys_table_id::MAIL_VERIFY_QUEUE, &shard, &old_handle)
        .await?;
    }
  }
  if next_clean > 0 {
    let handle = queue_handle(next_clean, tenant_id.get(), domain_id);
    let mut val = Vec::new();
    let kv_key = static_row_aad_key(
      sys_table_id::MAIL_VERIFY_QUEUE,
      shard.as_slice(),
      handle.as_slice(),
    )?;
    let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
    let mut b = RowBuilder::new_with_aad(&mut val, aad);
    b.start_row(4);
    b.push_col(cols.bucket_id, Datum::Uint1(bucket_id))?;
    b.push_col(cols.due_ms, Datum::Uint8(next_clean))?;
    b.push_col(cols.tenant_id, Datum::Uint8(tenant_id.get()))?;
    b.push_col(cols.domain_id, Datum::Uint8(domain_id))?;
    let bytes = RowBytes::new(handle.as_slice(), &val);
    txn
      .put(
        sys_table_id::MAIL_VERIFY_QUEUE,
        &shard,
        bytes,
        PutMode::Upsert,
      )
      .await?;
  }
  Ok(())
}

/// Request arguments for claiming due items from one verification queue bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueClaimReq {
  /// Target hash bucket (`0..16`).
  pub bucket_id: u8,
  /// Claiming node/instance identifier (must be non-zero).
  pub owner_id: u64,
  /// Current epoch timestamp in milliseconds.
  pub now_ms: u64,
  /// Maximum number of due domains to claim (`1..=64`).
  pub limit: usize,
}

/// Scans due domains in `req.bucket_id` (`due_ms <= req.now_ms`) and atomically claims
/// `cfg.lease_ttl_ms` leases under `req.owner_id` so concurrent instances never duplicate probes.
pub async fn claim_due_verify_queue<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  cols: &MailVerifyCols,
  cfg: &VerifyConfig,
  req: QueueClaimReq,
) -> Result<Vec<(TenantId, u64)>> {
  if cols.queue.is_none() || req.owner_id == 0 {
    return Ok(Vec::new());
  }
  for _ in 0..MAX_QUEUE_CLAIM_RETRIES {
    if let Some(claimed) = claim_due_verify_queue_once(rel, cols, cfg, req).await? {
      return Ok(claimed);
    }
  }
  Err(Error::Kv(KvErr::Conflict))
}

async fn claim_due_verify_queue_once<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  cols: &MailVerifyCols,
  cfg: &VerifyConfig,
  req: QueueClaimReq,
) -> Result<Option<Vec<(TenantId, u64)>>> {
  let cap = req.limit.clamp(1, QUEUE_SCAN_PAGE);
  let bucket = req.bucket_id % VERIFY_QUEUE_BUCKET_CNT;
  let shard = ShardKey::new(encode_u8_arr(bucket).to_vec());
  let start = encode_u64_arr(1).to_vec();
  let end = match req.now_ms.checked_add(1) {
    Some(next) => encode_u64_arr(next).to_vec(),
    None => Vec::new(),
  };

  let mut txn = rel
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      sys_table_id::MAIL_VERIFY_QUEUE,
    )
    .await?;
  let candidates: Result<Vec<(u64, TenantId, u64)>> = async {
    let mut scan = txn
      .scan(
        sys_table_id::MAIL_VERIFY_QUEUE,
        &RowRange::forward(shard.clone(), start, end, cap),
      )
      .await?;
    let mut batch = RowBatch::new();
    let mut out = Vec::new();
    while out.len() < cap && scan.next_batch(&mut batch, cap - out.len()).await? > 0 {
      for raw in batch.iter() {
        if let Some((due_ms, tid_raw, domain_id)) = decode_queue_handle(raw.handle)
          && let Some(tid) = TenantId::new(tid_raw)
        {
          out.push((due_ms, tid, domain_id));
        }
      }
    }
    Ok(out)
  }
  .await;
  let candidates = match candidates {
    Ok(list) => list,
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err);
    }
  };
  if candidates.is_empty() {
    let _ = txn.rollback().await;
    return Ok(Some(Vec::new()));
  }

  let mut claimed = Vec::new();
  let lease_until_ms = req.now_ms.saturating_add(cfg.lease_ttl_ms.max(1));
  let apply: Result<()> = async {
    for (due_ms, tenant_id, domain_id) in candidates {
      let Some(mut check) =
        read_domain_check(&txn, &cols.domain_check, tenant_id, domain_id).await?
      else {
        let stale = queue_handle(due_ms, tenant_id.get(), domain_id);
        txn
          .delete(sys_table_id::MAIL_VERIFY_QUEUE, &shard, &stale)
          .await?;
        continue;
      };
      if check.next_check_ms == 0 || check.next_check_ms > req.now_ms {
        if check.next_check_ms == 0 || due_ms != check.next_check_ms {
          let stale = queue_handle(due_ms, tenant_id.get(), domain_id);
          txn
            .delete(sys_table_id::MAIL_VERIFY_QUEUE, &shard, &stale)
            .await?;
        }
        continue;
      }
      if check.lease_owner != 0
        && check.lease_owner != req.owner_id
        && check.lease_until_ms > req.now_ms
      {
        continue;
      }
      // Remove any orphaned entry at `check.next_check_ms` if `due_ms` diverged, then move the
      // queue entry forward to `lease_until_ms` so leased items never block the bucket head.
      if check.next_check_ms > 0 && check.next_check_ms != due_ms {
        let extra = queue_handle(check.next_check_ms, tenant_id.get(), domain_id);
        if txn
          .get(sys_table_id::MAIL_VERIFY_QUEUE, &shard, &extra, &[])
          .await?
          .is_some()
        {
          txn
            .delete(sys_table_id::MAIL_VERIFY_QUEUE, &shard, &extra)
            .await?;
        }
      }
      sync_verify_queue_in_txn(
        &mut txn,
        cols.queue.as_ref(),
        due_ms,
        lease_until_ms,
        tenant_id,
        domain_id,
      )
      .await?;
      check.lease_owner = req.owner_id;
      check.lease_until_ms = lease_until_ms;
      check.next_check_ms = lease_until_ms;
      write_domain_check(&mut txn, &cols.domain_check, tenant_id, &check).await?;
      claimed.push((tenant_id, domain_id));
    }
    Ok(())
  }
  .await;
  if let Err(err) = apply {
    let _ = txn.rollback().await;
    return Err(err);
  }
  match txn.commit().await {
    Ok(_) => Ok(Some(claimed)),
    Err(RelErr::Kv(kv_err)) if matches!(&*kv_err, KvErr::Conflict) => Ok(None),
    Err(err) => Err(err.into()),
  }
}

/// Atomically validates cooldown (`60s`), per-domain hourly quota, and single-row
/// per-tenant hourly quota, and reserves the refresh slot inside one write transaction.
pub(crate) async fn claim_manual_refresh_slot<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  cols: &MailVerifyCols,
  tenant_id: TenantId,
  domain_id: u64,
  cfg: &VerifyConfig,
  now_ms: u64,
) -> Result<()> {
  ensure_tenant_quota_table(rel);
  for attempt in 0..MAX_MANUAL_CLAIM_RETRIES {
    let mut txn = rel
      .begin(
        tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        sys_table_id::MAIL_DOMAIN_CHECK,
      )
      .await?;

    let apply: Result<()> = async {
      let Some(_) = read_domain(&txn, &cols.domain, tenant_id, domain_id).await? else {
        return Err(Error::NotFound);
      };

      let prev = read_domain_check(&txn, &cols.domain_check, tenant_id, domain_id).await?;
      let (dom_win_start, dom_cnt, mut next_check) = match prev {
        Some(prev) => {
          if prev.last_manual_refresh_ms > 0 {
            let cooldown_end = prev
              .last_manual_refresh_ms
              .saturating_add(cfg.manual_cooldown_ms);
            if now_ms < cooldown_end {
              return Err(Error::Cooldown(cooldown_end - now_ms));
            }
          }
          let in_win = prev.manual_window_start_ms > 0
            && now_ms < prev.manual_window_start_ms.saturating_add(MANUAL_WINDOW_MS);
          if in_win && prev.manual_refresh_cnt >= cfg.manual_hourly_quota {
            let win_end = prev.manual_window_start_ms.saturating_add(MANUAL_WINDOW_MS);
            return Err(Error::RateLimited(win_end - now_ms));
          }
          let (ws, cnt) = if in_win {
            (
              prev.manual_window_start_ms,
              prev.manual_refresh_cnt.saturating_add(1),
            )
          } else {
            (now_ms, 1)
          };
          (ws, cnt, prev)
        }
        None => (
          now_ms,
          1,
          VerifyDomainCheck {
            domain_id,
            tenant_id: tenant_id.get(),
            recv_verify_state: VERIFY_PENDING,
            send_verify_state: VERIFY_PENDING,
            pending_since_ms: now_ms,
            last_trigger_kind: TRIGGER_KIND_MANUAL,
            ..VerifyDomainCheck::default()
          },
        ),
      };

      let quota_key = TenantManualQuotaRowKey {
        tenant_id: tenant_id.get(),
      };
      let prev_tenant = TenantManualQuotaRow::get(&txn, &quota_key).await?;
      let (t_win_start, t_cnt) = match prev_tenant {
        Some(row)
          if row.window_start_ms > 0
            && now_ms < row.window_start_ms.saturating_add(MANUAL_WINDOW_MS) =>
        {
          if row.refresh_cnt >= cfg.tenant_manual_hourly_quota {
            let win_end = row.window_start_ms.saturating_add(MANUAL_WINDOW_MS);
            return Err(Error::RateLimited(win_end - now_ms));
          }
          (row.window_start_ms, row.refresh_cnt.saturating_add(1))
        }
        _ => (now_ms, 1),
      };

      next_check.manual_window_start_ms = dom_win_start;
      next_check.manual_refresh_cnt = dom_cnt;
      next_check.last_manual_refresh_ms = now_ms;
      write_domain_check(&mut txn, &cols.domain_check, tenant_id, &next_check).await?;
      TenantManualQuotaRow::put(
        &mut txn,
        &TenantManualQuotaRow {
          tenant_id: tenant_id.get(),
          window_start_ms: t_win_start,
          refresh_cnt: t_cnt,
          updated_ms: now_ms,
        },
      )
      .await?;
      Ok(())
    }
    .await;

    if let Err(err) = apply {
      let _ = txn.rollback().await;
      return Err(err);
    }

    match txn.commit().await {
      Ok(_) => return Ok(()),
      Err(RelErr::Kv(kv_err))
        if matches!(&*kv_err, KvErr::Conflict) && attempt + 1 < MAX_MANUAL_CLAIM_RETRIES =>
      {
        conflict_backoff_wait(attempt).await;
        continue;
      }
      Err(err) => return Err(err.into()),
    }
  }
  Err(Error::Kv(KvErr::Conflict))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum GateTransition {
  None,
  Degraded,
  Suspended,
  Recovered,
}

pub(crate) struct GateOutcome {
  pub(crate) state: u8,
  pub(crate) gate_ok: bool,
  pub(crate) fail_cnt: u16,
  pub(crate) grace_until_ms: u64,
  pub(crate) next_check_ms: u64,
  pub(crate) transition: GateTransition,
}

impl GateOutcome {
  pub(crate) const fn disabled() -> Self {
    Self {
      state: VERIFY_PENDING,
      gate_ok: false,
      fail_cnt: 0,
      grace_until_ms: 0,
      next_check_ms: u64::MAX,
      transition: GateTransition::None,
    }
  }
}

fn pending_retry_delay_ms(fail_cnt: u16, cfg: &VerifyConfig) -> u64 {
  let step = usize::from(fail_cnt.saturating_sub(1));
  let custom_retry = cfg.retry_backoff_ms != VerifyConfig::default().retry_backoff_ms;
  if custom_retry && step < cfg.retry_backoff_ms.len() {
    cfg.retry_backoff_ms[step]
  } else if step < cfg.init_backoff_ms.len() {
    cfg.init_backoff_ms[step]
  } else {
    cfg.verified_recheck_ms
  }
}

pub(crate) struct GateEvalReq {
  pub(crate) is_recv: bool,
  pub(crate) gate_passed: bool,
  pub(crate) cold: bool,
  pub(crate) trigger_kind: u8,
  pub(crate) now_ms: u64,
}

pub(crate) fn advance_gate_state(
  prev: &VerifyDomainCheck,
  cfg: &VerifyConfig,
  req: GateEvalReq,
) -> GateOutcome {
  let (prev_state, prev_fail_cnt, prev_grace_until_ms) = if req.is_recv {
    (
      prev.recv_verify_state,
      prev.recv_fail_cnt,
      prev.recv_grace_until_ms,
    )
  } else {
    (
      prev.send_verify_state,
      prev.send_fail_cnt,
      prev.send_grace_until_ms,
    )
  };

  if req.gate_passed {
    let recovered = prev_state == VERIFY_DEGRADED || prev_state == VERIFY_SUSPENDED;
    let base = if req.cold {
      cfg.cold_recheck_ms
    } else {
      cfg.verified_recheck_ms
    };
    let delay = apply_jitter(base, cfg.jitter_pct, prev.domain_id ^ req.now_ms);
    return GateOutcome {
      state: VERIFY_VERIFIED,
      gate_ok: true,
      fail_cnt: 0,
      grace_until_ms: 0,
      next_check_ms: req.now_ms.saturating_add(delay),
      transition: if recovered {
        GateTransition::Recovered
      } else {
        GateTransition::None
      },
    };
  }

  let effective_state = if prev_state == VERIFY_EXPIRED && req.trigger_kind == TRIGGER_KIND_MANUAL {
    VERIFY_PENDING
  } else {
    prev_state
  };
  let fail_cnt = if prev_state == VERIFY_EXPIRED && req.trigger_kind == TRIGGER_KIND_MANUAL {
    1
  } else {
    prev_fail_cnt.saturating_add(1)
  };

  match effective_state {
    VERIFY_PENDING => {
      let pending_since = if prev.pending_since_ms == 0 || prev_state == VERIFY_EXPIRED {
        req.now_ms
      } else {
        prev.pending_since_ms
      };
      if req.trigger_kind != TRIGGER_KIND_MANUAL
        && req.now_ms.saturating_sub(pending_since) >= cfg.pending_expire_ms
      {
        return GateOutcome {
          state: VERIFY_EXPIRED,
          gate_ok: false,
          fail_cnt,
          grace_until_ms: 0,
          next_check_ms: 0,
          transition: GateTransition::None,
        };
      }
      let delay = pending_retry_delay_ms(fail_cnt, cfg);
      GateOutcome {
        state: VERIFY_PENDING,
        gate_ok: false,
        fail_cnt,
        grace_until_ms: 0,
        next_check_ms: req.now_ms.saturating_add(delay),
        transition: GateTransition::None,
      }
    }
    VERIFY_EXPIRED => GateOutcome {
      state: VERIFY_EXPIRED,
      gate_ok: false,
      fail_cnt: prev_fail_cnt,
      grace_until_ms: 0,
      next_check_ms: 0,
      transition: GateTransition::None,
    },
    VERIFY_VERIFIED => GateOutcome {
      state: VERIFY_DEGRADED,
      gate_ok: true,
      fail_cnt: 1,
      grace_until_ms: req.now_ms.saturating_add(cfg.grace_ms),
      next_check_ms: req.now_ms.saturating_add(cfg.degraded_recheck_ms),
      transition: GateTransition::Degraded,
    },
    VERIFY_DEGRADED => {
      let expired = req.now_ms >= prev_grace_until_ms && u32::from(fail_cnt) >= cfg.max_fail_cnt;
      GateOutcome {
        state: if expired {
          VERIFY_SUSPENDED
        } else {
          VERIFY_DEGRADED
        },
        gate_ok: !expired,
        fail_cnt,
        grace_until_ms: prev_grace_until_ms,
        next_check_ms: req.now_ms.saturating_add(cfg.degraded_recheck_ms),
        transition: if expired {
          GateTransition::Suspended
        } else {
          GateTransition::None
        },
      }
    }
    _ => GateOutcome {
      state: VERIFY_SUSPENDED,
      gate_ok: false,
      fail_cnt,
      grace_until_ms: prev_grace_until_ms,
      next_check_ms: req.now_ms.saturating_add(cfg.degraded_recheck_ms),
      transition: GateTransition::None,
    },
  }
}

pub(crate) fn followup_next_ms(
  prev: &VerifyDomainCheck,
  trigger_kind: u8,
  cfg: &VerifyConfig,
  now_ms: u64,
) -> Option<(u8, u8, u64)> {
  if trigger_kind == TRIGGER_KIND_MANUAL {
    let rem = u8::try_from(cfg.followup_delays_ms.len()).unwrap_or(3);
    let delay = cfg.followup_delays_ms.first().copied().unwrap_or(300_000);
    return Some((rem, TRIGGER_KIND_MANUAL, now_ms.saturating_add(delay)));
  }
  if prev.followup_remaining > 0 {
    let next_rem = prev.followup_remaining - 1;
    if next_rem > 0 {
      let idx = cfg
        .followup_delays_ms
        .len()
        .saturating_sub(usize::from(next_rem))
        .min(cfg.followup_delays_ms.len().saturating_sub(1));
      let delay = cfg.followup_delays_ms[idx];
      return Some((
        next_rem,
        TRIGGER_KIND_FOLLOWUP,
        now_ms.saturating_add(delay),
      ));
    }
    return Some((0, TRIGGER_KIND_FOLLOWUP, 0));
  }
  None
}
