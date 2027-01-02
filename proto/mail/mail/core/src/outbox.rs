//! Atomic single-transaction outbox CAS transitions and dispatch index scans.

use core::net::IpAddr;

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  Handle, IndexRange, PutMode, RelIndex, RelKey, RelRow, RelStaticTable, RelTxn, RowBytes,
  ShardKey, try_encode_spi_key_col,
};
use anydb_spi_type::{Datum, IndexId, TenantId};
use anydb_store::KvRelTxn;
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  model::{
    OUTBOX_DELIVERED, OUTBOX_FAILED, OUTBOX_LEASED, OUTBOX_PENDING, OutboxRecord, OutboxRecordKey,
  },
  platform::MailPlane,
};

const OUTBOX_IDX_DISPATCH: IndexId = IndexId::new(1);

/// Request arguments for atomically claiming a due outbox lease inside one `KvRelTxn`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimOutboxReq {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Target outbox identifier.
  pub outbox_id: u64,
  /// Expected shard bucket owned by the calling scheduler.
  pub shard_bucket: u16,
  /// Host claiming the lease.
  pub host_id: u64,
  /// Lease duration in milliseconds.
  pub lease_ms: u64,
  /// Maximum allowed delivery attempts before dead-lettering.
  pub max_retry: u16,
  /// Current timestamp in milliseconds.
  pub now_ms: u64,
}

/// Request arguments for atomically dead-lettering an exhausted outbox row inside one `KvRelTxn`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeadLetterOutboxReq {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Target outbox identifier.
  pub outbox_id: u64,
  /// Expected shard bucket owned by the calling scheduler.
  pub shard_bucket: u16,
  /// Host performing the transition.
  pub host_id: u64,
  /// Configured hard attempt ceiling.
  pub max_retry: u16,
  /// Current timestamp in milliseconds.
  pub now_ms: u64,
}

/// Request arguments for atomically completing a fenced outbox attempt inside one `KvRelTxn`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteOutboxReq<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Target outbox identifier.
  pub outbox_id: u64,
  /// Lease owner host reporting completion.
  pub host_id: u64,
  /// Expected monotonic CAS fence token acquired at lease claim.
  pub fence_token: u64,
  /// Target state (`OUTBOX_DELIVERED`, `OUTBOX_FAILED`, or `OUTBOX_PENDING`).
  pub next_state: u8,
  /// Next scheduled attempt timestamp (`u64::MAX` for terminal states).
  pub next_attempt_ms: u64,
  /// Last SMTP status code.
  pub last_smtp_code: Option<u16>,
  /// Last internal error code.
  pub last_err_code: u16,
  /// Last dialed MX host, when resolved.
  pub mx_host: Option<&'a str>,
  /// Last bound or observed source IP, when known.
  pub src_ip: Option<IpAddr>,
  /// Current timestamp in milliseconds.
  pub now_ms: u64,
}

/// Request arguments for atomically transferring an outbox task to `new_host_id` inside one `KvRelTxn`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransferOutboxReq {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Target outbox identifier.
  pub outbox_id: u64,
  /// New owner host identifier (must be non-zero).
  pub new_host_id: u64,
  /// Current timestamp in milliseconds.
  pub now_ms: u64,
}

/// Returns `true` when `record` is eligible to be claimed or dead-lettered by `host_id` at `now_ms`.
#[must_use]
pub const fn is_outbox_claimable(record: &OutboxRecord, host_id: u64, now_ms: u64) -> bool {
  if record.next_attempt_ms > now_ms {
    return false;
  }
  match record.state {
    OUTBOX_PENDING => record.lease_owner_host_id == 0 || record.lease_owner_host_id == host_id,
    OUTBOX_LEASED => record.lease_until_ms <= now_ms,
    _ => false,
  }
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Inserts a new un-leased outbox row (`if_absent`) or updates an un-leased initial
  /// `OUTBOX_PENDING` row (`fence_token == 0`, `attempt_cnt == 0`, `lease_owner_host_id == 0`).
  ///
  /// Rejects overwriting any leased, fenced, or terminal (`OUTBOX_DELIVERED` / `OUTBOX_FAILED`)
  /// outbox record with [`Error::Conflict`].
  pub async fn put_outbox(&self, tenant_id: TenantId, record: &OutboxRecord) -> Result<()> {
    let mut row = record.clone();
    row.tenant_id = tenant_id.get();
    let mut txn = self.begin_for(tenant_id, OutboxRecord::TABLE).await?;
    let key = OutboxRecordKey {
      tenant_id: tenant_id.get(),
      outbox_id: row.outbox_id,
    };
    let mode = match OutboxRecord::get(&txn, &key).await? {
      None => PutMode::Insert,
      Some(cur) => {
        if cur.state != OUTBOX_PENDING
          || cur.fence_token != 0
          || cur.attempt_cnt != 0
          || cur.lease_owner_host_id != 0
          || row.fence_token != 0
        {
          let _ = txn.rollback().await;
          return Err(Error::Conflict);
        }
        PutMode::Update
      }
    };
    let (handle, val) = Self::encode_row_bytes(&row)?;
    txn
      .put(
        OutboxRecord::TABLE,
        &key.shard_key(),
        RowBytes::new(&handle, &val),
        mode,
      )
      .await?;
    txn.commit().await?;
    Ok(())
  }

  /// Atomically scans due `mail_outbox` identifiers up to `now_ms` using [`RelIndex::range`].
  pub async fn scan_due_outbox_ids(
    &self,
    tenant_id: TenantId,
    shard_bucket: u16,
    now_ms: u64,
    limit: usize,
  ) -> Result<Vec<u64>> {
    let txn = self.begin_for(tenant_id, OutboxRecord::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::with_capacity(24);
    try_encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint2(shard_bucket),
        Datum::Uint8(0),
      ],
      &mut start,
    )?;
    let mut end = Vec::with_capacity(24);
    if let Some(upper) = now_ms.checked_add(1) {
      try_encode_spi_key_col(
        &[
          Datum::Uint8(tenant_id.get()),
          Datum::Uint2(shard_bucket),
          Datum::Uint8(upper),
        ],
        &mut end,
      )?;
    } else {
      let mut prefix = Vec::with_capacity(16);
      try_encode_spi_key_col(
        &[Datum::Uint8(tenant_id.get()), Datum::Uint2(shard_bucket)],
        &mut prefix,
      )?;
      if let Some(upper) = ordkey::prefix_end(&prefix) {
        end = upper;
      }
    }
    let range = IndexRange::forward(shard, start, end, limit);
    let handle_li = txn
      .range(OutboxRecord::TABLE, OUTBOX_IDX_DISPATCH, &range)
      .await?;
    decode_unique_outbox_handles(&handle_li)
  }

  /// Atomically scans future non-terminal `mail_outbox` identifiers after `now_ms` using [`RelIndex::range`].
  pub async fn scan_future_outbox_ids(
    &self,
    tenant_id: TenantId,
    shard_bucket: u16,
    now_ms: u64,
    limit: usize,
  ) -> Result<Vec<u64>> {
    let Some(after) = now_ms.checked_add(1) else {
      return Ok(Vec::new());
    };
    let txn = self.begin_for(tenant_id, OutboxRecord::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::with_capacity(24);
    try_encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint2(shard_bucket),
        Datum::Uint8(after),
      ],
      &mut start,
    )?;
    let mut end = Vec::with_capacity(24);
    try_encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint2(shard_bucket),
        Datum::Uint8(u64::MAX),
      ],
      &mut end,
    )?;
    let range = IndexRange::forward(shard, start, end, limit);
    let handle_li = txn
      .range(OutboxRecord::TABLE, OUTBOX_IDX_DISPATCH, &range)
      .await?;
    decode_unique_outbox_handles(&handle_li)
  }

  /// Begins an atomic relational transaction scoped to the `mail_outbox` table.
  pub async fn begin_outbox_txn(&self, tenant_id: TenantId) -> Result<KvRelTxn<S>> {
    self.begin_for(tenant_id, OutboxRecord::TABLE).await
  }

  /// Validates claimability and stages a fenced lease inside caller-owned `txn`.
  pub async fn apply_claim_outbox_in_txn(
    &self,
    txn: &mut KvRelTxn<S>,
    req: &ClaimOutboxReq,
  ) -> Result<OutboxRecord> {
    let key = OutboxRecordKey {
      tenant_id: req.tenant_id.get(),
      outbox_id: req.outbox_id,
    };
    let Some(mut row) = OutboxRecord::get(txn, &key).await? else {
      return Err(Error::NotFound);
    };
    if row.shard_bucket != req.shard_bucket
      || !is_outbox_claimable(&row, req.host_id, req.now_ms)
      || req.max_retry == 0
      || row.attempt_cnt >= req.max_retry
    {
      return Err(Error::Conflict);
    }
    row.state = OUTBOX_LEASED;
    row.attempt_cnt = row.attempt_cnt.saturating_add(1);
    row.lease_owner_host_id = req.host_id;
    row.lease_until_ms = req.now_ms.saturating_add(req.lease_ms);
    row.fence_token = row.fence_token.saturating_add(1);
    row.updated_ms = req.now_ms;
    OutboxRecord::put(txn, &row).await?;
    Ok(row)
  }

  /// Atomically validates claimability and acquires a fenced lease inside one `KvRelTxn`.
  pub async fn claim_outbox_in_txn(&self, req: &ClaimOutboxReq) -> Result<OutboxRecord> {
    let mut txn = self.begin_outbox_txn(req.tenant_id).await?;
    let row = match self.apply_claim_outbox_in_txn(&mut txn, req).await {
      Ok(row) => row,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    txn.commit().await?;
    Ok(row)
  }

  /// Validates attempt exhaustion and stages `OUTBOX_FAILED` inside caller-owned `txn`.
  pub async fn apply_dead_letter_outbox_in_txn(
    &self,
    txn: &mut KvRelTxn<S>,
    req: &DeadLetterOutboxReq,
  ) -> Result<OutboxRecord> {
    let key = OutboxRecordKey {
      tenant_id: req.tenant_id.get(),
      outbox_id: req.outbox_id,
    };
    let Some(mut row) = OutboxRecord::get(txn, &key).await? else {
      return Err(Error::NotFound);
    };
    if row.shard_bucket != req.shard_bucket
      || !is_outbox_claimable(&row, req.host_id, req.now_ms)
      || (req.max_retry > 0 && row.attempt_cnt < req.max_retry)
    {
      return Err(Error::Conflict);
    }
    row.state = OUTBOX_FAILED;
    row.lease_owner_host_id = 0;
    row.lease_until_ms = 0;
    row.next_attempt_ms = u64::MAX;
    row.fence_token = row.fence_token.saturating_add(1);
    row.updated_ms = req.now_ms;
    OutboxRecord::put(txn, &row).await?;
    Ok(row)
  }

  /// Atomically validates attempt exhaustion and transitions the outbox row to `OUTBOX_FAILED` inside one `KvRelTxn`.
  pub async fn dead_letter_outbox_in_txn(&self, req: &DeadLetterOutboxReq) -> Result<OutboxRecord> {
    let mut txn = self.begin_outbox_txn(req.tenant_id).await?;
    let row = match self.apply_dead_letter_outbox_in_txn(&mut txn, req).await {
      Ok(row) => row,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    txn.commit().await?;
    Ok(row)
  }

  /// Verifies `(host_id, fence_token)` ownership and stages attempt completion inside caller-owned `txn`.
  pub async fn apply_complete_outbox_in_txn(
    &self,
    txn: &mut KvRelTxn<S>,
    req: &CompleteOutboxReq<'_>,
  ) -> Result<OutboxRecord> {
    if req.fence_token == 0
      || !matches!(
        req.next_state,
        OUTBOX_DELIVERED | OUTBOX_FAILED | OUTBOX_PENDING
      )
    {
      return Err(Error::InvalidArgument(
        "invalid fence_token or target outbox state",
      ));
    }
    let key = OutboxRecordKey {
      tenant_id: req.tenant_id.get(),
      outbox_id: req.outbox_id,
    };
    let Some(mut row) = OutboxRecord::get(txn, &key).await? else {
      return Err(Error::NotFound);
    };
    if row.state != OUTBOX_LEASED
      || row.lease_owner_host_id != req.host_id
      || row.fence_token == 0
      || row.fence_token != req.fence_token
    {
      return Err(Error::Conflict);
    }
    row.fence_token = row.fence_token.saturating_add(1);
    row.state = req.next_state;
    row.lease_owner_host_id = 0;
    row.lease_until_ms = 0;
    row.next_attempt_ms = req.next_attempt_ms;
    row.last_host_id = Some(req.host_id);
    if let Some(mx_host) = req.mx_host {
      let norm = mx_host.trim().trim_end_matches('.').to_ascii_lowercase();
      if !norm.is_empty() {
        row.last_mx_host = norm;
      }
    }
    match req.src_ip {
      Some(IpAddr::V4(v4)) => {
        row.set_last_src_v4(Some(v4.octets()));
        row.set_last_src_v6(None);
      }
      Some(IpAddr::V6(v6)) => {
        row.set_last_src_v6(Some(v6.octets()));
        row.set_last_src_v4(None);
      }
      None => {}
    }
    row.last_smtp_code = req.last_smtp_code;
    row.last_err_code = req.last_err_code;
    row.updated_ms = req.now_ms;
    OutboxRecord::put(txn, &row).await?;
    Ok(row)
  }

  /// Atomically verifies `(host_id, fence_token)` ownership and commits attempt completion inside one `KvRelTxn`.
  pub async fn complete_outbox_in_txn(&self, req: &CompleteOutboxReq<'_>) -> Result<OutboxRecord> {
    let mut txn = self.begin_outbox_txn(req.tenant_id).await?;
    let row = match self.apply_complete_outbox_in_txn(&mut txn, req).await {
      Ok(row) => row,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    txn.commit().await?;
    Ok(row)
  }

  /// Stages an atomic outbox task transfer to `new_host_id` and advances `fence_token` inside caller-owned `txn`.
  pub async fn apply_transfer_outbox_in_txn(
    &self,
    txn: &mut KvRelTxn<S>,
    req: &TransferOutboxReq,
  ) -> Result<OutboxRecord> {
    if req.new_host_id == 0 {
      return Err(Error::InvalidArgument(
        "transfer target host must be non-zero",
      ));
    }
    let key = OutboxRecordKey {
      tenant_id: req.tenant_id.get(),
      outbox_id: req.outbox_id,
    };
    let Some(mut row) = OutboxRecord::get(txn, &key).await? else {
      return Err(Error::NotFound);
    };
    match row.state {
      OUTBOX_PENDING | OUTBOX_LEASED => {}
      OUTBOX_DELIVERED | OUTBOX_FAILED => return Err(Error::Conflict),
      _ => return Err(Error::InvalidRow("unknown outbox state")),
    }
    row.state = OUTBOX_PENDING;
    row.lease_owner_host_id = req.new_host_id;
    row.lease_until_ms = 0;
    row.next_attempt_ms = req.now_ms;
    row.fence_token = row.fence_token.saturating_add(1);
    row.updated_ms = req.now_ms;
    OutboxRecord::put(txn, &row).await?;
    Ok(row)
  }

  /// Atomically transfers a non-terminal outbox task to `new_host_id` and advances `fence_token` inside one `KvRelTxn`.
  pub async fn transfer_outbox_in_txn(&self, req: &TransferOutboxReq) -> Result<OutboxRecord> {
    let mut txn = self.begin_outbox_txn(req.tenant_id).await?;
    let row = match self.apply_transfer_outbox_in_txn(&mut txn, req).await {
      Ok(row) => row,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    txn.commit().await?;
    Ok(row)
  }
}

fn decode_unique_outbox_handles(handle_li: &[Handle]) -> Result<Vec<u64>> {
  let mut seen = HashSet::with_capacity(handle_li.len());
  let mut out = Vec::with_capacity(handle_li.len());
  for handle in handle_li {
    let decoded = OutboxRecordKey::decode(handle.as_slice())?;
    if seen.insert(decoded.outbox_id) {
      out.push(decoded.outbox_id);
    }
  }
  Ok(out)
}
