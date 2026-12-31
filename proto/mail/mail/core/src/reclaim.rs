//! Crash-safe reclamation of unpublished and unreferenced mail message objects.

mod publish;
mod refs;

use core::mem;

use anydb_spi_kv::{KeyRange, KeyVersion, KvPair, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{DeleteCond, ObjKey, ObjStore};
use anydb_spi_rel::{
  RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey,
  colocated_tenant_row_prefix, colocated_tenant_tag_key, decode_static_row_at,
  discover_colocated_tenants,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{RowScratch, TenantId};
use ihash::{HashSet, HashSetExt};
pub(crate) use refs::CandidateRefFilter;

use crate::{
  error::{Error, Result},
  key::{attachment_object_key, forward_object_key, raw_object_key, worker_object_key},
  model::{MessageRecord, OUTBOX_LEASED, OUTBOX_PENDING, ObjBlobRef},
  model_forward::{MailForwardTokenIdxRecord, MailForwardTokenIdxRecordKey},
  platform::{MailPlane, RelTxnRawWriter, current_ms},
};

pub(crate) const RECLAIM_KIND_PENDING_PUBLISH: u8 = 1;
pub(crate) const RECLAIM_KIND_PENDING_DELETE: u8 = 2;
pub(crate) const RECLAIM_KIND_PUBLISHED: u8 = 3;
pub(crate) const RECLAIM_BODY_MAILBOX: u8 = 0;
pub(crate) const RECLAIM_BODY_FORWARD: u8 = 1;
pub(crate) const RECLAIM_BODY_WORKER: u8 = 2;
const RECLAIM_TAG: u8 = b'g';
const PUBLISH_LOCK_TAG: u8 = b'l';
const RECLAIM_CURSOR_TAG: u8 = b'c';
const RECLAIM_SCAN_BATCH: usize = 256;
pub(crate) const PUBLISH_LEASE_MS: u64 = 30_000;
pub(crate) const FORWARD_RATE_KEY_PREFIX: &[u8] = b"mail_fwd_rate\x00";
/// Summary returned by one mail object reclamation pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReclaimReport {
  /// Number of object keys deleted from `ObjStore`.
  pub deleted_obj_cnt: usize,
  /// Number of reclaim queue entries resolved and removed from KV.
  pub resolved_entry_cnt: usize,
  /// Number of reclaim queue entries kept because active references remain.
  pub deferred_entry_cnt: usize,
}

impl ReclaimReport {
  fn absorb(&mut self, part: Self) {
    self.deleted_obj_cnt = self.deleted_obj_cnt.saturating_add(part.deleted_obj_cnt);
    self.resolved_entry_cnt = self
      .resolved_entry_cnt
      .saturating_add(part.resolved_entry_cnt);
    self.deferred_entry_cnt = self
      .deferred_entry_cnt
      .saturating_add(part.deferred_entry_cnt);
  }
}

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub(crate) struct MailObjReclaimEntry {
  pub(crate) kind: u8,
  pub(crate) body_kind: u8,
  pub(crate) tenant_id: u64,
  pub(crate) account_id: u64,
  pub(crate) message_id: u64,
  pub(crate) attachment_cnt: u16,
  pub(crate) part_idx_li: Vec<u16>,
  pub(crate) raw_pending: bool,
  pub(crate) created_ms: u64,
  #[icode(default)]
  pub(crate) publish_token: u64,
  #[icode(default)]
  pub(crate) lease_until_ms: u64,
}

/// Magic header identifying serialized [`MailEventPayload`] frames.
pub const MAIL_EVENT_PAYLOAD_MAGIC: [u8; 4] = *b"MLEP";

/// Current wire format version for [`MailEventPayload`].
pub const MAIL_EVENT_PAYLOAD_VERSION: u8 = 1;

/// Compact binary event payload attached to mail path triggers.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct MailEventPayload {
  /// Message identifier when one was stored.
  pub message_id: u64,
  /// Outbox identifier when one was queued.
  pub outbox_id: u64,
  /// Account identifier when known.
  pub account_id: u64,
  /// Raw message blob locator.
  pub raw_blob_ref: ObjBlobRef,
  /// Message byte size.
  pub total_size_byte: u64,
  /// Causal trace identifier.
  pub trace_id: u64,
  /// Causal hop depth.
  pub hop_depth: u8,
  /// Inbound SPF/DKIM/DMARC/ARC pass bitmask (`ML21`).
  #[icode(default)]
  pub auth_result_mask: u16,
  /// Encoded RFC 8617 ARC validation status (`ARC_STATUS_*`, `ML21`).
  #[icode(default)]
  pub arc_status: u8,
}

impl MailEventPayload {
  /// Encodes this event payload with a fixed magic and version frame header.
  pub fn encode(&self) -> Vec<u8> {
    let body = icode::encode(self);
    let mut out = Vec::with_capacity(MAIL_EVENT_PAYLOAD_MAGIC.len() + 1 + body.len());
    out.extend_from_slice(&MAIL_EVENT_PAYLOAD_MAGIC);
    out.push(MAIL_EVENT_PAYLOAD_VERSION);
    out.extend_from_slice(&body);
    out
  }
  /// Decodes one framed [`MailEventPayload`], rejecting invalid magic, version, or corrupt bytes.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let Some(rest) = raw.strip_prefix(&MAIL_EVENT_PAYLOAD_MAGIC) else {
      return Err(Error::InvalidRow("invalid mail event payload magic"));
    };
    let Some((&version, body)) = rest.split_first() else {
      return Err(Error::InvalidRow("truncated mail event payload version"));
    };
    if version != MAIL_EVENT_PAYLOAD_VERSION {
      return Err(Error::InvalidRow("unsupported mail event payload version"));
    }
    icode::decode(body).map_err(|_| Error::InvalidRow("corrupt mail event payload"))
  }
}

fn table_tag_prefix(tenant_id: TenantId, tag: u8) -> Vec<u8> {
  colocated_tenant_tag_key(tenant_id.get(), MessageRecord::TABLE, tag)
}

pub(crate) fn reclaim_prefix(tenant_id: TenantId) -> Vec<u8> {
  table_tag_prefix(tenant_id, RECLAIM_TAG)
}

pub(crate) fn publish_lock_key(tenant_id: TenantId, account_id: u64, message_id: u64) -> Vec<u8> {
  let mut out = table_tag_prefix(tenant_id, PUBLISH_LOCK_TAG);
  out.extend_from_slice(&account_id.to_be_bytes());
  out.extend_from_slice(&message_id.to_be_bytes());
  out
}

fn reclaim_cursor_key(tenant_id: TenantId) -> Vec<u8> {
  table_tag_prefix(tenant_id, RECLAIM_CURSOR_TAG)
}

pub(crate) fn reclaim_key(tenant_id: TenantId, account_id: u64, message_id: u64) -> Vec<u8> {
  reclaim_key_for(tenant_id, RECLAIM_BODY_MAILBOX, account_id, message_id)
}

pub(crate) fn reclaim_key_for(
  tenant_id: TenantId,
  body_kind: u8,
  account_id: u64,
  object_id: u64,
) -> Vec<u8> {
  let mut out = reclaim_prefix(tenant_id);
  if body_kind != RECLAIM_BODY_MAILBOX {
    out.push(body_kind);
  }
  out.extend_from_slice(&account_id.to_be_bytes());
  out.extend_from_slice(&object_id.to_be_bytes());
  out
}

pub(crate) fn trigger_outbox_row_prefix(tenant_id: TenantId) -> Vec<u8> {
  colocated_tenant_row_prefix(tenant_id.get(), sys_table_id::OUTBOX)
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Stages an atomic forward-body reclaim entry inside an open `RelTxnRawWriter`.
  pub fn stage_forward_reclaim_in_writer(
    writer: &mut RelTxnRawWriter<'_, S>,
    tenant_id: TenantId,
    outbox_id: u64,
    now_ms: u64,
  ) -> Result<()> {
    let key = reclaim_key_for(tenant_id, RECLAIM_BODY_FORWARD, 0, outbox_id);
    let entry = MailObjReclaimEntry {
      kind: RECLAIM_KIND_PENDING_DELETE,
      body_kind: RECLAIM_BODY_FORWARD,
      tenant_id: tenant_id.get(),
      account_id: 0,
      message_id: outbox_id,
      attachment_cnt: 0,
      part_idx_li: Vec::new(),
      raw_pending: true,
      created_ms: now_ms,
      publish_token: 0,
      lease_until_ms: 0,
    };
    writer.put_raw(key, icode::encode(&entry))
  }
  /// Stages an atomic Worker-body reclaim entry inside an open `RelTxnRawWriter`.
  pub fn stage_worker_reclaim_in_writer(
    writer: &mut RelTxnRawWriter<'_, S>,
    tenant_id: TenantId,
    message_id: u64,
    now_ms: u64,
  ) -> Result<()> {
    let key = reclaim_key_for(tenant_id, RECLAIM_BODY_WORKER, 0, message_id);
    let entry = MailObjReclaimEntry {
      kind: RECLAIM_KIND_PENDING_DELETE,
      body_kind: RECLAIM_BODY_WORKER,
      tenant_id: tenant_id.get(),
      account_id: 0,
      message_id,
      attachment_cnt: 0,
      part_idx_li: Vec::new(),
      raw_pending: true,
      created_ms: now_ms,
      publish_token: 0,
      lease_until_ms: 0,
    };
    writer.put_raw(key, icode::encode(&entry))
  }
  /// Registers a forward outbox body for deferred crash-safe object reclamation.
  pub async fn register_forward_reclaim(
    &self,
    tenant_id: TenantId,
    outbox_id: u64,
    now_ms: u64,
  ) -> Result<()> {
    let entry = MailObjReclaimEntry {
      kind: RECLAIM_KIND_PENDING_DELETE,
      body_kind: RECLAIM_BODY_FORWARD,
      tenant_id: tenant_id.get(),
      account_id: 0,
      message_id: outbox_id,
      attachment_cnt: 0,
      part_idx_li: Vec::new(),
      raw_pending: true,
      created_ms: now_ms,
      publish_token: 0,
      lease_until_ms: 0,
    };
    self.put_reclaim_entry(&entry).await
  }
  /// Registers a Worker-routed email body for deferred crash-safe object reclamation.
  pub async fn register_worker_reclaim(
    &self,
    tenant_id: TenantId,
    message_id: u64,
    now_ms: u64,
  ) -> Result<()> {
    let entry = MailObjReclaimEntry {
      kind: RECLAIM_KIND_PENDING_DELETE,
      body_kind: RECLAIM_BODY_WORKER,
      tenant_id: tenant_id.get(),
      account_id: 0,
      message_id,
      attachment_cnt: 0,
      part_idx_li: Vec::new(),
      raw_pending: true,
      created_ms: now_ms,
      publish_token: 0,
      lease_until_ms: 0,
    };
    self.put_reclaim_entry(&entry).await
  }
  pub(crate) async fn put_reclaim_entry(&self, entry: &MailObjReclaimEntry) -> Result<()> {
    let Some(tenant_id) = TenantId::new(entry.tenant_id) else {
      return Err(Error::InvalidArgument("zero tenant id"));
    };
    let key = reclaim_key_for(
      tenant_id,
      entry.body_kind,
      entry.account_id,
      entry.message_id,
    );
    let fence = self.store().shard_fence(&key)?;
    self
      .store()
      .write_batch(
        &[fence],
        &[WriteItem {
          key,
          op: WriteOp::Put(icode::encode(entry)),
          cond: WriteCond::None,
        }],
        None,
      )
      .await?;
    Ok(())
  }

  async fn load_reclaim_cursor(
    &self,
    tenant_id: TenantId,
    prefix: &[u8],
    end: &[u8],
  ) -> Result<Option<Vec<u8>>> {
    let key = reclaim_cursor_key(tenant_id);
    let Some(cur) = self.store().get(&key, None, None).await? else {
      return Ok(None);
    };
    if cur.starts_with(prefix) && cur.as_slice() < end {
      Ok(Some(cur))
    } else {
      Ok(None)
    }
  }

  async fn save_reclaim_cursor(&self, tenant_id: TenantId, cursor: &[u8]) -> Result<()> {
    let key = reclaim_cursor_key(tenant_id);
    let fence = self.store().shard_fence(&key)?;
    self
      .store()
      .write_batch(
        &[fence],
        &[WriteItem {
          key,
          op: WriteOp::Put(cursor.to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await?;
    Ok(())
  }

  async fn clear_reclaim_cursor(&self, tenant_id: TenantId) -> Result<()> {
    let key = reclaim_cursor_key(tenant_id);
    let fence = self.store().shard_fence(&key)?;
    self
      .store()
      .write_batch(
        &[fence],
        &[WriteItem {
          key,
          op: WriteOp::Delete,
          cond: WriteCond::None,
        }],
        None,
      )
      .await?;
    Ok(())
  }

  /// Processes one bounded page of reclaim entries. Any entry whose references cannot be read or
  /// decoded is kept in place and the error is propagated so nothing is deleted on doubt.
  async fn process_reclaim_page(
    &self,
    tenant_id: TenantId,
    pair_li: &[KvPair],
    now_ms: u64,
    report: &mut ReclaimReport,
  ) -> Result<()> {
    let mut candidate_li: Vec<(Vec<u8>, MailObjReclaimEntry, KeyVersion)> =
      Vec::with_capacity(pair_li.len());
    let mut need_raw_refs = false;

    for pair in pair_li {
      let Some(cur) = self.store().get_versioned(&pair.key, None, None).await? else {
        continue;
      };
      let entry = icode::decode::<MailObjReclaimEntry>(&cur.val)
        .map_err(|_| Error::InvalidRow("mail reclaim entry decode"))?;

      match (entry.body_kind, entry.kind) {
        (RECLAIM_BODY_MAILBOX, RECLAIM_KIND_PUBLISHED) => {
          if self
            .delete_reclaim_entry_if_version(&pair.key, cur.version)
            .await?
          {
            report.resolved_entry_cnt += 1;
          }
        }
        (RECLAIM_BODY_MAILBOX, RECLAIM_KIND_PENDING_PUBLISH) => {
          if self
            .get_message(tenant_id, entry.account_id, entry.message_id)
            .await?
            .is_some()
          {
            if self
              .delete_reclaim_entry_if_version(&pair.key, cur.version)
              .await?
            {
              report.resolved_entry_cnt += 1;
            }
            continue;
          }

          let expired = entry.lease_until_ms > 0 && now_ms >= entry.lease_until_ms;
          let active_locked = if expired {
            false
          } else {
            self
              .is_publish_locked(tenant_id, entry.account_id, entry.message_id)
              .await?
          };
          if active_locked {
            report.deferred_entry_cnt += 1;
            continue;
          }

          // Revoke the persistent publish record via CAS before deleting any staged objects.
          let Some((revoked_entry, revoked_ver)) = self
            .revoke_pending_publish_if_version(&pair.key, &entry, cur.version)
            .await?
          else {
            report.deferred_entry_cnt += 1;
            continue;
          };
          if revoked_entry.raw_pending {
            need_raw_refs = true;
          }
          candidate_li.push((pair.key.clone(), revoked_entry, revoked_ver));
        }
        (RECLAIM_BODY_MAILBOX, RECLAIM_KIND_PENDING_DELETE) => {
          if self
            .get_message(tenant_id, entry.account_id, entry.message_id)
            .await?
            .is_some()
          {
            report.deferred_entry_cnt += 1;
            continue;
          }
          if entry.raw_pending {
            need_raw_refs = true;
          }
          candidate_li.push((pair.key.clone(), entry, cur.version));
        }
        (RECLAIM_BODY_FORWARD, RECLAIM_KIND_PENDING_DELETE) => {
          if let Some(outbox) = self.get_outbox(tenant_id, entry.message_id).await?
            && matches!(outbox.state, OUTBOX_PENDING | OUTBOX_LEASED)
          {
            report.deferred_entry_cnt += 1;
            continue;
          }
          if entry.raw_pending {
            need_raw_refs = true;
          }
          candidate_li.push((pair.key.clone(), entry, cur.version));
        }
        (RECLAIM_BODY_WORKER, RECLAIM_KIND_PENDING_DELETE) => {
          if entry.raw_pending {
            need_raw_refs = true;
          }
          candidate_li.push((pair.key.clone(), entry, cur.version));
        }
        _ => return Err(Error::InvalidRow("unknown mail reclaim entry kind")),
      }
    }

    if candidate_li.is_empty() {
      return Ok(());
    }

    let ref_set = if need_raw_refs {
      let filter = CandidateRefFilter::from_candidates(tenant_id, &candidate_li);
      Some(
        self
          .collect_active_raw_refs_for(tenant_id, Some(&filter))
          .await?,
      )
    } else {
      None
    };

    for (kv_key, mut entry, kv_ver) in candidate_li {
      let mut part_set = HashSet::new();
      let mut part_li = Vec::new();
      for &part_idx in &entry.part_idx_li {
        if part_set.insert(part_idx) {
          part_li.push(part_idx);
        }
      }
      if part_li.is_empty() && entry.attachment_cnt > 0 {
        for part_idx in 0..entry.attachment_cnt {
          if part_set.insert(part_idx) {
            part_li.push(part_idx);
          }
        }
      }

      let had_attachments = !part_li.is_empty();
      for part_idx in part_li {
        let key_text = attachment_object_key(
          tenant_id.get(),
          entry.account_id,
          entry.message_id,
          part_idx,
        );
        let obj_key = ObjKey::parse(&key_text)?;
        if self.obj.delete(&obj_key, DeleteCond::any()).await? {
          report.deleted_obj_cnt += 1;
        }
      }
      entry.part_idx_li.clear();
      entry.attachment_cnt = 0;

      if entry.raw_pending {
        let raw_key_text = match entry.body_kind {
          RECLAIM_BODY_FORWARD => forward_object_key(tenant_id.get(), entry.message_id),
          RECLAIM_BODY_WORKER => worker_object_key(tenant_id.get(), entry.message_id),
          _ => raw_object_key(tenant_id.get(), entry.account_id, entry.message_id),
        };
        let still_referenced = ref_set.as_ref().is_some_and(|refs| match entry.body_kind {
          RECLAIM_BODY_FORWARD | RECLAIM_BODY_WORKER => refs.contains_key(&raw_key_text),
          _ => refs.contains(tenant_id, entry.account_id, entry.message_id),
        });
        if still_referenced {
          if had_attachments {
            let _ = self
              .put_reclaim_entry_if_version(&kv_key, &entry, kv_ver)
              .await?;
          }
          report.deferred_entry_cnt += 1;
          continue;
        }
        let raw_key = ObjKey::parse(&raw_key_text)?;
        if self.obj.delete(&raw_key, DeleteCond::any()).await? {
          report.deleted_obj_cnt += 1;
        }
        entry.raw_pending = false;
      }

      if self
        .delete_reclaim_entry_if_version(&kv_key, kv_ver)
        .await?
      {
        report.resolved_entry_cnt += 1;
      }
    }

    Ok(())
  }

  /// Reclaims unpublished or deleted message bodies and attachments for `tenant_id`
  /// whose catalog rows, outbox entries, and trigger event references have all cleared.
  pub async fn reclaim_unreferenced_objects(&self, tenant_id: TenantId) -> Result<ReclaimReport> {
    self
      .reclaim_unreferenced_objects_limited(tenant_id, usize::MAX)
      .await
  }

  /// Bounded variant of [`Self::reclaim_unreferenced_objects`] processing up to `limit` queue entries.
  pub async fn reclaim_unreferenced_objects_limited(
    &self,
    tenant_id: TenantId,
    limit: usize,
  ) -> Result<ReclaimReport> {
    self
      .reclaim_unreferenced_objects_limited_at(tenant_id, limit, current_ms())
      .await
  }

  /// Bounded reclamation pass evaluated at explicit wall-clock timestamp `now_ms`.
  pub async fn reclaim_unreferenced_objects_limited_at(
    &self,
    tenant_id: TenantId,
    limit: usize,
    now_ms: u64,
  ) -> Result<ReclaimReport> {
    if limit == 0 {
      return Ok(ReclaimReport::default());
    }
    let prefix = reclaim_prefix(tenant_id);
    let Some(end) = ordkey::prefix_end(&prefix) else {
      return Err(Error::InvalidRow("unbounded mail reclaim prefix"));
    };

    let reset_cursor = limit == usize::MAX;
    let saved_cursor = if reset_cursor {
      None
    } else {
      self.load_reclaim_cursor(tenant_id, &prefix, &end).await?
    };

    let mut scan_start = saved_cursor.clone().unwrap_or_else(|| prefix.clone());
    let mut scan_end = end;
    let mut wrapped = false;
    let mut processed = 0usize;
    let mut next_cursor: Option<Vec<u8>> = None;
    let mut report = ReclaimReport::default();

    while processed < limit {
      let page_limit = (limit - processed).min(RECLAIM_SCAN_BATCH);
      let range = KeyRange::forward(scan_start.clone(), scan_end.clone(), page_limit);
      let pair_li = self.store().scan(&range, None, None).await?;
      let fetched = pair_li.len();
      let last_key = pair_li.last().map(|p| p.key.clone());

      if !pair_li.is_empty() {
        self
          .process_reclaim_page(tenant_id, &pair_li, now_ms, &mut report)
          .await?;
      }
      processed += fetched;

      if fetched < page_limit {
        if !wrapped && let Some(orig_cursor) = saved_cursor.as_ref() {
          wrapped = true;
          scan_start = prefix.clone();
          scan_end = orig_cursor.clone();
          next_cursor = None;
          continue;
        }
        next_cursor = None;
        break;
      }

      let Some(mut cur) = last_key else {
        next_cursor = None;
        break;
      };
      cur.push(0);
      scan_start = cur.clone();
      next_cursor = Some(cur);
    }

    if reset_cursor {
      if self
        .load_reclaim_cursor(tenant_id, &prefix, &scan_end)
        .await?
        .is_some()
      {
        self.clear_reclaim_cursor(tenant_id).await?;
      }
    } else if let Some(cur) = next_cursor {
      self.save_reclaim_cursor(tenant_id, &cur).await?;
    } else if saved_cursor.is_some() {
      self.clear_reclaim_cursor(tenant_id).await?;
    }

    Ok(report)
  }

  /// Reclaims unreferenced mail objects across all discovered tenant shards.
  pub async fn reclaim_all_unreferenced_objects(
    &self,
    limit_per_tenant: usize,
  ) -> Result<ReclaimReport> {
    let mut total = ReclaimReport::default();
    let mut first_err: Option<Error> = None;
    for tenant_id in discover_colocated_tenants(self.store()).await? {
      // Isolate per-tenant failures so one unreadable tenant never blocks the others.
      match self
        .reclaim_unreferenced_objects_limited(tenant_id, limit_per_tenant)
        .await
      {
        Ok(part) => total.absorb(part),
        Err(err) => {
          if first_err.is_none() {
            first_err = Some(err);
          }
        }
      }
    }
    match self
      .reclaim_expired_forward_tokens(limit_per_tenant, current_ms())
      .await
    {
      Ok(cnt) => {
        total.resolved_entry_cnt = total.resolved_entry_cnt.saturating_add(cnt);
      }
      Err(err) => {
        if first_err.is_none() {
          first_err = Some(err);
        }
      }
    }
    if let Some(err) = first_err {
      return Err(err);
    }
    Ok(total)
  }

  /// Lazily deletes expired or already-consumed rows from `mail_forward_token_idx` (58),
  /// streaming pages and stopping as soon as `limit` reclaimable rows are collected.
  pub async fn reclaim_expired_forward_tokens(&self, limit: usize, now_ms: u64) -> Result<usize> {
    if limit == 0 {
      return Ok(0);
    }
    let mut to_delete = Vec::with_capacity(limit.min(RECLAIM_SCAN_BATCH));
    let mut txn = self
      .begin_for(TenantId::ROOT, MailForwardTokenIdxRecord::TABLE)
      .await?;
    let res: Result<usize> = async {
      let mut start_handle = Vec::new();
      let mut batch = RowBatch::new();
      let mut scratch = RowScratch::new();
      while to_delete.len() < limit {
        let page_limit = (limit - to_delete.len()).min(RECLAIM_SCAN_BATCH);
        let range = RowRange {
          shard: ShardKey::empty(),
          start: mem::take(&mut start_handle),
          end: Vec::new(),
          reverse: false,
          limit: page_limit,
        };
        let mut scan = txn.scan(MailForwardTokenIdxRecord::TABLE, &range).await?;
        let mut page_rows = 0usize;
        while to_delete.len() < limit && scan.next_batch(&mut batch, page_limit).await? > 0 {
          for raw in batch.iter() {
            page_rows = page_rows.saturating_add(1);
            start_handle = raw.handle.to_vec();
            start_handle.push(0);
            scratch.clear();
            let row = decode_static_row_at::<MailForwardTokenIdxRecord>(
              MailForwardTokenIdxRecord::TABLE,
              raw.shard,
              raw.handle,
              raw.val,
              &mut scratch,
            )?;
            if !row.token_hash.starts_with(FORWARD_RATE_KEY_PREFIX)
              && (row.used_ms > 0 || (row.expires_ms > 0 && now_ms >= row.expires_ms))
            {
              to_delete.push(MailForwardTokenIdxRecordKey {
                token_hash: row.token_hash,
              });
              if to_delete.len() >= limit {
                break;
              }
            }
          }
        }
        if page_rows < page_limit {
          break;
        }
      }
      let removed = to_delete.len();
      for key in to_delete {
        MailForwardTokenIdxRecord::remove(&mut txn, &key).await?;
      }
      Ok(removed)
    }
    .await;
    match res {
      Ok(removed) if removed > 0 => {
        txn.commit().await?;
        Ok(removed)
      }
      Ok(_) => {
        txn.rollback().await?;
        Ok(0)
      }
      Err(err) => {
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }
}
