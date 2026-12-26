//! Crash-safe reclamation of unpublished and unreferenced mail message objects.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_rel_sys::OutboxEntry;
use anydb_spi_kv::{
  KeyRange, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::{DeleteCond, ObjKey, ObjStore};
use anydb_spi_rel::{RelRow, decode_static_row_with};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{EngineId, RowScratch, TenantId};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  key::{attachment_object_key, forward_object_key, raw_object_key, worker_object_key},
  model::{MessageRecord, OUTBOX_LEASED, OUTBOX_PENDING, ObjBlobRef},
  platform::{MailPlane, RelTxnRawWriter},
};

pub(crate) const RECLAIM_KIND_PENDING_PUBLISH: u8 = 1;
pub(crate) const RECLAIM_KIND_PENDING_DELETE: u8 = 2;
pub(crate) const RECLAIM_BODY_MAILBOX: u8 = 0;
pub(crate) const RECLAIM_BODY_FORWARD: u8 = 1;
pub(crate) const RECLAIM_BODY_WORKER: u8 = 2;
const RECLAIM_TAG: u8 = b'g';
const RECLAIM_SCAN_BATCH: usize = 256;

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

/// Non-blocking in-memory guard marking `message_id` as actively publishing on this plane.
pub(crate) struct ActivePublishGuard {
  active_set: Rc<RefCell<HashSet<u64>>>,
  message_id: u64,
}

impl ActivePublishGuard {
  pub(crate) fn enter(active_set: &Rc<RefCell<HashSet<u64>>>, message_id: u64) -> Self {
    active_set.borrow_mut().insert(message_id);
    Self {
      active_set: Rc::clone(active_set),
      message_id,
    }
  }
}

impl Drop for ActivePublishGuard {
  fn drop(&mut self) {
    self.active_set.borrow_mut().remove(&self.message_id);
  }
}

pub(crate) fn reclaim_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = Vec::with_capacity(19);
  out.push(b's');
  out.push(8);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&MessageRecord::TABLE.get().to_be_bytes());
  out.push(RECLAIM_TAG);
  out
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

fn trigger_outbox_row_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = Vec::with_capacity(19);
  out.push(b's');
  out.push(8);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&sys_table_id::OUTBOX.get().to_be_bytes());
  out.push(b'r');
  out
}

type MsgHashMap = HashMap<(u64, u64), Option<[u8; 32]>>;
type BlobHashMap = HashMap<u64, Option<[u8; 32]>>;

pub(crate) struct ActiveMailRefSet {
  msg_hash_map: MsgHashMap,
  blob_hash_map: BlobHashMap,
}

impl ActiveMailRefSet {
  fn new() -> Self {
    Self {
      msg_hash_map: HashMap::new(),
      blob_hash_map: HashMap::new(),
    }
  }

  fn record_msg(&mut self, account_id: u64, message_id: u64, content_hash: Option<[u8; 32]>) {
    if message_id > 0 {
      self
        .msg_hash_map
        .entry((account_id, message_id))
        .and_modify(|cur| {
          if cur.is_none() {
            *cur = content_hash;
          }
        })
        .or_insert(content_hash);
    }
  }

  fn record_blob(&mut self, blob_ref: &ObjBlobRef) {
    if blob_ref.obj_key_hash != 0 {
      let hash = (blob_ref.size_byte > 0).then_some(blob_ref.content_hash);
      self
        .blob_hash_map
        .entry(blob_ref.obj_key_hash)
        .and_modify(|cur| {
          if cur.is_none() {
            *cur = hash;
          }
        })
        .or_insert(hash);
    }
  }

  pub(crate) fn contains(&self, tenant_id: TenantId, account_id: u64, message_id: u64) -> bool {
    if self.msg_hash_map.contains_key(&(account_id, message_id)) {
      return true;
    }
    let raw_key = if account_id == 0 {
      worker_object_key(tenant_id.get(), message_id)
    } else {
      raw_object_key(tenant_id.get(), account_id, message_id)
    };
    self.contains_key(&raw_key)
  }

  pub(crate) fn contains_key(&self, object_key: &str) -> bool {
    self
      .blob_hash_map
      .contains_key(&ihash::hash64(object_key.as_bytes()))
  }

  pub(crate) fn content_hash(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
  ) -> Option<[u8; 32]> {
    if let Some(hash) = self
      .msg_hash_map
      .get(&(account_id, message_id))
      .copied()
      .flatten()
    {
      return Some(hash);
    }
    let raw_key = if account_id == 0 {
      worker_object_key(tenant_id.get(), message_id)
    } else {
      raw_object_key(tenant_id.get(), account_id, message_id)
    };
    self
      .blob_hash_map
      .get(&ihash::hash64(raw_key.as_bytes()))
      .copied()
      .flatten()
  }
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
    self.put_reclaim_entry_raw(&key, entry).await
  }

  pub(crate) async fn put_reclaim_entry_raw(
    &self,
    key: &[u8],
    entry: &MailObjReclaimEntry,
  ) -> Result<()> {
    let fence = self.store().shard_fence(key)?;
    let val = icode::encode(entry);
    self
      .store()
      .write_batch(
        &[fence],
        &[WriteItem {
          key: key.to_vec(),
          op: WriteOp::Put(val),
          cond: WriteCond::None,
        }],
        None,
      )
      .await?;
    Ok(())
  }

  pub(crate) async fn delete_reclaim_entry(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
  ) -> Result<()> {
    let key = reclaim_key(tenant_id, account_id, message_id);
    self.delete_reclaim_entry_raw(&key).await
  }

  pub(crate) async fn delete_reclaim_entry_raw(&self, key: &[u8]) -> Result<()> {
    let fence = self.store().shard_fence(key)?;
    let mut txn = self.store().begin(None).await?;
    txn
      .lock_keys(&[key], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
      .await?;
    txn.delete(key.to_vec())?;
    txn.commit(&[fence], None).await?;
    Ok(())
  }

  pub(crate) async fn collect_active_raw_refs(
    &self,
    tenant_id: TenantId,
  ) -> Result<ActiveMailRefSet> {
    let mut ref_set = ActiveMailRefSet::new();

    for row in self.list_outbox(tenant_id).await? {
      if !matches!(row.state, OUTBOX_PENDING | OUTBOX_LEASED) {
        continue;
      }
      let blob_opt = row.raw_blob_ref().ok();
      let content_hash = blob_opt
        .as_ref()
        .filter(|b_ref| b_ref.size_byte > 0)
        .map(|b_ref| b_ref.content_hash);
      if let Some(account_id) = row.account_id
        && row.message_id > 0
      {
        ref_set.record_msg(account_id, row.message_id, content_hash);
      }
      if let Some(b_ref) = blob_opt {
        ref_set.record_blob(&b_ref);
      }
    }

    let prefix = trigger_outbox_row_prefix(tenant_id);
    let Some(end) = ordkey::prefix_end(&prefix) else {
      return Err(Error::InvalidRow("unbounded trigger outbox prefix"));
    };
    let mut cursor = prefix;
    let mut scratch = RowScratch::new();
    loop {
      let range = KeyRange::forward(cursor, end.clone(), RECLAIM_SCAN_BATCH);
      let pair_li = self.store().scan(&range, None, None).await?;
      let fetched = pair_li.len();
      let mut last_key: Option<Vec<u8>> = None;
      for pair in pair_li {
        last_key = Some(pair.key);
        scratch.clear();
        let Ok(entry) = decode_static_row_with::<OutboxEntry>(&pair.val, &mut scratch) else {
          continue;
        };
        if let Ok(env) = entry.decode_envelope() {
          if env.engine_id == EngineId::MAIL.get() && !env.inline_payload.is_empty() {
            let ev = MailEventPayload::decode(&env.inline_payload)?;
            let hash = (ev.raw_blob_ref.size_byte > 0).then_some(ev.raw_blob_ref.content_hash);
            ref_set.record_msg(ev.account_id, ev.message_id, hash);
            ref_set.record_blob(&ev.raw_blob_ref);
          }
        } else if !entry.payload.is_empty() {
          let ev = MailEventPayload::decode(&entry.payload)?;
          let hash = (ev.raw_blob_ref.size_byte > 0).then_some(ev.raw_blob_ref.content_hash);
          ref_set.record_msg(ev.account_id, ev.message_id, hash);
          ref_set.record_blob(&ev.raw_blob_ref);
        }
      }
      if fetched < RECLAIM_SCAN_BATCH {
        break;
      }
      let Some(mut next_cursor) = last_key else {
        break;
      };
      next_cursor.push(0);
      cursor = next_cursor;
    }

    Ok(ref_set)
  }

  async fn scan_reclaim_entries(
    &self,
    tenant_id: TenantId,
    limit: usize,
  ) -> Result<Vec<(Vec<u8>, MailObjReclaimEntry)>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let prefix = reclaim_prefix(tenant_id);
    let Some(end) = ordkey::prefix_end(&prefix) else {
      return Err(Error::InvalidRow("unbounded mail reclaim prefix"));
    };
    let mut cursor = prefix;
    let mut entry_li = Vec::new();
    while entry_li.len() < limit {
      let page_limit = (limit - entry_li.len()).min(RECLAIM_SCAN_BATCH);
      let range = KeyRange::forward(cursor, end.clone(), page_limit);
      let pair_li = self.store().scan(&range, None, None).await?;
      let fetched = pair_li.len();
      let mut last_key: Option<Vec<u8>> = None;
      for pair in pair_li {
        last_key = Some(pair.key.clone());
        let decoded = icode::decode::<MailObjReclaimEntry>(&pair.val)
          .map_err(|_| Error::InvalidRow("mail reclaim entry decode"))?;
        entry_li.push((pair.key, decoded));
      }
      if fetched < page_limit {
        break;
      }
      let Some(mut next_cursor) = last_key else {
        break;
      };
      next_cursor.push(0);
      cursor = next_cursor;
    }
    Ok(entry_li)
  }

  /// Discovers distinct colocated tenant shards in `O(T)` without scanning rows.
  async fn discover_tenant_li(&self) -> Result<Vec<TenantId>> {
    let mut tenant_li = Vec::new();
    let mut cursor = vec![b's', 8];
    let end = vec![b's', 9];
    loop {
      let range = KeyRange::forward(cursor, end.clone(), 1);
      let pair_li = self.store().scan(&range, None, None).await?;
      let Some(pair) = pair_li.into_iter().next() else {
        break;
      };
      if pair.key.len() < 10 || pair.key[0] != b's' || pair.key[1] != 8 {
        let mut next = pair.key;
        next.push(0);
        cursor = next;
        continue;
      }
      let Ok(raw_bytes) = <[u8; 8]>::try_from(&pair.key[2..10]) else {
        break;
      };
      let raw_tenant = u64::from_be_bytes(raw_bytes);
      if let Some(tid) = TenantId::new(raw_tenant) {
        tenant_li.push(tid);
      }
      let Some(next_tenant) = raw_tenant.checked_add(1) else {
        break;
      };
      cursor = Vec::with_capacity(10);
      cursor.push(b's');
      cursor.push(8);
      cursor.extend_from_slice(&next_tenant.to_be_bytes());
    }
    Ok(tenant_li)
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
    let entry_li = self.scan_reclaim_entries(tenant_id, limit).await?;
    if entry_li.is_empty() {
      return Ok(ReclaimReport::default());
    }

    let mut report = ReclaimReport::default();
    let mut candidate_li = Vec::with_capacity(entry_li.len());
    let mut need_raw_refs = false;

    for (kv_key, entry) in entry_li {
      if entry.body_kind == RECLAIM_BODY_MAILBOX {
        if entry.kind == RECLAIM_KIND_PENDING_PUBLISH
          && self.active_publish_set.borrow().contains(&entry.message_id)
        {
          report.deferred_entry_cnt += 1;
          continue;
        }

        if self
          .get_message(tenant_id, entry.account_id, entry.message_id)
          .await?
          .is_some()
        {
          if entry.kind == RECLAIM_KIND_PENDING_PUBLISH {
            self.delete_reclaim_entry_raw(&kv_key).await?;
            report.resolved_entry_cnt += 1;
          } else {
            report.deferred_entry_cnt += 1;
          }
          continue;
        }
      } else if entry.body_kind == RECLAIM_BODY_FORWARD
        && let Some(outbox) = self.get_outbox(tenant_id, entry.message_id).await?
        && matches!(outbox.state, OUTBOX_PENDING | OUTBOX_LEASED)
      {
        report.deferred_entry_cnt += 1;
        continue;
      }

      if entry.raw_pending {
        need_raw_refs = true;
      }
      candidate_li.push((kv_key, entry));
    }

    if candidate_li.is_empty() {
      return Ok(report);
    }

    let ref_set = if need_raw_refs {
      Some(self.collect_active_raw_refs(tenant_id).await?)
    } else {
      None
    };

    for (kv_key, mut entry) in candidate_li {
      let mut part_set = HashSet::new();
      let mut part_li = Vec::new();
      for &part_idx in &entry.part_idx_li {
        if part_set.insert(part_idx) {
          part_li.push(part_idx);
        }
      }
      if entry.kind == RECLAIM_KIND_PENDING_PUBLISH
        || (part_li.is_empty() && entry.attachment_cnt > 0)
      {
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
            self.put_reclaim_entry_raw(&kv_key, &entry).await?;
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

      self.delete_reclaim_entry_raw(&kv_key).await?;
      report.resolved_entry_cnt += 1;
    }

    Ok(report)
  }

  /// Reclaims unreferenced mail objects across all discovered tenant shards.
  pub async fn reclaim_all_unreferenced_objects(
    &self,
    limit_per_tenant: usize,
  ) -> Result<ReclaimReport> {
    let mut total = ReclaimReport::default();
    for tenant_id in self.discover_tenant_li().await? {
      let part = self
        .reclaim_unreferenced_objects_limited(tenant_id, limit_per_tenant)
        .await?;
      total.deleted_obj_cnt = total.deleted_obj_cnt.saturating_add(part.deleted_obj_cnt);
      total.resolved_entry_cnt = total
        .resolved_entry_cnt
        .saturating_add(part.resolved_entry_cnt);
      total.deferred_entry_cnt = total
        .deferred_entry_cnt
        .saturating_add(part.deferred_entry_cnt);
    }
    Ok(total)
  }
}
