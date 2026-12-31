//! Bounded fail-closed reference scanning for mail object reclamation and raw reads.

use anydb_rel_sys::OutboxEntry;
use anydb_spi_kv::{KeyRange, KeyVersion, KvStore};
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  RelRow, RelScan, RelTxn, RowBatch, RowRange, ShardKey, decode_static_row_at,
  decode_static_row_with_aad,
};
use anydb_spi_type::{EngineId, KeyspaceId, RowKeyAad, RowScratch, TenantId};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  key::{forward_object_key, raw_object_key, worker_object_key},
  model::{
    OUTBOX_DELIVERED, OUTBOX_FAILED, OUTBOX_LEASED, OUTBOX_PENDING, ObjBlobRef, OutboxRecord,
  },
  platform::MailPlane,
  reclaim::{
    MAIL_EVENT_PAYLOAD_MAGIC, MailEventPayload, MailObjReclaimEntry, RECLAIM_BODY_FORWARD,
    RECLAIM_BODY_MAILBOX, RECLAIM_BODY_WORKER, RECLAIM_SCAN_BATCH, trigger_outbox_row_prefix,
  },
};

type MsgHashMap = HashMap<(u64, u64), Option<[u8; 32]>>;
type BlobHashMap = HashMap<u64, Option<[u8; 32]>>;

pub(crate) struct CandidateRefFilter {
  msg_set: HashSet<(u64, u64)>,
  blob_hash_set: HashSet<u64>,
}

impl CandidateRefFilter {
  pub(crate) fn for_single(tenant_id: TenantId, account_id: u64, message_id: u64) -> Self {
    let mut msg_set = HashSet::with_capacity(1);
    let mut blob_hash_set = HashSet::with_capacity(1);
    if message_id > 0 {
      msg_set.insert((account_id, message_id));
      let raw_key = if account_id == 0 {
        worker_object_key(tenant_id.get(), message_id)
      } else {
        raw_object_key(tenant_id.get(), account_id, message_id)
      };
      blob_hash_set.insert(ihash::hash64(raw_key.as_bytes()));
    }
    Self {
      msg_set,
      blob_hash_set,
    }
  }

  pub(crate) fn from_candidates(
    tenant_id: TenantId,
    candidate_li: &[(Vec<u8>, MailObjReclaimEntry, KeyVersion)],
  ) -> Self {
    let mut msg_set = HashSet::with_capacity(candidate_li.len());
    let mut blob_hash_set = HashSet::with_capacity(candidate_li.len());
    for (_, entry, _) in candidate_li {
      if !entry.raw_pending {
        continue;
      }
      let raw_key_text = match entry.body_kind {
        RECLAIM_BODY_FORWARD => forward_object_key(tenant_id.get(), entry.message_id),
        RECLAIM_BODY_WORKER => worker_object_key(tenant_id.get(), entry.message_id),
        _ => raw_object_key(tenant_id.get(), entry.account_id, entry.message_id),
      };
      blob_hash_set.insert(ihash::hash64(raw_key_text.as_bytes()));
      if matches!(entry.body_kind, RECLAIM_BODY_MAILBOX | RECLAIM_BODY_WORKER)
        && entry.message_id > 0
      {
        msg_set.insert((entry.account_id, entry.message_id));
      }
    }
    Self {
      msg_set,
      blob_hash_set,
    }
  }

  fn matches_msg(&self, account_id: u64, message_id: u64) -> bool {
    self.msg_set.contains(&(account_id, message_id))
  }

  fn matches_blob(&self, obj_key_hash: u64) -> bool {
    self.blob_hash_set.contains(&obj_key_hash)
  }
}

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

fn record_mail_event_ref(
  ref_set: &mut ActiveMailRefSet,
  filter: Option<&CandidateRefFilter>,
  ev: &MailEventPayload,
) {
  let hash = (ev.raw_blob_ref.size_byte > 0).then_some(ev.raw_blob_ref.content_hash);
  if ev.message_id > 0 && filter.is_none_or(|f| f.matches_msg(ev.account_id, ev.message_id)) {
    ref_set.record_msg(ev.account_id, ev.message_id, hash);
  }
  if ev.raw_blob_ref.obj_key_hash != 0
    && filter.is_none_or(|f| f.matches_blob(ev.raw_blob_ref.obj_key_hash))
  {
    ref_set.record_blob(&ev.raw_blob_ref);
  }
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  pub(crate) async fn collect_active_raw_refs_for(
    &self,
    tenant_id: TenantId,
    filter: Option<&CandidateRefFilter>,
  ) -> Result<ActiveMailRefSet> {
    let mut ref_set = ActiveMailRefSet::new();

    let txn = self.begin_for(tenant_id, OutboxRecord::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let range = RowRange::all_in_shard(shard, usize::MAX);
    let scan_res: Result<()> = async {
      let mut scan = txn.scan(OutboxRecord::TABLE, &range).await?;
      let mut batch = RowBatch::new();
      let mut scratch = RowScratch::new();
      loop {
        let count = scan.next_batch(&mut batch, RECLAIM_SCAN_BATCH).await?;
        if count == 0 {
          break;
        }
        for raw in batch.iter() {
          scratch.clear();
          let row = decode_static_row_at::<OutboxRecord>(
            OutboxRecord::TABLE,
            raw.shard,
            raw.handle,
            raw.val,
            &mut scratch,
          )?;
          if !matches!(
            row.state,
            OUTBOX_PENDING | OUTBOX_LEASED | OUTBOX_DELIVERED | OUTBOX_FAILED
          ) {
            return Err(Error::InvalidRow("invalid mail outbox state"));
          }
          if !matches!(row.state, OUTBOX_PENDING | OUTBOX_LEASED) {
            continue;
          }
          let b_ref = row.raw_blob_ref()?;
          let content_hash = (b_ref.size_byte > 0).then_some(b_ref.content_hash);
          if let Some(account_id) = row.account_id
            && row.message_id > 0
            && filter.is_none_or(|f| f.matches_msg(account_id, row.message_id))
          {
            ref_set.record_msg(account_id, row.message_id, content_hash);
          }
          if b_ref.obj_key_hash != 0 && filter.is_none_or(|f| f.matches_blob(b_ref.obj_key_hash)) {
            ref_set.record_blob(&b_ref);
          }
        }
      }
      Ok(())
    }
    .await;
    let _ = txn.rollback().await;
    scan_res?;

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
        scratch.clear();
        // Build the AAD from the key before the key is moved into the cursor.
        let aad = RowKeyAad::new(KeyspaceId::default(), &pair.key);
        let entry = decode_static_row_with_aad::<OutboxEntry>(&pair.val, &mut scratch, aad)?;
        if entry.payload.starts_with(&MAIL_EVENT_PAYLOAD_MAGIC) {
          let ev = MailEventPayload::decode(&entry.payload)?;
          record_mail_event_ref(&mut ref_set, filter, &ev);
        } else {
          let env = entry
            .decode_envelope()
            .map_err(|_| Error::InvalidRow("corrupt trigger outbox envelope"))?;
          if env.engine_id == EngineId::MAIL.get() {
            if entry.truncated || env.inline_payload.is_empty() {
              return Err(Error::InvalidRow("missing inline mail event payload"));
            }
            let ev = MailEventPayload::decode(&env.inline_payload)?;
            record_mail_event_ref(&mut ref_set, filter, &ev);
          }
        }
        last_key = Some(pair.key);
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
}
