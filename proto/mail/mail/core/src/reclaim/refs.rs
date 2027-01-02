//! Bounded fail-closed reference scanning for mail object reclamation and raw reads.

use core::str::from_utf8;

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
  key::MailBlobCoord,
  model::{
    OUTBOX_DELIVERED, OUTBOX_FAILED, OUTBOX_LEASED, OUTBOX_PENDING, ObjBlobRef, OutboxRecord,
    Placement,
  },
  platform::MailPlane,
  reclaim::{
    MAIL_EVENT_PAYLOAD_MAGIC, MailEventPayload, MailObjReclaimEntry, RECLAIM_BODY_FORWARD,
    RECLAIM_BODY_MAILBOX, RECLAIM_BODY_WORKER, RECLAIM_SCAN_BATCH, trigger_outbox_row_prefix,
  },
};

type MsgHashMap = HashMap<(u64, u64, u64), Option<[u8; 32]>>;
type CoordHashMap = HashMap<MailBlobCoord, Option<[u8; 32]>>;

pub(crate) struct CandidateRefFilter {
  tenant_raw: u64,
  msg_set: HashSet<(u64, u64, u64)>,
  coord_set: HashSet<MailBlobCoord>,
}

impl CandidateRefFilter {
  pub(crate) fn for_single(tenant_id: TenantId, account_id: u64, message_id: u64) -> Self {
    let tenant_raw = tenant_id.get();
    let mut msg_set = HashSet::with_capacity(1);
    let mut coord_set = HashSet::with_capacity(1);
    if message_id > 0 {
      msg_set.insert((tenant_raw, account_id, message_id));
      let coord = if account_id == 0 {
        MailBlobCoord::Worker {
          tenant_id: tenant_raw,
          message_id,
        }
      } else {
        MailBlobCoord::Raw {
          tenant_id: tenant_raw,
          account_id,
          message_id,
        }
      };
      coord_set.insert(coord);
    }
    Self {
      tenant_raw,
      msg_set,
      coord_set,
    }
  }

  pub(crate) fn from_candidates(
    tenant_id: TenantId,
    candidate_li: &[(Vec<u8>, MailObjReclaimEntry, KeyVersion)],
  ) -> Self {
    let tenant_raw = tenant_id.get();
    let mut msg_set = HashSet::with_capacity(candidate_li.len());
    let mut coord_set = HashSet::with_capacity(candidate_li.len());
    for (_, entry, _) in candidate_li {
      if !entry.raw_pending || entry.tenant_id != tenant_raw {
        continue;
      }
      let coord = match entry.body_kind {
        RECLAIM_BODY_FORWARD => MailBlobCoord::Forward {
          tenant_id: tenant_raw,
          outbox_id: entry.message_id,
        },
        RECLAIM_BODY_WORKER => MailBlobCoord::Worker {
          tenant_id: tenant_raw,
          message_id: entry.message_id,
        },
        _ => MailBlobCoord::Raw {
          tenant_id: tenant_raw,
          account_id: entry.account_id,
          message_id: entry.message_id,
        },
      };
      coord_set.insert(coord);
      if matches!(entry.body_kind, RECLAIM_BODY_MAILBOX | RECLAIM_BODY_WORKER)
        && entry.message_id > 0
      {
        msg_set.insert((tenant_raw, entry.account_id, entry.message_id));
      }
    }
    Self {
      tenant_raw,
      msg_set,
      coord_set,
    }
  }

  fn matches_msg(&self, tenant_raw: u64, account_id: u64, message_id: u64) -> bool {
    tenant_raw == self.tenant_raw && self.msg_set.contains(&(tenant_raw, account_id, message_id))
  }

  fn matches_blob(&self, coord: MailBlobCoord) -> bool {
    self.coord_set.contains(&coord)
  }
}

pub(crate) struct ActiveMailRefSet {
  tenant_id: TenantId,
  msg_hash_map: MsgHashMap,
  coord_map: CoordHashMap,
}

impl ActiveMailRefSet {
  fn new(tenant_id: TenantId) -> Self {
    Self {
      tenant_id,
      msg_hash_map: HashMap::new(),
      coord_map: HashMap::new(),
    }
  }

  fn record_msg(
    &mut self,
    tenant_raw: u64,
    account_id: u64,
    message_id: u64,
    content_hash: Option<[u8; 32]>,
  ) {
    if tenant_raw == self.tenant_id.get() && message_id > 0 {
      self
        .msg_hash_map
        .entry((tenant_raw, account_id, message_id))
        .and_modify(|cur| {
          if cur.is_none() {
            *cur = content_hash;
          }
        })
        .or_insert(content_hash);
    }
  }

  fn record_blob(&mut self, blob_ref: &ObjBlobRef) {
    if blob_ref.coord != MailBlobCoord::None {
      let hash = (blob_ref.size_byte > 0).then_some(blob_ref.content_hash);
      self
        .coord_map
        .entry(blob_ref.coord)
        .and_modify(|cur| {
          if cur.is_none() {
            *cur = hash;
          }
        })
        .or_insert(hash);
    }
  }

  pub(crate) fn contains(&self, tenant_id: TenantId, account_id: u64, message_id: u64) -> bool {
    if tenant_id != self.tenant_id {
      return false;
    }
    let tenant_raw = tenant_id.get();
    if self
      .msg_hash_map
      .contains_key(&(tenant_raw, account_id, message_id))
    {
      return true;
    }
    let coord = if account_id == 0 {
      MailBlobCoord::Worker {
        tenant_id: tenant_raw,
        message_id,
      }
    } else {
      MailBlobCoord::Raw {
        tenant_id: tenant_raw,
        account_id,
        message_id,
      }
    };
    self.contains_coord(coord)
  }

  pub(crate) fn contains_entry(
    &self,
    tenant_id: TenantId,
    body_kind: u8,
    account_id: u64,
    message_id: u64,
  ) -> bool {
    if tenant_id != self.tenant_id {
      return false;
    }
    let tenant_raw = tenant_id.get();
    match body_kind {
      RECLAIM_BODY_FORWARD => self.contains_coord(MailBlobCoord::Forward {
        tenant_id: tenant_raw,
        outbox_id: message_id,
      }),
      RECLAIM_BODY_WORKER => self.contains_coord(MailBlobCoord::Worker {
        tenant_id: tenant_raw,
        message_id,
      }),
      _ => self.contains(tenant_id, account_id, message_id),
    }
  }

  pub(crate) fn contains_coord(&self, coord: MailBlobCoord) -> bool {
    self.coord_map.contains_key(&coord)
  }

  pub(crate) fn content_hash(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
  ) -> Option<[u8; 32]> {
    if tenant_id != self.tenant_id {
      return None;
    }
    let tenant_raw = tenant_id.get();
    if let Some(hash) = self
      .msg_hash_map
      .get(&(tenant_raw, account_id, message_id))
      .copied()
      .flatten()
    {
      return Some(hash);
    }
    let coord = if account_id == 0 {
      MailBlobCoord::Worker {
        tenant_id: tenant_raw,
        message_id,
      }
    } else {
      MailBlobCoord::Raw {
        tenant_id: tenant_raw,
        account_id,
        message_id,
      }
    };
    self.coord_map.get(&coord).copied().flatten()
  }
}

fn record_mail_event_ref(
  ref_set: &mut ActiveMailRefSet,
  filter: Option<&CandidateRefFilter>,
  tenant_raw: u64,
  ev: &MailEventPayload,
) {
  let hash = (ev.raw_blob_ref.size_byte > 0).then_some(ev.raw_blob_ref.content_hash);
  if ev.message_id > 0
    && filter.is_none_or(|f| f.matches_msg(tenant_raw, ev.account_id, ev.message_id))
  {
    ref_set.record_msg(tenant_raw, ev.account_id, ev.message_id, hash);
  }
  if ev.raw_blob_ref.coord != MailBlobCoord::None
    && filter.is_none_or(|f| f.matches_blob(ev.raw_blob_ref.coord))
  {
    ref_set.record_blob(&ev.raw_blob_ref);
  }
}

fn record_coord_ref(
  ref_set: &mut ActiveMailRefSet,
  filter: Option<&CandidateRefFilter>,
  entry_tenant_id: u64,
  blob_ref: &ObjBlobRef,
) -> Result<()> {
  let (coord_tenant, msg_pair) = match blob_ref.coord {
    MailBlobCoord::None => return Err(Error::InvalidRow("empty mail event locator coordinate")),
    MailBlobCoord::Raw {
      tenant_id,
      account_id,
      message_id,
    } => (tenant_id, Some((account_id, message_id))),
    MailBlobCoord::Part {
      tenant_id,
      account_id,
      message_id,
      ..
    } => (tenant_id, Some((account_id, message_id))),
    MailBlobCoord::Worker {
      tenant_id,
      message_id,
    } => (tenant_id, Some((0, message_id))),
    MailBlobCoord::Forward { tenant_id, .. } => (tenant_id, None),
  };
  if coord_tenant != entry_tenant_id {
    return Err(Error::InvalidRow("mail event locator tenant mismatch"));
  }
  let hash = (blob_ref.size_byte > 0).then_some(blob_ref.content_hash);
  if let Some((account_id, message_id)) = msg_pair
    && message_id > 0
    && filter.is_none_or(|f| f.matches_msg(entry_tenant_id, account_id, message_id))
  {
    ref_set.record_msg(entry_tenant_id, account_id, message_id, hash);
  }
  if filter.is_none_or(|f| f.matches_blob(blob_ref.coord)) {
    ref_set.record_blob(blob_ref);
  }
  Ok(())
}

fn record_truncated_mail_event_locator(
  ref_set: &mut ActiveMailRefSet,
  filter: Option<&CandidateRefFilter>,
  entry_tenant_id: u64,
  locator: &[u8],
) -> Result<()> {
  if locator.is_empty() {
    return Err(Error::InvalidRow("missing mail event locator"));
  }
  if locator.starts_with(&MAIL_EVENT_PAYLOAD_MAGIC) {
    let ev = MailEventPayload::decode(locator)?;
    record_mail_event_ref(ref_set, filter, entry_tenant_id, &ev);
    if ev.raw_blob_ref.coord != MailBlobCoord::None {
      record_coord_ref(ref_set, filter, entry_tenant_id, &ev.raw_blob_ref)?;
    } else if ev.message_id == 0 {
      return Err(Error::InvalidRow("empty mail event locator payload"));
    }
    return Ok(());
  }
  if let Ok(blob_ref) = icode::decode_exact::<ObjBlobRef>(locator) {
    return record_coord_ref(ref_set, filter, entry_tenant_id, &blob_ref);
  }
  let coord = if let Ok(coord) = icode::decode_exact::<MailBlobCoord>(locator) {
    coord
  } else if let Ok(key_str) = from_utf8(locator)
    && let Some(coord) = MailBlobCoord::parse_object_key(key_str.trim())
  {
    coord
  } else {
    return Err(Error::InvalidRow("invalid truncated mail event locator"));
  };
  let blob_ref = ObjBlobRef {
    bucket_resource_id: 0,
    coord,
    size_byte: 0,
    content_hash: [0_u8; 32],
    placement: Placement::Inline,
  };
  record_coord_ref(ref_set, filter, entry_tenant_id, &blob_ref)
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  pub(crate) async fn collect_active_raw_refs_for(
    &self,
    tenant_id: TenantId,
    filter: Option<&CandidateRefFilter>,
  ) -> Result<ActiveMailRefSet> {
    let mut ref_set = ActiveMailRefSet::new(tenant_id);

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
          if row.tenant_id != tenant_id.get()
            || !matches!(row.state, OUTBOX_PENDING | OUTBOX_LEASED)
          {
            continue;
          }
          let b_ref = row.raw_blob_ref()?;
          let content_hash = (b_ref.size_byte > 0).then_some(b_ref.content_hash);
          if let Some(account_id) = row.account_id
            && row.message_id > 0
            && filter.is_none_or(|f| f.matches_msg(row.tenant_id, account_id, row.message_id))
          {
            ref_set.record_msg(row.tenant_id, account_id, row.message_id, content_hash);
          }
          if b_ref.coord != MailBlobCoord::None
            && filter.is_none_or(|f| f.matches_blob(b_ref.coord))
          {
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
        if entry.tenant_id != tenant_id.get() {
          last_key = Some(pair.key);
          continue;
        }
        let env = entry
          .decode_envelope()
          .map_err(|_| Error::InvalidRow("corrupt trigger outbox envelope"))?;
        if env.engine_id == EngineId::MAIL.get() {
          if entry.truncated {
            record_truncated_mail_event_locator(
              &mut ref_set,
              filter,
              entry.tenant_id,
              &env.locator,
            )?;
          } else {
            if env.inline_payload.is_empty() {
              return Err(Error::InvalidRow("missing inline mail event payload"));
            }
            let ev = MailEventPayload::decode(&env.inline_payload)?;
            record_mail_event_ref(&mut ref_set, filter, entry.tenant_id, &ev);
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
