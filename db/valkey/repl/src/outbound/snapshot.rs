//! Bounded store snapshot cursor feeding an outbound RDB transfer.
//!
//! The cursor scans the metadata interval of one physical database page by
//! page, so it never materializes the whole database. Each returned
//! [`SnapshotEntry`] carries the body of exactly one key; list and stream
//! bodies are read from the queue engine that shares the same scope.

use core::str::from_utf8;
use std::rc::Rc;

use anydb_base::{DatabaseId, TenantId, tso_physical_ms};
use anydb_kv::{KvClient, ReadMode};
use anydb_valkey_queue::{
  CONSUMER_INACTIVE_NONE, IdBound, PendingRangeCfg, StreamEntry, ValkeyQueue,
};
use anydb_valkey_store::{
  KeyValue, PhysDb, ReadTsGuard, ValkeyMeta, ValkeyStore, ValkeyType, View, ZItem, ZRangeBy,
  ZRangeCfg, decode_meta, meta_db_end, meta_db_prefix, parse_meta_key,
};

use crate::{
  error::{Error, Result},
  rdb::{
    HashField, SnapshotEntry, SnapshotValue, StreamConsumer, StreamGroup, StreamId, StreamListpack,
    StreamPending, StreamRecord, ZSetItem,
  },
};

/// Rows read by one metadata page.
pub const SNAPSHOT_PAGE_CNT: u32 = 256;
/// Pending entries read by one `XPENDING` page.
const PENDING_PAGE: usize = 1024;
/// Soft byte bound of one stream listpack.
const STREAM_LISTPACK_BYTES: usize = 4096;
/// Largest number of elements of one stream listpack.
const STREAM_LISTPACK_ITEM_MAX: usize = 256;

/// Metadata row waiting to be materialized into one snapshot entry.
#[derive(Debug)]
struct PendingKey {
  key: Vec<u8>,
  meta: ValkeyMeta,
}

/// One pending stream entry with its owning consumer.
#[derive(Debug)]
struct PendingRow {
  id: anydb_valkey_queue::StreamId,
  consumer: Vec<u8>,
  idle_ms: u64,
  delivery_cnt: u64,
}

/// Page-scanned snapshot cursor over one physical database.
pub struct StoreSnapshotCursor<B: KvClient + 'static> {
  store: Rc<ValkeyStore<B>>,
  queue: Rc<ValkeyQueue<B>>,
  view: View<'static, B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  phys_db: PhysDb,
  begin: Vec<u8>,
  end: Vec<u8>,
  pending_li: Vec<PendingKey>,
  index: usize,
  done: bool,
  page_cnt: u32,
  now_ms: u64,
  _read_guard: Option<ReadTsGuard>,
}

impl<B: KvClient + 'static> StoreSnapshotCursor<B> {
  /// Opens a cursor pinned at `snapshot_ts`.
  ///
  /// # Errors
  ///
  /// Rejects a zero page bound and a queue or store describing another scope.
  pub fn open_at(
    store: Rc<ValkeyStore<B>>,
    queue: Rc<ValkeyQueue<B>>,
    page_cnt: u32,
    snapshot_ts: u64,
  ) -> Result<Self> {
    if page_cnt == 0 {
      return Err(Error::Protocol("snapshot page bound is zero"));
    }
    if store.tenant_id() != queue.tenant_id()
      || store.db_id() != queue.db_id()
      || store.phys_db() != queue.phys_db()
    {
      return Err(Error::Scope);
    }
    let tenant_id = store.tenant_id();
    let phys_db = store.phys_db();
    let db_id = store.db_id();
    let read_guard = store.pin_active_read(snapshot_ts);
    Ok(Self {
      begin: meta_db_prefix(tenant_id, phys_db),
      end: meta_db_end(tenant_id, phys_db),
      store,
      queue,
      view: View::Snapshot {
        ts: snapshot_ts,
        mode: ReadMode::Leader,
      },
      tenant_id,
      db_id,
      phys_db,
      pending_li: Vec::new(),
      index: 0,
      done: false,
      page_cnt,
      now_ms: tso_physical_ms(snapshot_ts),
      _read_guard: read_guard,
    })
  }

  /// Returns the next live key of the scanned database.
  ///
  /// # Errors
  ///
  /// Forwards a storage read failure and rejects a row outside the bound scope.
  pub async fn next_entry(&mut self) -> Result<Option<SnapshotEntry>> {
    loop {
      if self.index < self.pending_li.len() {
        let pending = &self.pending_li[self.index];
        let key = pending.key.clone();
        let meta = pending.meta.clone();
        self.index += 1;
        if meta.expire_at_ms != 0 && meta.expire_at_ms <= self.now_ms {
          continue;
        }
        if let Some(entry) = self.load(&key, &meta).await? {
          return Ok(Some(entry));
        }
        continue;
      }
      if self.done {
        return Ok(None);
      }
      self.fill().await?;
    }
  }

  /// Scans the next metadata page.
  async fn fill(&mut self) -> Result<()> {
    let row_li = self
      .store
      .view_scan(&self.view, &self.begin, &self.end, self.page_cnt)
      .await?;
    self.pending_li.clear();
    self.index = 0;
    if row_li.is_empty() {
      self.done = true;
      return Ok(());
    }
    let last_key = row_li
      .last()
      .map(|(key, _)| key.clone())
      .ok_or(Error::Corrupt)?;
    self.begin = last_key;
    self.begin.push(0);
    for (raw_key, raw_meta) in row_li {
      let Some(parsed) = parse_meta_key(&raw_key) else {
        return Err(Error::Protocol("snapshot scan met a foreign key"));
      };
      if parsed.tenant_id != self.tenant_id || parsed.phys_db != self.phys_db {
        return Err(Error::Scope);
      }
      let meta = decode_meta(&raw_meta)?;
      self.pending_li.push(PendingKey {
        key: parsed.key.to_vec(),
        meta,
      });
    }
    Ok(())
  }

  /// Loads the body of one key with the reader of its container type.
  async fn load(&self, key: &[u8], meta: &ValkeyMeta) -> Result<Option<SnapshotEntry>> {
    let value = match meta.kind {
      ValkeyType::String => match self.store.get(key).await? {
        Some(raw) => SnapshotValue::String(raw),
        None => return Ok(None),
      },
      ValkeyType::Hash => SnapshotValue::Hash(self.load_hash(key).await?),
      ValkeyType::Set => SnapshotValue::Set(self.store.smembers(key).await?),
      ValkeyType::ZSet => SnapshotValue::ZSet(self.load_zset(key).await?),
      ValkeyType::List => SnapshotValue::List(self.queue.lrange(key, 0, -1).await?),
      ValkeyType::Stream => SnapshotValue::Stream(Box::new(self.load_stream(key).await?)),
      ValkeyType::Hll | ValkeyType::Json => {
        return Err(Error::Protocol("snapshot container type is not exportable"));
      }
    };
    Ok(Some(SnapshotEntry {
      db_id: self.db_id.get(),
      key: key.to_vec(),
      expire_at_ms: (meta.expire_at_ms != 0).then_some(meta.expire_at_ms),
      value,
    }))
  }

  /// Reads one hash body with its absolute field deadlines.
  async fn load_hash(&self, key: &[u8]) -> Result<Vec<HashField>> {
    let pair_li: Vec<KeyValue> = self.store.hgetall(key).await?;
    let field_li: Vec<Vec<u8>> = pair_li.iter().map(|(field, _)| field.clone()).collect();
    let deadline_li = self.store.hpexpiretime(key, &field_li).await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for ((field, value), deadline) in pair_li.into_iter().zip(deadline_li) {
      out.push(HashField {
        field,
        value,
        expire_at_ms: (deadline > 0).then_some(deadline as u64),
      });
    }
    Ok(out)
  }

  /// Reads one sorted-set body in ascending score order.
  async fn load_zset(&self, key: &[u8]) -> Result<Vec<ZSetItem>> {
    let item_li: Vec<ZItem> = self
      .store
      .zrange(
        key,
        &ZRangeBy::Index { start: 0, stop: -1 },
        ZRangeCfg::default(),
      )
      .await?;
    Ok(
      item_li
        .into_iter()
        .map(|item| ZSetItem {
          member: item.member,
          score: item.score,
        })
        .collect(),
    )
  }

  /// Reads one stream body with its groups, consumers and pending entries.
  async fn load_stream(&self, key: &[u8]) -> Result<StreamRecord> {
    let info = self.queue.xinfo_stream(key).await?;
    let entry_li = self
      .queue
      .xrange(key, IdBound::Minus, IdBound::Plus, None)
      .await?;
    let listpack_li = encode_listpack_li(&entry_li)?;
    let group_li = self.load_group_li(key).await?;
    let first_id = info.first.as_ref().map_or(StreamId::default(), |entry| {
      StreamId::new(entry.id.ms, entry.id.seq)
    });
    Ok(StreamRecord {
      listpack_li,
      length: info.len,
      last_id: StreamId::new(info.last_id.ms, info.last_id.seq),
      first_id,
      max_deleted_id: StreamId::new(info.max_deleted_id.ms, info.max_deleted_id.seq),
      entries_added: info.entries_added,
      group_li,
    })
  }

  /// Reads every consumer group of one stream with its pending identifiers.
  async fn load_group_li(&self, key: &[u8]) -> Result<Vec<StreamGroup>> {
    let group_info_li = self.queue.xinfo_groups(key).await?;
    let mut group_li = Vec::with_capacity(group_info_li.len());
    for group in group_info_li {
      let pending_li = self.load_pending_li(key, &group.name).await?;
      let consumer_info_li = self.queue.xinfo_consumers(key, &group.name).await?;
      let consumer_li = consumer_info_li
        .into_iter()
        .map(|consumer| {
          let pel_id_li = pending_li
            .iter()
            .filter(|pending| pending.consumer == consumer.name)
            .map(|pending| StreamId::new(pending.id.ms, pending.id.seq))
            .collect();
          StreamConsumer {
            name: consumer.name,
            seen_time_ms: self.now_ms.saturating_sub(consumer.idle_ms),
            active_time_ms: if consumer.inactive_ms == CONSUMER_INACTIVE_NONE {
              0
            } else {
              self.now_ms.saturating_sub(consumer.inactive_ms)
            },
            pel_id_li,
          }
        })
        .collect();
      group_li.push(StreamGroup {
        name: group.name,
        last_id: StreamId::new(group.last_delivered_id.ms, group.last_delivered_id.seq),
        // A negative counter means the group never recorded how many entries
        // it read; RDB has no negative form, so an unknown count is zero.
        entries_read: u64::try_from(group.entries_read).unwrap_or_default(),
        pending_li: pending_li
          .into_iter()
          .map(|pending| StreamPending {
            id: StreamId::new(pending.id.ms, pending.id.seq),
            delivery_time_ms: self.now_ms.saturating_sub(pending.idle_ms),
            delivery_count: pending.delivery_cnt,
          })
          .collect(),
        consumer_li,
      });
    }
    Ok(group_li)
  }

  /// Reads every pending identifier of one group in bounded pages.
  async fn load_pending_li(&self, key: &[u8], group: &[u8]) -> Result<Vec<PendingRow>> {
    let mut out = Vec::new();
    let mut start = IdBound::Minus;
    loop {
      let cfg = PendingRangeCfg {
        idle_ms: None,
        start,
        end: IdBound::Plus,
        count: PENDING_PAGE,
        consumer: None,
      };
      let page = self.queue.xpending_range(key, group, &cfg).await?;
      let Some(last) = page.last() else {
        return Ok(out);
      };
      let last_id = last.id;
      out.extend(page.into_iter().map(|pending| PendingRow {
        id: pending.id,
        consumer: pending.consumer,
        idle_ms: pending.idle_ms,
        delivery_cnt: pending.delivery_cnt,
      }));
      start = IdBound::Excluded(last_id);
    }
  }
}

/// Encodes stream entries into the listpack radix-tree nodes of an RDB record.
///
/// Every node keeps a bounded byte size. Entries are written in stream order
/// and always use the non-shared field form, which every Valkey reader accepts.
///
/// # Errors
///
/// Rejects an empty entry field list and a timestamp delta that overflows.
fn encode_listpack_li(entry_li: &[StreamEntry]) -> Result<Vec<StreamListpack>> {
  let mut out = Vec::new();
  let mut start = 0_usize;
  while start < entry_li.len() {
    let primary = entry_li[start].id;
    let mut end = start + 1;
    let mut byte_cnt = 0_usize;
    while end < entry_li.len()
      && end - start < STREAM_LISTPACK_ITEM_MAX
      && byte_cnt < STREAM_LISTPACK_BYTES
    {
      byte_cnt += entry_size(&entry_li[end]);
      end += 1;
    }
    let body = encode_listpack(&entry_li[start..end], primary)?;
    out.push(StreamListpack {
      id: StreamId::new(primary.ms, primary.seq).to_wire(),
      body,
    });
    start = end;
  }
  Ok(out)
}

/// Approximate encoded byte size of one stream entry.
fn entry_size(entry: &StreamEntry) -> usize {
  entry
    .field_li
    .iter()
    .fold(16_usize, |acc, item| acc.saturating_add(item.len() + 5))
}

/// Encodes one stream listpack body.
fn encode_listpack(
  entry_li: &[StreamEntry],
  primary: anydb_valkey_queue::StreamId,
) -> Result<Vec<u8>> {
  let mut elem_li: Vec<Vec<u8>> = Vec::with_capacity(entry_li.len().saturating_mul(4) + 8);
  elem_li.push(int_text(stream_idx(entry_li.len())?));
  elem_li.push(int_text(0));
  elem_li.push(int_text(0));
  elem_li.push(int_text(0));
  for entry in entry_li {
    if entry.field_li.is_empty() || entry.field_li.len() % 2 != 0 {
      return Err(Error::Corrupt);
    }
    let ms_delta = i64::try_from(entry.id.ms.checked_sub(primary.ms).ok_or(Error::Corrupt)?)
      .map_err(|_| Error::Corrupt)?;
    let seq_delta = i64::try_from(
      entry
        .id
        .seq
        .checked_sub(primary.seq)
        .ok_or(Error::Corrupt)?,
    )
    .map_err(|_| Error::Corrupt)?;
    elem_li.push(int_text(0));
    elem_li.push(int_text(ms_delta));
    elem_li.push(int_text(seq_delta));
    let field_cnt = stream_idx(entry.field_li.len() / 2)?;
    elem_li.push(int_text(field_cnt));
    for item in &entry.field_li {
      elem_li.push(item.clone());
    }
    // Every element of this entry, including the trailing reverse counter.
    elem_li.push(int_text(stream_idx(
      entry.field_li.len().saturating_add(4),
    )?));
  }
  listpack_body(&elem_li)
}

/// Converts one bounded container count into an RDB integer element.
fn stream_idx(value: usize) -> Result<i64> {
  i64::try_from(value).map_err(|_| Error::Corrupt)
}

/// Encodes one stream listpack body from already split elements.
fn listpack_body(elem_li: &[Vec<u8>]) -> Result<Vec<u8>> {
  let mut body = vec![0_u8; 6];
  for elem in elem_li {
    push_element(&mut body, elem);
  }
  body.push(0xFF);
  let total = u32::try_from(body.len()).map_err(|_| Error::Corrupt)?;
  body[..4].copy_from_slice(&total.to_le_bytes());
  let cnt = u16::try_from(elem_li.len()).map_err(|_| Error::Corrupt)?;
  body[4..6].copy_from_slice(&cnt.to_le_bytes());
  Ok(body)
}

/// Appends one listpack element with its reverse-traversal length.
fn push_element(body: &mut Vec<u8>, raw: &[u8]) {
  let start = body.len();
  match parse_i64(raw) {
    Some(value) => push_int(body, value),
    None => push_str(body, raw),
  }
  let len = body.len() - start;
  push_backlen(body, len);
}

/// Appends one listpack integer element.
fn push_int(body: &mut Vec<u8>, value: i64) {
  if (0..=127).contains(&value) {
    body.push(value as u8);
  } else if (-4096..=4095).contains(&value) {
    let raw = value & 0x1FFF;
    body.push(0xC0 | ((raw >> 8) as u8 & 0x1F));
    body.push(raw as u8);
  } else if i16::try_from(value).is_ok() {
    body.push(0xF1);
    body.extend_from_slice(&(value as i16).to_le_bytes());
  } else if (-8_388_608..=8_388_607).contains(&value) {
    let bytes = (value as i32).to_le_bytes();
    body.push(0xF2);
    body.extend_from_slice(&bytes[..3]);
  } else if i32::try_from(value).is_ok() {
    body.push(0xF3);
    body.extend_from_slice(&(value as i32).to_le_bytes());
  } else {
    body.push(0xF4);
    body.extend_from_slice(&value.to_le_bytes());
  }
}

/// Appends one listpack string element.
fn push_str(body: &mut Vec<u8>, raw: &[u8]) {
  let len = raw.len();
  if len <= 63 {
    body.push(0x80 | len as u8);
  } else if len <= 4095 {
    body.push(0xE0 | ((len >> 8) as u8 & 0x0F));
    body.push(len as u8);
  } else {
    body.push(0xF0);
    body.extend_from_slice(&(len as u32).to_le_bytes());
  }
  body.extend_from_slice(raw);
}

/// Appends the reverse-traversal width of one encoded element.
fn push_backlen(body: &mut Vec<u8>, len: usize) {
  let mut value = len as u64;
  let mut group_li = [0_u8; 5];
  let mut cnt = 0_usize;
  while value > 0 {
    group_li[cnt] = (value & 0x7F) as u8;
    value >>= 7;
    cnt += 1;
  }
  if cnt == 0 {
    body.push(0);
    return;
  }
  // The most significant group is written first without the continuation bit;
  // every lower group keeps it. A reverse reader therefore stops exactly at
  // the first byte of the element length.
  for (index, group) in (0..cnt).rev().enumerate() {
    let byte = group_li[group];
    body.push(if index == 0 { byte } else { byte | 0x80 });
  }
}

/// Renders one integer as decimal bytes for the element split.
fn int_text(value: i64) -> Vec<u8> {
  value.to_string().into_bytes()
}

/// Parses one decimal integer element.
fn parse_i64(raw: &[u8]) -> Option<i64> {
  from_utf8(raw).ok()?.parse::<i64>().ok()
}
