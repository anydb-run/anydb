//! Transactional PEL, consumer, and group metadata helpers for `storage/stream_group/`.
//!
//! Every paginated KV scan advances its cursor by appending a trailing `0x00`
//! byte (`last || 0x00`).

use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_repl::StreamId;
use ihash::{HashMap, HashMapExt};

use super::{
  super::{Batch, Failure, Result, WRONGTYPE, pack_tag, prefix_end, split, stream::TAG_STREAM},
  codec::{
    ConsumerMeta, GroupMeta, PelEntry, STREAM_CPEL_TAG, StreamMeta, ZERO_ID, consumer_prefix,
    consumer_subkey, cpel_prefix, cpel_subkey, decode_subkey_id, group_prefix, group_subkey,
    pel_prefix, pel_subkey, scoped_group_prefix,
  },
};

pub(super) const SCAN_PAGE_SIZE: usize = 256;

type ConsumerEntry = Option<(ConsumerMeta, bool)>;

/// Mutable per-transaction cache of consumer records for one group.
pub(super) struct ConsumerCache {
  entries: HashMap<Vec<u8>, ConsumerEntry>,
}

impl ConsumerCache {
  pub(super) fn new() -> Self {
    Self {
      entries: HashMap::new(),
    }
  }

  /// Marks a consumer as newly inserted or modified in memory.
  fn set(&mut self, name: Vec<u8>, meta: ConsumerMeta) {
    self.entries.insert(name, Some((meta, true)));
  }
}

/// Live stream key and instance pair shared across PEL helpers.
#[derive(Clone, Copy)]
pub(super) struct StreamRef<'a> {
  pub(super) key: &'a [u8],
  pub(super) instance: u128,
}

/// Parameters for creating or transferring one PEL entry.
pub(super) struct PelTransfer<'a> {
  pub(super) stream: StreamRef<'a>,
  pub(super) id: StreamId,
  pub(super) target: &'a [u8],
  pub(super) delivery_time: u64,
  pub(super) delivery_count: u64,
}

/// Loaded state for one group record inside a transaction.
pub(super) struct GroupRecord {
  pub(super) name: Vec<u8>,
  pub(super) meta: GroupMeta,
  pub(super) cache: ConsumerCache,
  pub(super) dirty: bool,
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Loads live stream metadata (`None` if absent or expired, `WRONGTYPE` otherwise).
  pub(super) async fn sg_load_stream(&self, k: &[u8]) -> Result<Option<StreamMeta>> {
    let Some(raw) = self.txn.get(k, None).await? else {
      return Ok(None);
    };
    let (expiry, tag, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(None);
    }
    if tag != TAG_STREAM {
      return Err(WRONGTYPE);
    }
    StreamMeta::decode(expiry, body).map(Some)
  }

  /// Persists the 80-byte stream metadata header.
  pub(super) fn sg_put_stream(&mut self, k: Vec<u8>, head: &StreamMeta) -> Result<()> {
    let body = head.encode();
    self.put(k, pack_tag(TAG_STREAM, &body, head.expiry))
  }

  /// Loads one group's metadata by stream instance and group name.
  pub(super) async fn sg_load_group(
    &self,
    k: &[u8],
    instance: u128,
    group: &[u8],
  ) -> Result<Option<GroupMeta>> {
    let subkey = group_subkey(k, instance, group);
    let Some(raw) = self.txn.get(&subkey, None).await? else {
      return Ok(None);
    };
    GroupMeta::decode(&raw).map(Some)
  }

  /// Persists one group's metadata record.
  pub(super) fn sg_put_group(
    &mut self,
    k: &[u8],
    instance: u128,
    group: &[u8],
    meta: &GroupMeta,
  ) -> Result<()> {
    self.put(group_subkey(k, instance, group), meta.encode())
  }

  /// Loads one consumer's metadata using `cache` to avoid duplicate KV reads.
  pub(super) async fn sg_load_consumer(
    &self,
    k: &[u8],
    instance: u128,
    group_id: u128,
    consumer: &[u8],
    cache: &mut ConsumerCache,
  ) -> Result<Option<ConsumerMeta>> {
    if let Some(cached) = cache.entries.get(consumer) {
      return Ok(cached.map(|(meta, _)| meta));
    }
    let subkey = consumer_subkey(k, instance, group_id, consumer);
    let meta = match self.txn.get(&subkey, None).await? {
      Some(raw) => Some(ConsumerMeta::decode(&raw)?),
      None => None,
    };
    cache
      .entries
      .insert(consumer.to_vec(), meta.map(|m| (m, false)));
    Ok(meta)
  }

  /// Returns an existing consumer or creates one lazily, incrementing `group.consumers_len`.
  pub(super) async fn sg_ensure_consumer(
    &self,
    k: &[u8],
    instance: u128,
    group: &mut GroupMeta,
    consumer: &[u8],
    cache: &mut ConsumerCache,
  ) -> Result<ConsumerMeta> {
    if let Some(existing) = self
      .sg_load_consumer(k, instance, group.group_id, consumer, cache)
      .await?
    {
      return Ok(existing);
    }
    let created = ConsumerMeta {
      seen_time: self.now,
      active_time: 0,
      pel_len: 0,
    };
    group.consumers_len = group.consumers_len.checked_add(1).ok_or(Failure::Storage)?;
    cache.set(consumer.to_vec(), created);
    Ok(created)
  }

  /// Flushes every modified consumer record from `cache` into the batch.
  pub(super) fn sg_flush_consumers(
    &mut self,
    k: &[u8],
    instance: u128,
    group_id: u128,
    cache: ConsumerCache,
  ) -> Result<()> {
    for (name, slot) in cache.entries {
      if let Some((meta, true)) = slot {
        self.put(consumer_subkey(k, instance, group_id, &name), meta.encode())?;
      }
    }
    Ok(())
  }

  /// Loads one PEL record by id.
  pub(super) async fn sg_load_pel(
    &self,
    pel_base: &[u8],
    id: StreamId,
  ) -> Result<Option<PelEntry>> {
    let subkey = pel_subkey(pel_base, id);
    match self.txn.get(&subkey, None).await? {
      Some(raw) => PelEntry::decode(&raw).map(Some),
      None => Ok(None),
    }
  }

  /// Removes an existing PEL record and updates group and owner consumer counters.
  pub(super) async fn sg_remove_pel(
    &mut self,
    stream: StreamRef<'_>,
    group: &mut GroupMeta,
    id: StreamId,
    existing: &PelEntry,
    cache: &mut ConsumerCache,
  ) -> Result<()> {
    let pel_base = pel_prefix(stream.key, stream.instance, group.group_id);
    self.delete(pel_subkey(&pel_base, id))?;
    let cpel_base = cpel_prefix(
      stream.key,
      stream.instance,
      group.group_id,
      &existing.consumer,
    )?;
    self.delete(cpel_subkey(&cpel_base, id))?;
    group.pel_len = group.pel_len.checked_sub(1).ok_or(Failure::Storage)?;
    if let Some(mut owner) = self
      .sg_load_consumer(
        stream.key,
        stream.instance,
        group.group_id,
        &existing.consumer,
        cache,
      )
      .await?
    {
      owner.pel_len = owner.pel_len.saturating_sub(1);
      cache.set(existing.consumer.clone(), owner);
    }
    Ok(())
  }

  /// Inserts or transfers a PEL record to `req.target`, keeping `O` and counters in sync.
  pub(super) async fn sg_transfer_pel(
    &mut self,
    req: &PelTransfer<'_>,
    group: &mut GroupMeta,
    prev: Option<&PelEntry>,
    cache: &mut ConsumerCache,
  ) -> Result<PelEntry> {
    let gid = group.group_id;
    let mut target_meta = self
      .sg_ensure_consumer(
        req.stream.key,
        req.stream.instance,
        group,
        req.target,
        cache,
      )
      .await?;
    target_meta.seen_time = self.now;
    target_meta.active_time = self.now;
    match prev {
      Some(old) if old.consumer.as_slice() == req.target => {}
      Some(old) => {
        let old_cpel = cpel_prefix(req.stream.key, req.stream.instance, gid, &old.consumer)?;
        self.delete(cpel_subkey(&old_cpel, req.id))?;
        if let Some(mut old_meta) = self
          .sg_load_consumer(
            req.stream.key,
            req.stream.instance,
            gid,
            &old.consumer,
            cache,
          )
          .await?
        {
          old_meta.pel_len = old_meta.pel_len.saturating_sub(1);
          cache.set(old.consumer.clone(), old_meta);
        }
        let new_cpel = cpel_prefix(req.stream.key, req.stream.instance, gid, req.target)?;
        self.put(cpel_subkey(&new_cpel, req.id), Vec::new())?;
        target_meta.pel_len = target_meta.pel_len.checked_add(1).ok_or(Failure::Storage)?;
      }
      None => {
        let new_cpel = cpel_prefix(req.stream.key, req.stream.instance, gid, req.target)?;
        self.put(cpel_subkey(&new_cpel, req.id), Vec::new())?;
        target_meta.pel_len = target_meta.pel_len.checked_add(1).ok_or(Failure::Storage)?;
        group.pel_len = group.pel_len.checked_add(1).ok_or(Failure::Storage)?;
      }
    }
    cache.set(req.target.to_vec(), target_meta);
    let pel_base = pel_prefix(req.stream.key, req.stream.instance, gid);
    let updated = PelEntry {
      delivery_time: req.delivery_time,
      delivery_count: req.delivery_count,
      consumer: req.target.to_vec(),
    };
    self.put(pel_subkey(&pel_base, req.id), updated.encode()?)?;
    Ok(updated)
  }

  /// Peeks the first or last entry id in a group's PEL.
  pub(super) async fn sg_peek_pel_edge(
    &self,
    pel_base: &[u8],
    reverse: bool,
  ) -> Result<Option<StreamId>> {
    let end = prefix_end(pel_base);
    let range = if reverse {
      KeyRange::reverse(pel_base.to_vec(), end, 1)
    } else {
      KeyRange::forward(pel_base.to_vec(), end, 1)
    };
    let mut batch = KvBatch::new();
    self.txn.scan_into(&range, &mut batch, None).await?;
    let Some((raw_key, _)) = batch.iter().next() else {
      return Ok(None);
    };
    decode_subkey_id(pel_base, raw_key).map(Some)
  }

  /// Refreshes `head.first_id` after deleting the stream's earliest live entry.
  pub(super) async fn sg_refresh_first_id(
    &self,
    entry_base: &[u8],
    head: &mut StreamMeta,
  ) -> Result<()> {
    if head.len == 0 {
      head.first_id = ZERO_ID;
      return Ok(());
    }
    let end = prefix_end(entry_base);
    let mut batch = KvBatch::new();
    self
      .txn
      .scan_into(
        &KeyRange::forward(entry_base.to_vec(), end, 1),
        &mut batch,
        None,
      )
      .await?;
    let Some((raw_key, _)) = batch.iter().next() else {
      return Err(Failure::Storage);
    };
    head.first_id = decode_subkey_id(entry_base, raw_key)?;
    Ok(())
  }

  /// Scans every group record belonging to one stream instance.
  pub(super) async fn sg_scan_groups(&self, k: &[u8], instance: u128) -> Result<Vec<GroupRecord>> {
    let prefix = group_prefix(k, instance);
    let end = prefix_end(&prefix);
    let mut cursor = prefix.clone();
    let mut batch = KvBatch::new();
    let mut out = Vec::new();
    loop {
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), end.clone(), SCAN_PAGE_SIZE),
          &mut batch,
          None,
        )
        .await?;
      if batch.is_empty() {
        break;
      }
      let mut last_key = None;
      for (raw_key, val) in batch.iter() {
        let name = raw_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Failure::Storage)?
          .to_vec();
        let meta = GroupMeta::decode(val)?;
        out.push(GroupRecord {
          name,
          meta,
          cache: ConsumerCache::new(),
          dirty: false,
        });
        last_key = Some(raw_key);
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          let last = last_key.ok_or(Failure::Storage)?;
          let mut next = last.to_vec();
          next.push(0);
          if !end.is_empty() && next >= end {
            break;
          }
          cursor = next;
        }
      }
    }
    Ok(out)
  }

  /// Scans every consumer metadata record belonging to one group.
  pub(super) async fn sg_scan_consumers(
    &self,
    k: &[u8],
    instance: u128,
    group_id: u128,
  ) -> Result<Vec<(Vec<u8>, ConsumerMeta)>> {
    let prefix = consumer_prefix(k, instance, group_id);
    let end = prefix_end(&prefix);
    let mut cursor = prefix.clone();
    let mut batch = KvBatch::new();
    let mut out = Vec::new();
    loop {
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), end.clone(), SCAN_PAGE_SIZE),
          &mut batch,
          None,
        )
        .await?;
      if batch.is_empty() {
        break;
      }
      let mut last_key = None;
      for (raw_key, val) in batch.iter() {
        let name = raw_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Failure::Storage)?
          .to_vec();
        out.push((name, ConsumerMeta::decode(val)?));
        last_key = Some(raw_key);
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          let last = last_key.ok_or(Failure::Storage)?;
          let mut next = last.to_vec();
          next.push(0);
          if !end.is_empty() && next >= end {
            break;
          }
          cursor = next;
        }
      }
    }
    Ok(out)
  }

  /// Deletes every PEL entry owned by `consumer` and returns the removed count.
  pub(super) async fn sg_delete_consumer_pel(
    &mut self,
    k: &[u8],
    instance: u128,
    group: &mut GroupMeta,
    consumer: &[u8],
  ) -> Result<u64> {
    let cpel_base = cpel_prefix(k, instance, group.group_id, consumer)?;
    let end = prefix_end(&cpel_base);
    let pel_base = pel_prefix(k, instance, group.group_id);
    let mut cursor = cpel_base.clone();
    let mut batch = KvBatch::new();
    let mut pending = Vec::new();
    let mut removed = 0_u64;
    loop {
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), end.clone(), SCAN_PAGE_SIZE),
          &mut batch,
          None,
        )
        .await?;
      if batch.is_empty() {
        break;
      }
      pending.clear();
      for (raw_key, _) in batch.iter() {
        let id = decode_subkey_id(&cpel_base, raw_key)?;
        pending.push((raw_key.to_vec(), id));
      }
      let last_key = pending.last().map(|(raw, _)| raw.clone());
      for (raw_key, id) in pending.drain(..) {
        self.delete(raw_key)?;
        self.delete(pel_subkey(&pel_base, id))?;
        removed = removed.checked_add(1).ok_or(Failure::Storage)?;
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          let last = last_key.ok_or(Failure::Storage)?;
          let mut next = last;
          next.push(0);
          if !end.is_empty() && next >= end {
            break;
          }
          cursor = next;
        }
      }
    }
    group.pel_len = group.pel_len.saturating_sub(removed);
    Ok(removed)
  }

  /// Deletes all consumer, PEL, and per-consumer PEL subkeys of one destroyed group.
  pub(super) async fn sg_purge_group_subkeys(
    &mut self,
    k: &[u8],
    instance: u128,
    group_id: u128,
  ) -> Result<()> {
    self
      .sg_delete_prefix(&consumer_prefix(k, instance, group_id))
      .await?;
    self
      .sg_delete_prefix(&pel_prefix(k, instance, group_id))
      .await?;
    self
      .sg_delete_prefix(&scoped_group_prefix(k, STREAM_CPEL_TAG, instance, group_id))
      .await
  }

  /// Deletes every subkey under `prefix` across paginated KV scans.
  pub(super) async fn sg_delete_prefix(&mut self, prefix: &[u8]) -> Result<()> {
    let end = prefix_end(prefix);
    let mut cursor = prefix.to_vec();
    let mut batch = KvBatch::new();
    let mut keys = Vec::new();
    loop {
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), end.clone(), SCAN_PAGE_SIZE),
          &mut batch,
          None,
        )
        .await?;
      if batch.is_empty() {
        break;
      }
      keys.clear();
      for (raw_key, _) in batch.iter() {
        keys.push(raw_key.to_vec());
      }
      let last_key = keys.last().cloned();
      for raw_key in keys.drain(..) {
        self.delete(raw_key)?;
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          let mut next = last_key.ok_or(Failure::Storage)?;
          next.push(0);
          if !end.is_empty() && next >= end {
            break;
          }
          cursor = next;
        }
      }
    }
    Ok(())
  }
}
