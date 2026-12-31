//! Consumer-group read overlay, delivery, history re-read, and PEL flush for `XREADGROUP`.
//!
//! Uses a per-command in-memory overlay so duplicate stream keys inside one `XREADGROUP`
//! command observe buffered deliveries immediately, update ownership cleanly on re-delivery,
//! and never double-count `pel_len`.

use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_repl::StreamId;
use ihash::{HashMap, HashMapExt};

use super::{
  NOGROUP, ResolvedStart,
  codec::{
    ConsumerMeta, GroupMeta, PelEntry, STREAM_SUBKEY_TAG, consumer_subkey, cpel_prefix,
    cpel_subkey, decode_deleted_entry_reply, decode_entry_reply, entry_subkey, group_subkey,
    pel_prefix, pel_subkey,
  },
};
use crate::{
  Failure, Result,
  storage::{Batch, instance_subkey_prefix, key},
};

type ConsumerEntry = Option<(ConsumerMeta, bool)>;
type StreamIdent<'a> = (&'a [u8], &'a [u8], &'a [u8]);

/// Buffered PEL mutation for one stream id inside a single `XREADGROUP` command.
struct PelUpdate {
  entry: PelEntry,
  /// Owner stored in KV before this command (`None` when newly inserted).
  orig_owner: Option<Vec<u8>>,
}

struct GroupOverlay {
  main_key: Vec<u8>,
  instance: u128,
  consumer: Vec<u8>,
  group_meta: GroupMeta,
  consumer_meta: ConsumerMeta,
  group_dirty: bool,
  consumer_dirty: bool,
  consumer_is_new: bool,
  /// Pending PEL inserts/updates so duplicate stream keys share state without double-counting.
  pel_updates: HashMap<StreamId, PelUpdate>,
  /// Previous owners whose `pel_len` changed during re-delivery.
  other_consumers: HashMap<Vec<u8>, ConsumerEntry>,
}

impl GroupOverlay {
  fn touch_consumer(&mut self, now: u64) -> Result<()> {
    if self.consumer_is_new {
      self.consumer_is_new = false;
      self.group_meta.consumers_len = self
        .group_meta
        .consumers_len
        .checked_add(1)
        .ok_or(Failure::Storage)?;
      self.group_dirty = true;
    }
    self.consumer_meta.seen_time = now;
    self.consumer_meta.active_time = now;
    self.consumer_dirty = true;
    Ok(())
  }

  fn pending_ids_for_consumer(&self, after: StreamId, count: Option<usize>) -> Vec<StreamId> {
    let mut ids: Vec<StreamId> = self
      .pel_updates
      .iter()
      .filter(|(id, upd)| **id > after && upd.entry.consumer.as_slice() == self.consumer.as_slice())
      .map(|(&id, _)| id)
      .collect();
    if let Some(limit) = count {
      ids.sort_unstable();
      ids.truncate(limit);
    }
    ids
  }
}

/// Per-command overlay session shared across all stream targets in one `XREADGROUP`.
pub(super) struct ReadSession {
  now: u64,
  groups: HashMap<Vec<u8>, GroupOverlay>,
}

impl ReadSession {
  pub(super) fn new(now: u64) -> Self {
    Self {
      now,
      groups: HashMap::new(),
    }
  }
}

impl<'a, K: KvStore> Batch<'a, K> {
  async fn ensure_group_overlay(
    &self,
    rs: &mut ReadSession,
    raw_key: &[u8],
    group: &[u8],
    consumer: &[u8],
  ) -> Result<Vec<u8>> {
    let k = key(self.head, raw_key);
    let Some(head) = self.load_stream_head_sr(&k).await? else {
      return Err(NOGROUP);
    };
    let gkey = group_subkey(&k, head.instance, group);
    if rs.groups.contains_key(&gkey) {
      return Ok(gkey);
    }
    let Some(raw_group) = self.txn.get(&gkey, None).await? else {
      return Err(NOGROUP);
    };
    let group_meta = GroupMeta::decode(&raw_group)?;
    let ckey = consumer_subkey(&k, head.instance, group_meta.group_id, consumer);
    let (consumer_meta, consumer_is_new) = match self.txn.get(&ckey, None).await? {
      Some(raw_consumer) => (ConsumerMeta::decode(&raw_consumer)?, false),
      None => (
        ConsumerMeta {
          seen_time: rs.now,
          active_time: rs.now,
          pel_len: 0,
        },
        true,
      ),
    };
    rs.groups.insert(
      gkey.clone(),
      GroupOverlay {
        main_key: k,
        instance: head.instance,
        consumer: consumer.to_vec(),
        group_meta,
        consumer_meta,
        group_dirty: false,
        consumer_dirty: false,
        consumer_is_new,
        pel_updates: HashMap::new(),
        other_consumers: HashMap::new(),
      },
    );
    Ok(gkey)
  }

  async fn decrement_other_consumer(&self, ov: &mut GroupOverlay, owner: &[u8]) -> Result<()> {
    if let Some(slot) = ov.other_consumers.get_mut(owner) {
      if let Some((meta, dirty)) = slot.as_mut() {
        meta.pel_len = meta.pel_len.saturating_sub(1);
        *dirty = true;
      }
      return Ok(());
    }
    let ckey = consumer_subkey(&ov.main_key, ov.instance, ov.group_meta.group_id, owner);
    let updated = match self.txn.get(&ckey, None).await? {
      Some(raw) => {
        let mut meta = ConsumerMeta::decode(&raw)?;
        meta.pel_len = meta.pel_len.saturating_sub(1);
        Some((meta, true))
      }
      None => None,
    };
    ov.other_consumers.insert(owner.to_vec(), updated);
    Ok(())
  }

  pub(super) async fn read_group_stream(
    &self,
    rs: &mut ReadSession,
    ident: StreamIdent<'_>,
    opts: (ResolvedStart, Option<usize>, bool),
  ) -> Result<Vec<Reply>> {
    let (raw_key, group, consumer) = ident;
    let (start, count, noack) = opts;
    let gkey = self
      .ensure_group_overlay(rs, raw_key, group, consumer)
      .await?;
    match start {
      ResolvedStart::Undelivered => {
        self
          .deliver_new_group_entries(rs, &gkey, count, noack)
          .await
      }
      ResolvedStart::After(after) => self.read_group_history(rs, &gkey, after, count).await,
      ResolvedStart::Max => Err(Failure::Storage),
    }
  }

  async fn deliver_new_group_entries(
    &self,
    rs: &mut ReadSession,
    gkey: &[u8],
    count: Option<usize>,
    noack: bool,
  ) -> Result<Vec<Reply>> {
    let (main_key, instance, group_id, consumer_name, last_id) = {
      let ov = rs.groups.get(gkey).ok_or(Failure::Storage)?;
      (
        ov.main_key.clone(),
        ov.instance,
        ov.group_meta.group_id,
        ov.consumer.clone(),
        ov.group_meta.last_id,
      )
    };
    let entry_base = instance_subkey_prefix(&main_key, STREAM_SUBKEY_TAG, instance);
    let pel_base = pel_prefix(&main_key, instance, group_id);
    let entries = self.scan_after(&entry_base, last_id, count, true).await?;
    if entries.is_empty() {
      return Ok(Vec::new());
    }
    let mut replies = Vec::with_capacity(entries.len());
    for (id, body) in entries {
      replies.push(decode_entry_reply(id, &body)?);
      let existing = if noack {
        None
      } else {
        let in_overlay = rs
          .groups
          .get(gkey)
          .is_some_and(|ov| ov.pel_updates.contains_key(&id));
        if in_overlay {
          None
        } else {
          match self.txn.get(&pel_subkey(&pel_base, id), None).await? {
            Some(raw) => Some(PelEntry::decode(&raw)?),
            None => None,
          }
        }
      };
      let ov = rs.groups.get_mut(gkey).ok_or(Failure::Storage)?;
      if id > ov.group_meta.last_id {
        ov.group_meta.last_id = id;
      }
      if let Some(er) = ov.group_meta.entries_read.as_mut() {
        *er = er.checked_add(1).ok_or(Failure::Storage)?;
      }
      ov.group_dirty = true;
      ov.touch_consumer(rs.now)?;
      if noack {
        continue;
      }
      if let Some(upd) = ov.pel_updates.get_mut(&id) {
        upd.entry.delivery_time = rs.now;
        upd.entry.delivery_count = upd
          .entry
          .delivery_count
          .checked_add(1)
          .ok_or(Failure::Storage)?;
        continue;
      }
      match existing {
        Some(mut pel) => {
          let orig_owner = pel.consumer.clone();
          pel.delivery_time = rs.now;
          pel.delivery_count = pel.delivery_count.checked_add(1).ok_or(Failure::Storage)?;
          if orig_owner.as_slice() != consumer_name.as_slice() {
            self.decrement_other_consumer(ov, &orig_owner).await?;
            ov.consumer_meta.pel_len = ov
              .consumer_meta
              .pel_len
              .checked_add(1)
              .ok_or(Failure::Storage)?;
            pel.consumer = consumer_name.clone();
          }
          ov.pel_updates.insert(
            id,
            PelUpdate {
              entry: pel,
              orig_owner: Some(orig_owner),
            },
          );
        }
        None => {
          ov.group_meta.pel_len = ov
            .group_meta
            .pel_len
            .checked_add(1)
            .ok_or(Failure::Storage)?;
          ov.consumer_meta.pel_len = ov
            .consumer_meta
            .pel_len
            .checked_add(1)
            .ok_or(Failure::Storage)?;
          ov.pel_updates.insert(
            id,
            PelUpdate {
              entry: PelEntry {
                delivery_time: rs.now,
                delivery_count: 1,
                consumer: consumer_name.clone(),
              },
              orig_owner: None,
            },
          );
        }
      }
    }
    Ok(replies)
  }

  async fn read_group_history(
    &self,
    rs: &mut ReadSession,
    gkey: &[u8],
    after: StreamId,
    count: Option<usize>,
  ) -> Result<Vec<Reply>> {
    let (main_key, instance, group_id, consumer_name, buffered_ids) = {
      let ov = rs.groups.get(gkey).ok_or(Failure::Storage)?;
      (
        ov.main_key.clone(),
        ov.instance,
        ov.group_meta.group_id,
        ov.consumer.clone(),
        ov.pending_ids_for_consumer(after, count),
      )
    };
    let cpel_base = cpel_prefix(&main_key, instance, group_id, &consumer_name)?;
    let mut ids: Vec<StreamId> = self
      .scan_after(&cpel_base, after, count, false)
      .await?
      .into_iter()
      .map(|(id, _)| id)
      .collect();
    // Merge entries buffered in `ov.pel_updates` so `> ... 0-0` in one command sees them.
    if !buffered_ids.is_empty() {
      ids.extend(buffered_ids);
      ids.sort_unstable();
      ids.dedup();
      if let Some(limit) = count {
        ids.truncate(limit);
      }
    }
    if ids.is_empty() {
      return Ok(Vec::new());
    }
    let pel_base = pel_prefix(&main_key, instance, group_id);
    let entry_base = instance_subkey_prefix(&main_key, STREAM_SUBKEY_TAG, instance);
    let mut replies = Vec::with_capacity(ids.len());
    for id in ids {
      let in_overlay = rs
        .groups
        .get(gkey)
        .is_some_and(|ov| ov.pel_updates.contains_key(&id));
      if in_overlay {
        let ov = rs.groups.get_mut(gkey).ok_or(Failure::Storage)?;
        let upd = ov.pel_updates.get_mut(&id).ok_or(Failure::Storage)?;
        upd.entry.delivery_count = upd
          .entry
          .delivery_count
          .checked_add(1)
          .ok_or(Failure::Storage)?;
        upd.entry.delivery_time = rs.now;
        ov.touch_consumer(rs.now)?;
      } else {
        let raw = self
          .txn
          .get(&pel_subkey(&pel_base, id), None)
          .await?
          .ok_or(Failure::Storage)?;
        let mut pel = PelEntry::decode(&raw)?;
        let orig_owner = pel.consumer.clone();
        pel.delivery_count = pel.delivery_count.checked_add(1).ok_or(Failure::Storage)?;
        pel.delivery_time = rs.now;
        let ov = rs.groups.get_mut(gkey).ok_or(Failure::Storage)?;
        ov.touch_consumer(rs.now)?;
        ov.pel_updates.insert(
          id,
          PelUpdate {
            entry: pel,
            orig_owner: Some(orig_owner),
          },
        );
      }
      match self.txn.get(&entry_subkey(&entry_base, id), None).await? {
        Some(body) => replies.push(decode_entry_reply(id, &body)?),
        None => replies.push(decode_deleted_entry_reply(id)),
      }
    }
    Ok(replies)
  }

  pub(super) fn flush_read_session(&mut self, rs: ReadSession) -> Result<()> {
    for (gkey, ov) in rs.groups {
      let gid = ov.group_meta.group_id;
      let pel_base = pel_prefix(&ov.main_key, ov.instance, gid);
      for (id, upd) in ov.pel_updates {
        self.put(pel_subkey(&pel_base, id), upd.entry.encode()?)?;
        match upd.orig_owner {
          None => {
            let new_base = cpel_prefix(&ov.main_key, ov.instance, gid, &upd.entry.consumer)?;
            self.put(cpel_subkey(&new_base, id), Vec::new())?;
          }
          Some(orig) if orig.as_slice() != upd.entry.consumer.as_slice() => {
            let old_base = cpel_prefix(&ov.main_key, ov.instance, gid, &orig)?;
            self.delete(cpel_subkey(&old_base, id))?;
            let new_base = cpel_prefix(&ov.main_key, ov.instance, gid, &upd.entry.consumer)?;
            self.put(cpel_subkey(&new_base, id), Vec::new())?;
          }
          Some(_) => {}
        }
      }
      for (name, slot) in ov.other_consumers {
        if let Some((meta, true)) = slot {
          self.put(
            consumer_subkey(&ov.main_key, ov.instance, gid, &name),
            meta.encode(),
          )?;
        }
      }
      if ov.consumer_dirty {
        self.put(
          consumer_subkey(&ov.main_key, ov.instance, gid, &ov.consumer),
          ov.consumer_meta.encode(),
        )?;
      }
      if ov.group_dirty {
        self.put(gkey, ov.group_meta.encode())?;
      }
    }
    Ok(())
  }
}
