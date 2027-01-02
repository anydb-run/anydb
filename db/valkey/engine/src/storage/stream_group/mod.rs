//! Valkey 9.2 stream consumer group and PEL management (`VK3_34`).
//!
//! Covers all 14 commands: `XACK`, `XACKDEL`, `XAUTOCLAIM`, `XCLAIM`,
//! `XGROUP CREATE|CREATECONSUMER|DELCONSUMER|DESTROY|HELP|SETID`,
//! `XINFO CONSUMERS|GROUPS|HELP`, and `XPENDING`.
//!
//! Aligns with `storage/stream/` (`TAG_STREAM = 6`, `STREAM_SUBKEY_TAG = b'X'`,
//! 80-byte `StreamHead`) using instance-scoped sidecar domains:
//! - `b'G'`: group metadata (`[key, b'G', instance_le16, group_name]`)
//! - `b'C'`: consumer metadata (`[key, b'C', instance_le16, group_id_le16, consumer]`)
//! - `b'L'`: PEL entries ordered by id (`[key, b'L', instance_le16, group_id_le16, id_wire]`)
//! - `b'O'`: per-consumer PEL index (`[key, b'O', instance_le16, group_id_le16, len_be4, consumer, id_wire]`)

mod codec;
mod parse;
mod pel;
mod query;

use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use anydb_valkey_repl::{StreamGroup, StreamId};
use codec::{
  BUSY_GROUP, CREATE_REQUIRES_KEY, NO_GROUP, StreamMeta, ZERO_ID, decode_entry_reply,
  decode_subkey_id, entry_subkey, estimate_entries_read, format_id, parse_group_id,
};
pub(super) use codec::{
  ConsumerMeta, GroupMeta, PelEntry, STREAM_CONSUMER_TAG, STREAM_CPEL_TAG, STREAM_GROUP_TAG,
  STREAM_PEL_TAG, consumer_subkey, cpel_prefix, cpel_subkey, group_subkey, pel_prefix, pel_subkey,
};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
pub(in crate::storage) use parse::{AckDelPolicy, StreamGroupCmd};
use parse::{
  DeliveryTimeOpt, parse_xack, parse_xackdel, parse_xautoclaim, parse_xclaim, parse_xgroup_create,
  parse_xgroup_setid,
};
use pel::{ConsumerCache, GroupRecord, PelTransfer, SCAN_PAGE_SIZE, StreamRef};

use super::{
  Batch, Failure, OK, Result, SYNTAX, count_reply, instance_subkey_prefix, key, prefix_end,
  stream::STREAM_SUBKEY_TAG,
};
use crate::Access;

const XGROUP_HELP_LINES: &[&[u8]] = &[
  b"XGROUP <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
  b"CREATE <key> <groupname> <id|$> [option]",
  b"    Create a new consumer group. Options are:",
  b"    * MKSTREAM",
  b"      Create the empty stream if it does not exist.",
  b"    * ENTRIESREAD <entries_read>",
  b"      Set the group's entries_read counter (0 for none).",
  b"CREATECONSUMER <key> <groupname> <consumer>",
  b"    Create the specified consumer in the group.",
  b"DELCONSUMER <key> <groupname> <consumer>",
  b"    Remove the specified consumer from the group.",
  b"DESTROY <key> <groupname>",
  b"    Remove the specified group.",
  b"SETID <key> <groupname> <id|$> [ENTRIESREAD <entries_read>]",
  b"    Set the last delivered ID for the group.",
  b"HELP",
  b"    Prints this help.",
];

const XINFO_HELP_LINES: &[&[u8]] = &[
  b"XINFO <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
  b"CONSUMERS <key> <groupname>",
  b"    Show consumers of <groupname>.",
  b"GROUPS <key>",
  b"    Show the stream consumer groups.",
  b"STREAM <key> [FULL [COUNT <count>]]",
  b"    Show information about the stream.",
  b"HELP",
  b"    Prints this help.",
];

fn help_reply(lines: &[&[u8]]) -> Reply {
  Reply::Array(
    lines
      .iter()
      .map(|line| Reply::Bulk(line.to_vec()))
      .collect(),
  )
}

fn to_i64(val: u64) -> Result<i64> {
  i64::try_from(val).map_err(|_| Failure::Storage)
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Dispatches one of the 14 stream consumer group commands.
  pub(super) async fn stream_group_cmd(
    &mut self,
    cmd: StreamGroupCmd,
    access: &Access,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    match cmd {
      StreamGroupCmd::XgroupHelp => {
        if args.len() != 1 {
          return Err(SYNTAX);
        }
        Ok(help_reply(XGROUP_HELP_LINES))
      }
      StreamGroupCmd::XinfoHelp => {
        if args.len() != 1 {
          return Err(SYNTAX);
        }
        Ok(help_reply(XINFO_HELP_LINES))
      }
      StreamGroupCmd::XgroupCreate => self.xgroup_create(access, args).await,
      StreamGroupCmd::XgroupCreateConsumer => self.xgroup_create_consumer(access, args).await,
      StreamGroupCmd::XgroupDelConsumer => self.xgroup_del_consumer(access, args).await,
      StreamGroupCmd::XgroupDestroy => self.xgroup_destroy(access, args).await,
      StreamGroupCmd::XgroupSetId => self.xgroup_setid(access, args).await,
      StreamGroupCmd::XinfoConsumers => self.xinfo_consumers(access, args).await,
      StreamGroupCmd::XinfoGroups => self.xinfo_groups(access, args).await,
      StreamGroupCmd::Xack => self.xack(args).await,
      StreamGroupCmd::XackDel => self.xackdel(args).await,
      StreamGroupCmd::XautoClaim => self.xautoclaim(args).await,
      StreamGroupCmd::Xclaim => self.xclaim(args).await,
      StreamGroupCmd::Xpending => self.xpending(args).await,
    }
  }

  fn next_group_id(&self) -> Result<u128> {
    let mut bytes = [0_u8; 16];
    anydb_base::random_fill(&mut bytes).map_err(|_| Failure::Storage)?;
    Ok(u128::from_le_bytes(bytes))
  }

  async fn xgroup_create(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let parsed = parse_xgroup_create(args)?;
    access.check(parsed.key, true)?;
    let k = key(self.head, parsed.key);
    let head = match self.sg_load_stream(&k).await? {
      Some(head) => head,
      None if parsed.mkstream => {
        let created = StreamMeta::new(0, self.next_instance_id()?);
        self.sg_put_stream(k.clone(), &created)?;
        created
      }
      None => return Err(CREATE_REQUIRES_KEY),
    };
    if self
      .sg_load_group(&k, head.instance, parsed.group)
      .await?
      .is_some()
    {
      return Err(BUSY_GROUP);
    }
    let last_id = parse_group_id(parsed.id_raw, head.last_id)?;
    let entries_read = estimate_entries_read(parsed.entries_read, last_id, &head);
    let meta = GroupMeta {
      group_id: self.next_group_id()?,
      last_id,
      entries_read,
      pel_len: 0,
      consumers_len: 0,
    };
    self.sg_put_group(&k, head.instance, parsed.group, &meta)?;
    Ok(Reply::status(OK))
  }

  async fn xgroup_create_consumer(
    &mut self,
    access: &Access,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    if args.len() != 4 {
      return Err(SYNTAX);
    }
    let raw_key = args[1].as_bytes();
    let group_name = args[2].as_bytes();
    let consumer_name = args[3].as_bytes();
    access.check(raw_key, true)?;
    let k = key(self.head, raw_key);
    let head = self.sg_load_stream(&k).await?.ok_or(NO_GROUP)?;
    let mut group = self
      .sg_load_group(&k, head.instance, group_name)
      .await?
      .ok_or(NO_GROUP)?;
    let mut cache = ConsumerCache::new();
    let before = group.consumers_len;
    self
      .sg_ensure_consumer(&k, head.instance, &mut group, consumer_name, &mut cache)
      .await?;
    if group.consumers_len == before {
      return Ok(Reply::Integer(0));
    }
    self.sg_flush_consumers(&k, head.instance, group.group_id, cache)?;
    self.sg_put_group(&k, head.instance, group_name, &group)?;
    Ok(Reply::Integer(1))
  }

  async fn xgroup_del_consumer(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 4 {
      return Err(SYNTAX);
    }
    let raw_key = args[1].as_bytes();
    let group_name = args[2].as_bytes();
    let consumer_name = args[3].as_bytes();
    access.check(raw_key, true)?;
    let k = key(self.head, raw_key);
    let head = self.sg_load_stream(&k).await?.ok_or(NO_GROUP)?;
    let mut group = self
      .sg_load_group(&k, head.instance, group_name)
      .await?
      .ok_or(NO_GROUP)?;
    let subkey = consumer_subkey(&k, head.instance, group.group_id, consumer_name);
    if self.txn.get(&subkey, None).await?.is_none() {
      return Ok(Reply::Integer(0));
    }
    let removed = self
      .sg_delete_consumer_pel(&k, head.instance, &mut group, consumer_name)
      .await?;
    self.delete(subkey)?;
    group.consumers_len = group.consumers_len.saturating_sub(1);
    self.sg_put_group(&k, head.instance, group_name, &group)?;
    Ok(Reply::Integer(to_i64(removed)?))
  }

  async fn xgroup_destroy(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 3 {
      return Err(SYNTAX);
    }
    let raw_key = args[1].as_bytes();
    let group_name = args[2].as_bytes();
    access.check(raw_key, true)?;
    let k = key(self.head, raw_key);
    let Some(head) = self.sg_load_stream(&k).await? else {
      return Ok(Reply::Integer(0));
    };
    let subkey = group_subkey(&k, head.instance, group_name);
    let Some(raw_group) = self.txn.get(&subkey, None).await? else {
      return Ok(Reply::Integer(0));
    };
    let group = GroupMeta::decode(&raw_group)?;
    self.delete(subkey)?;
    self
      .sg_purge_group_subkeys(&k, head.instance, group.group_id)
      .await?;
    Ok(Reply::Integer(1))
  }

  async fn xgroup_setid(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let parsed = parse_xgroup_setid(args)?;
    access.check(parsed.key, true)?;
    let k = key(self.head, parsed.key);
    let head = self.sg_load_stream(&k).await?.ok_or(NO_GROUP)?;
    let mut group = self
      .sg_load_group(&k, head.instance, parsed.group)
      .await?
      .ok_or(NO_GROUP)?;
    group.last_id = parse_group_id(parsed.id_raw, head.last_id)?;
    group.entries_read = estimate_entries_read(parsed.entries_read, group.last_id, &head);
    self.sg_put_group(&k, head.instance, parsed.group, &group)?;
    Ok(Reply::status(OK))
  }

  async fn xack(&mut self, args: &[CmdArg<'_>]) -> Result<Reply> {
    let parsed = parse_xack(args)?;
    let k = key(self.head, args[0].as_bytes());
    let Some(head) = self.sg_load_stream(&k).await? else {
      return Ok(Reply::Integer(0));
    };
    let Some(mut group) = self.sg_load_group(&k, head.instance, parsed.group).await? else {
      return Ok(Reply::Integer(0));
    };
    let stream = StreamRef {
      key: &k,
      instance: head.instance,
    };
    let pel_base = pel_prefix(&k, head.instance, group.group_id);
    let mut cache = ConsumerCache::new();
    let mut seen = HashSet::with_capacity(parsed.ids.len());
    let mut acked = 0_usize;
    for id in parsed.ids {
      if !seen.insert(id) {
        continue;
      }
      let Some(existing) = self.sg_load_pel(&pel_base, id).await? else {
        continue;
      };
      self
        .sg_remove_pel(stream, &mut group, id, &existing, &mut cache)
        .await?;
      acked += 1;
    }
    if acked > 0 {
      self.sg_flush_consumers(&k, head.instance, group.group_id, cache)?;
      self.sg_put_group(&k, head.instance, parsed.group, &group)?;
    }
    count_reply(acked)
  }

  async fn apply_groups_del_policy(
    &mut self,
    stream: StreamRef<'_>,
    id: StreamId,
    entry_exists: bool,
    policy: AckDelPolicy,
    groups: &mut [GroupRecord],
  ) -> Result<bool> {
    if matches!(policy, AckDelPolicy::KeepRef) {
      return Ok(false);
    }
    for record in groups.iter_mut() {
      let other_pel = pel_prefix(stream.key, stream.instance, record.meta.group_id);
      let existing = self.sg_load_pel(&other_pel, id).await?;
      match policy {
        AckDelPolicy::Acked => {
          if existing.is_some() || (entry_exists && id > record.meta.last_id) {
            return Ok(true);
          }
        }
        AckDelPolicy::DelRef => {
          if let Some(pel) = existing {
            self
              .sg_remove_pel(stream, &mut record.meta, id, &pel, &mut record.cache)
              .await?;
            record.dirty = true;
          }
        }
        AckDelPolicy::KeepRef => {}
      }
    }
    Ok(false)
  }

  /// Writes consumer groups, consumers, PEL entries, and per-consumer indices for one snapshot.
  pub(in crate::storage) fn put_stream_snapshot_groups(
    &mut self,
    k: &[u8],
    instance: u128,
    group_li: &[StreamGroup],
  ) -> Result<()> {
    let mut group_names = HashSet::with_capacity(group_li.len());
    for group in group_li {
      if !group_names.insert(group.name.as_slice()) {
        return Err(Failure::Storage);
      }
      let group_id = self.next_group_id()?;
      let mut pending_map: HashMap<StreamId, (u64, u64)> =
        HashMap::with_capacity(group.pending_li.len());
      for entry in &group.pending_li {
        if pending_map
          .insert(entry.id, (entry.delivery_time_ms, entry.delivery_count))
          .is_some()
        {
          return Err(Failure::Storage);
        }
      }
      let pel_base = pel_prefix(k, instance, group_id);
      let mut consumer_names = HashSet::with_capacity(group.consumer_li.len());
      for consumer in &group.consumer_li {
        if !consumer_names.insert(consumer.name.as_slice()) {
          return Err(Failure::Storage);
        }
        let pel_len = u64::try_from(consumer.pel_id_li.len()).map_err(|_| Failure::Storage)?;
        let meta = ConsumerMeta {
          seen_time: consumer.seen_time_ms,
          active_time: consumer.active_time_ms,
          pel_len,
        };
        self.put(
          consumer_subkey(k, instance, group_id, &consumer.name),
          meta.encode(),
        )?;
        let cpel_base = cpel_prefix(k, instance, group_id, &consumer.name)?;
        for &id in &consumer.pel_id_li {
          let (delivery_time, delivery_count) = pending_map.remove(&id).ok_or(Failure::Storage)?;
          let pel = PelEntry {
            delivery_time,
            delivery_count,
            consumer: consumer.name.clone(),
          };
          self.put(pel_subkey(&pel_base, id), pel.encode()?)?;
          self.put(cpel_subkey(&cpel_base, id), Vec::new())?;
        }
      }
      if !pending_map.is_empty() {
        return Err(Failure::Storage);
      }
      let meta = GroupMeta {
        group_id,
        last_id: group.last_id,
        entries_read: Some(group.entries_read),
        pel_len: u64::try_from(group.pending_li.len()).map_err(|_| Failure::Storage)?,
        consumers_len: u64::try_from(group.consumer_li.len()).map_err(|_| Failure::Storage)?,
      };
      self.sg_put_group(k, instance, &group.name, &meta)?;
    }
    Ok(())
  }

  /// Executes `XDELEX` across all consumer groups attached to one live stream.
  pub(in crate::storage) async fn xdelex_with_groups(
    &mut self,
    k: Vec<u8>,
    policy: AckDelPolicy,
    ids: &[StreamId],
  ) -> Result<Vec<i64>> {
    let Some(mut head) = self.sg_load_stream(&k).await? else {
      return Ok(vec![-1; ids.len()]);
    };
    let mut groups = if matches!(policy, AckDelPolicy::KeepRef) {
      Vec::new()
    } else {
      self.sg_scan_groups(&k, head.instance).await?
    };
    let stream = StreamRef {
      key: &k,
      instance: head.instance,
    };
    let entry_base = instance_subkey_prefix(&k, STREAM_SUBKEY_TAG, head.instance);
    let mut seen = HashSet::with_capacity(ids.len());
    let mut results = Vec::with_capacity(ids.len());
    let mut head_dirty = false;
    let mut touched_first = false;
    for &id in ids {
      if !seen.insert(id) {
        results.push(-1);
        continue;
      }
      let entry_key = entry_subkey(&entry_base, id);
      let entry_exists = self.txn.get(&entry_key, None).await?.is_some();
      let blocked = self
        .apply_groups_del_policy(stream, id, entry_exists, policy, &mut groups)
        .await?;
      if blocked {
        results.push(2);
        continue;
      }
      if !entry_exists {
        results.push(-1);
        continue;
      }
      self.delete(entry_key)?;
      head.len = head.len.checked_sub(1).ok_or(Failure::Storage)?;
      if id > head.max_deleted_id {
        head.max_deleted_id = id;
      }
      if id == head.first_id {
        touched_first = true;
      }
      head_dirty = true;
      results.push(1);
    }
    for group in groups {
      if group.dirty {
        self.sg_flush_consumers(&k, head.instance, group.meta.group_id, group.cache)?;
        self.sg_put_group(&k, head.instance, &group.name, &group.meta)?;
      }
    }
    if head_dirty {
      if touched_first {
        self.sg_refresh_first_id(&entry_base, &mut head).await?;
      }
      self.sg_put_stream(k, &head)?;
    }
    Ok(results)
  }

  async fn xackdel(&mut self, args: &[CmdArg<'_>]) -> Result<Reply> {
    let parsed = parse_xackdel(args)?;
    let k = key(self.head, args[0].as_bytes());
    let Some(mut head) = self.sg_load_stream(&k).await? else {
      return Ok(Reply::Array(vec![Reply::Integer(-1); parsed.ids.len()]));
    };
    let mut group = self
      .sg_load_group(&k, head.instance, parsed.group)
      .await?
      .ok_or(NO_GROUP)?;
    let mut others = if matches!(parsed.policy, AckDelPolicy::KeepRef) {
      Vec::new()
    } else {
      self
        .sg_scan_groups(&k, head.instance)
        .await?
        .into_iter()
        .filter(|g| g.name.as_slice() != parsed.group)
        .collect()
    };
    let stream = StreamRef {
      key: &k,
      instance: head.instance,
    };
    let entry_base = instance_subkey_prefix(&k, STREAM_SUBKEY_TAG, head.instance);
    let pel_base = pel_prefix(&k, head.instance, group.group_id);
    let mut cache = ConsumerCache::new();
    let mut seen = HashSet::with_capacity(parsed.ids.len());
    let mut results = Vec::with_capacity(parsed.ids.len());
    let mut group_dirty = false;
    let mut head_dirty = false;
    let mut touched_first = false;
    for id in parsed.ids {
      if !seen.insert(id) {
        results.push(Reply::Integer(-1));
        continue;
      }
      if let Some(existing) = self.sg_load_pel(&pel_base, id).await? {
        self
          .sg_remove_pel(stream, &mut group, id, &existing, &mut cache)
          .await?;
        group_dirty = true;
      }
      let entry_key = entry_subkey(&entry_base, id);
      if self.txn.get(&entry_key, None).await?.is_none() {
        results.push(Reply::Integer(-1));
        continue;
      }
      let blocked = self
        .apply_groups_del_policy(stream, id, true, parsed.policy, &mut others)
        .await?;
      if blocked {
        results.push(Reply::Integer(2));
        continue;
      }
      self.delete(entry_key)?;
      head.len = head.len.checked_sub(1).ok_or(Failure::Storage)?;
      if id > head.max_deleted_id {
        head.max_deleted_id = id;
      }
      if id == head.first_id {
        touched_first = true;
      }
      head_dirty = true;
      results.push(Reply::Integer(1));
    }
    if group_dirty {
      self.sg_flush_consumers(&k, head.instance, group.group_id, cache)?;
      self.sg_put_group(&k, head.instance, parsed.group, &group)?;
    }
    for other in others {
      if other.dirty {
        self.sg_flush_consumers(&k, head.instance, other.meta.group_id, other.cache)?;
        self.sg_put_group(&k, head.instance, &other.name, &other.meta)?;
      }
    }
    if head_dirty {
      if touched_first {
        self.sg_refresh_first_id(&entry_base, &mut head).await?;
      }
      self.sg_put_stream(k, &head)?;
    }
    Ok(Reply::Array(results))
  }

  async fn xclaim(&mut self, args: &[CmdArg<'_>]) -> Result<Reply> {
    let parsed = parse_xclaim(args)?;
    let k = key(self.head, args[0].as_bytes());
    let head = self.sg_load_stream(&k).await?.ok_or(NO_GROUP)?;
    let mut group = self
      .sg_load_group(&k, head.instance, parsed.group)
      .await?
      .ok_or(NO_GROUP)?;
    let stream = StreamRef {
      key: &k,
      instance: head.instance,
    };
    let entry_base = instance_subkey_prefix(&k, STREAM_SUBKEY_TAG, head.instance);
    let pel_base = pel_prefix(&k, head.instance, group.group_id);
    let delivery_time = match parsed.time_opt {
      DeliveryTimeOpt::Now => self.now,
      DeliveryTimeOpt::Idle(ms) => self.now.saturating_sub(ms),
      DeliveryTimeOpt::Time(ts) => ts,
    };
    let mut cache = ConsumerCache::new();
    let mut pel_overlay: HashMap<StreamId, Option<PelEntry>> = HashMap::new();
    let mut claimed = Vec::new();
    let mut dirty = false;
    for id in parsed.ids {
      let existing = match pel_overlay.get(&id) {
        Some(cached) => cached.clone(),
        None => self.sg_load_pel(&pel_base, id).await?,
      };
      if let Some(pel) = &existing
        && self.now.saturating_sub(pel.delivery_time) < parsed.min_idle
      {
        continue;
      }
      if existing.is_none() && !parsed.force {
        continue;
      }
      let Some(body) = self.txn.get(&entry_subkey(&entry_base, id), None).await? else {
        if let Some(pel) = &existing {
          self
            .sg_remove_pel(stream, &mut group, id, pel, &mut cache)
            .await?;
          pel_overlay.insert(id, None);
          dirty = true;
        }
        continue;
      };
      let delivery_count = match (parsed.retry_count, &existing) {
        (Some(explicit), _) => explicit,
        (None, Some(pel)) if parsed.justid => pel.delivery_count,
        (None, Some(pel)) => pel.delivery_count.saturating_add(1),
        (None, None) => 1,
      };
      let req = PelTransfer {
        stream,
        id,
        target: parsed.consumer,
        delivery_time,
        delivery_count,
      };
      let updated = self
        .sg_transfer_pel(&req, &mut group, existing.as_ref(), &mut cache)
        .await?;
      pel_overlay.insert(id, Some(updated));
      dirty = true;
      if parsed.justid {
        claimed.push(Reply::Bulk(format_id(id)));
      } else {
        claimed.push(decode_entry_reply(id, &body)?);
      }
    }
    if let Some(last_id) = parsed.last_id
      && last_id > group.last_id
    {
      group.last_id = last_id;
      dirty = true;
    }
    if dirty {
      self.sg_flush_consumers(&k, head.instance, group.group_id, cache)?;
      self.sg_put_group(&k, head.instance, parsed.group, &group)?;
    }
    Ok(Reply::Array(claimed))
  }

  async fn xautoclaim(&mut self, args: &[CmdArg<'_>]) -> Result<Reply> {
    let parsed = parse_xautoclaim(args)?;
    let k = key(self.head, args[0].as_bytes());
    let head = self.sg_load_stream(&k).await?.ok_or(NO_GROUP)?;
    let mut group = self
      .sg_load_group(&k, head.instance, parsed.group)
      .await?
      .ok_or(NO_GROUP)?;
    let stream = StreamRef {
      key: &k,
      instance: head.instance,
    };
    let entry_base = instance_subkey_prefix(&k, STREAM_SUBKEY_TAG, head.instance);
    let pel_base = pel_prefix(&k, head.instance, group.group_id);
    let end = prefix_end(&pel_base);
    let mut cursor = pel_subkey(&pel_base, parsed.start);
    let max_attempts = parsed.count.saturating_mul(10).max(100);
    let mut attempts = 0_usize;
    let mut next_cursor = ZERO_ID;
    let mut claimed = Vec::new();
    let mut deleted = Vec::new();
    let mut cache = ConsumerCache::new();
    let mut dirty = false;
    let mut batch = KvBatch::new();
    type PelPageItem = (Vec<u8>, StreamId, PelEntry);
    let mut page_items: Vec<PelPageItem> = Vec::new();
    'outer: loop {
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
      page_items.clear();
      for (raw_key, val) in batch.iter() {
        let id = decode_subkey_id(&pel_base, raw_key)?;
        page_items.push((raw_key.to_vec(), id, PelEntry::decode(val)?));
      }
      let page_last = page_items.last().map(|(raw, ..)| raw.clone());
      for (_, id, pel) in page_items.drain(..) {
        if claimed.len() >= parsed.count || attempts >= max_attempts {
          next_cursor = id;
          break 'outer;
        }
        attempts += 1;
        if self.now.saturating_sub(pel.delivery_time) < parsed.min_idle {
          continue;
        }
        let Some(body) = self.txn.get(&entry_subkey(&entry_base, id), None).await? else {
          self
            .sg_remove_pel(stream, &mut group, id, &pel, &mut cache)
            .await?;
          deleted.push(Reply::Bulk(format_id(id)));
          dirty = true;
          continue;
        };
        let delivery_count = if parsed.justid {
          pel.delivery_count
        } else {
          pel.delivery_count.saturating_add(1)
        };
        let req = PelTransfer {
          stream,
          id,
          target: parsed.consumer,
          delivery_time: self.now,
          delivery_count,
        };
        self
          .sg_transfer_pel(&req, &mut group, Some(&pel), &mut cache)
          .await?;
        dirty = true;
        if parsed.justid {
          claimed.push(Reply::Bulk(format_id(id)));
        } else {
          claimed.push(decode_entry_reply(id, &body)?);
        }
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          let last = page_last.ok_or(Failure::Storage)?;
          let mut next = last;
          next.push(0);
          if !end.is_empty() && next >= end {
            break;
          }
          cursor = next;
        }
      }
    }
    if dirty {
      self.sg_flush_consumers(&k, head.instance, group.group_id, cache)?;
      self.sg_put_group(&k, head.instance, parsed.group, &group)?;
    }
    Ok(Reply::Array(vec![
      Reply::Bulk(format_id(next_cursor)),
      Reply::Array(claimed),
      Reply::Array(deleted),
    ]))
  }
}
