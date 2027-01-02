//! Read-only query commands for stream consumer groups (`XINFO GROUPS`, `XINFO CONSUMERS`, `XPENDING`).

use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use anydb_valkey_repl::StreamId;

use super::{
  super::{Batch, Failure, Result, SYNTAX, key, prefix_end},
  codec::{
    GroupMeta, NO_GROUP, NO_SUCH_KEY, PelEntry, StreamMeta, consumer_subkey, cpel_prefix,
    cpel_subkey, decode_subkey_id, format_id, format_u64, group_lag, next_id, pel_prefix,
    pel_subkey,
  },
  parse::{PendingRange, XpendingForm, parse_xpending},
  pel::SCAN_PAGE_SIZE,
};
use crate::Access;

fn to_i64(val: u64) -> Result<i64> {
  i64::try_from(val).map_err(|_| Failure::Storage)
}

fn group_info_map(name: Vec<u8>, meta: &GroupMeta, head: &StreamMeta) -> Result<Reply> {
  let entries_read = match meta.entries_read {
    Some(val) => Reply::Integer(to_i64(val)?),
    None => Reply::Null,
  };
  let lag = match group_lag(meta, head.entries_added) {
    Some(val) => Reply::Integer(to_i64(val)?),
    None => Reply::Null,
  };
  Ok(Reply::Map(vec![
    (Reply::Bulk(b"name".to_vec()), Reply::Bulk(name)),
    (
      Reply::Bulk(b"consumers".to_vec()),
      Reply::Integer(to_i64(meta.consumers_len)?),
    ),
    (
      Reply::Bulk(b"pending".to_vec()),
      Reply::Integer(to_i64(meta.pel_len)?),
    ),
    (
      Reply::Bulk(b"last-delivered-id".to_vec()),
      Reply::Bulk(format_id(meta.last_id)),
    ),
    (Reply::Bulk(b"entries-read".to_vec()), entries_read),
    (Reply::Bulk(b"lag".to_vec()), lag),
  ]))
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Returns the `XINFO GROUPS` reply array for a loaded stream instance.
  pub(super) async fn xinfo_groups_reply(&self, k: &[u8], head: &StreamMeta) -> Result<Reply> {
    let groups = self.sg_scan_groups(k, head.instance).await?;
    let mut out = Vec::with_capacity(groups.len());
    for group in groups {
      out.push(group_info_map(group.name, &group.meta, head)?);
    }
    Ok(Reply::Array(out))
  }

  /// Counts consumer groups attached to one stream instance.
  pub(in crate::storage) async fn stream_groups_count(
    &self,
    k: &[u8],
    instance: u128,
  ) -> Result<usize> {
    Ok(self.sg_scan_groups(k, instance).await?.len())
  }

  /// Returns `XINFO GROUPS` items using a stream header's instance and `entries_added`.
  pub(in crate::storage) async fn stream_groups_info(
    &self,
    k: &[u8],
    instance: u128,
    entries_added: u64,
  ) -> Result<Reply> {
    let head = StreamMeta {
      expiry: 0,
      instance,
      len: 0,
      last_id: StreamId::default(),
      first_id: StreamId::default(),
      max_deleted_id: StreamId::default(),
      entries_added,
    };
    self.xinfo_groups_reply(k, &head).await
  }

  pub(super) async fn xinfo_groups(&self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 2 {
      return Err(SYNTAX);
    }
    let raw_key = args[1].as_bytes();
    access.check(raw_key, false)?;
    let k = key(self.head, raw_key);
    let head = self.sg_load_stream(&k).await?.ok_or(NO_SUCH_KEY)?;
    self.xinfo_groups_reply(&k, &head).await
  }

  pub(super) async fn xinfo_consumers(
    &self,
    access: &Access,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    if args.len() != 3 {
      return Err(SYNTAX);
    }
    let raw_key = args[1].as_bytes();
    let group_name = args[2].as_bytes();
    access.check(raw_key, false)?;
    let k = key(self.head, raw_key);
    let head = self.sg_load_stream(&k).await?.ok_or(NO_GROUP)?;
    let group = self
      .sg_load_group(&k, head.instance, group_name)
      .await?
      .ok_or(NO_GROUP)?;
    let consumers = self
      .sg_scan_consumers(&k, head.instance, group.group_id)
      .await?;
    let mut out = Vec::with_capacity(consumers.len());
    for (name, meta) in consumers {
      let idle = to_i64(self.now.saturating_sub(meta.seen_time))?;
      let inactive = if meta.active_time == 0 {
        -1
      } else {
        to_i64(self.now.saturating_sub(meta.active_time))?
      };
      out.push(Reply::Map(vec![
        (Reply::Bulk(b"name".to_vec()), Reply::Bulk(name)),
        (
          Reply::Bulk(b"pending".to_vec()),
          Reply::Integer(to_i64(meta.pel_len)?),
        ),
        (Reply::Bulk(b"idle".to_vec()), Reply::Integer(idle)),
        (Reply::Bulk(b"inactive".to_vec()), Reply::Integer(inactive)),
      ]));
    }
    Ok(Reply::Array(out))
  }

  async fn xpending_summary(&self, k: &[u8], instance: u128, group: &GroupMeta) -> Result<Reply> {
    if group.pel_len == 0 {
      return Ok(Reply::Array(vec![
        Reply::Integer(0),
        Reply::Null,
        Reply::Null,
        Reply::Array(Vec::new()),
      ]));
    }
    let pel_base = pel_prefix(k, instance, group.group_id);
    let min_id = match self.sg_peek_pel_edge(&pel_base, false).await? {
      Some(id) => Reply::Bulk(format_id(id)),
      None => Reply::Null,
    };
    let max_id = match self.sg_peek_pel_edge(&pel_base, true).await? {
      Some(id) => Reply::Bulk(format_id(id)),
      None => Reply::Null,
    };
    let consumers = self.sg_scan_consumers(k, instance, group.group_id).await?;
    let mut rows = Vec::new();
    for (name, meta) in consumers {
      if meta.pel_len > 0 {
        rows.push(Reply::Array(vec![
          Reply::Bulk(name),
          Reply::Bulk(format_u64(meta.pel_len)),
        ]));
      }
    }
    Ok(Reply::Array(vec![
      Reply::Integer(to_i64(group.pel_len)?),
      min_id,
      max_id,
      Reply::Array(rows),
    ]))
  }

  fn format_pel_row(&self, id: StreamId, pel: &PelEntry) -> Result<Reply> {
    let idle = to_i64(self.now.saturating_sub(pel.delivery_time))?;
    let count = to_i64(pel.delivery_count)?;
    Ok(Reply::Array(vec![
      Reply::Bulk(format_id(id)),
      Reply::Bulk(pel.consumer.clone()),
      Reply::Integer(idle),
      Reply::Integer(count),
    ]))
  }

  async fn xpending_range_all(&self, pel_base: &[u8], range: &PendingRange<'_>) -> Result<Reply> {
    let mut cursor = pel_subkey(pel_base, range.start);
    let end = match next_id(range.end) {
      Some(after_end) => pel_subkey(pel_base, after_end),
      None => prefix_end(pel_base),
    };
    let mut out = Vec::with_capacity(range.count.min(64));
    let mut batch = KvBatch::new();
    loop {
      if !end.is_empty() && cursor >= end {
        break;
      }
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
        let id = decode_subkey_id(pel_base, raw_key)?;
        let pel = PelEntry::decode(val)?;
        if self.now.saturating_sub(pel.delivery_time) >= range.min_idle {
          out.push(self.format_pel_row(id, &pel)?);
          if out.len() >= range.count {
            return Ok(Reply::Array(out));
          }
        }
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
    Ok(Reply::Array(out))
  }

  async fn xpending_range_consumer(
    &self,
    cpel_base: &[u8],
    pel_base: &[u8],
    range: &PendingRange<'_>,
  ) -> Result<Reply> {
    let mut cursor = cpel_subkey(cpel_base, range.start);
    let end = match next_id(range.end) {
      Some(after_end) => cpel_subkey(cpel_base, after_end),
      None => prefix_end(cpel_base),
    };
    let mut out = Vec::with_capacity(range.count.min(64));
    let mut batch = KvBatch::new();
    let mut ids = Vec::new();
    let mut pel_keys = Vec::new();
    loop {
      if !end.is_empty() && cursor >= end {
        break;
      }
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
      ids.clear();
      pel_keys.clear();
      let mut last_key = None;
      for (raw_key, _) in batch.iter() {
        let id = decode_subkey_id(cpel_base, raw_key)?;
        ids.push(id);
        pel_keys.push(pel_subkey(pel_base, id));
        last_key = Some(raw_key.to_vec());
      }
      let refs: Vec<&[u8]> = pel_keys.iter().map(Vec::as_slice).collect();
      let vals = self.txn.batch_get(&refs, None).await?;
      for (id, raw_opt) in ids.iter().copied().zip(vals) {
        let Some(raw) = raw_opt else {
          continue;
        };
        let pel = PelEntry::decode(&raw)?;
        if self.now.saturating_sub(pel.delivery_time) >= range.min_idle {
          out.push(self.format_pel_row(id, &pel)?);
          if out.len() >= range.count {
            return Ok(Reply::Array(out));
          }
        }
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
    Ok(Reply::Array(out))
  }

  pub(super) async fn xpending(&self, args: &[CmdArg<'_>]) -> Result<Reply> {
    let parsed = parse_xpending(args)?;
    let k = key(self.head, args[0].as_bytes());
    let head = self.sg_load_stream(&k).await?.ok_or(NO_GROUP)?;
    let group = self
      .sg_load_group(&k, head.instance, parsed.group)
      .await?
      .ok_or(NO_GROUP)?;
    match parsed.form {
      XpendingForm::Summary => self.xpending_summary(&k, head.instance, &group).await,
      XpendingForm::Empty => Ok(Reply::Array(Vec::new())),
      XpendingForm::Range(range) => {
        let pel_base = pel_prefix(&k, head.instance, group.group_id);
        match range.consumer {
          None => self.xpending_range_all(&pel_base, &range).await,
          Some(consumer) => {
            let subkey = consumer_subkey(&k, head.instance, group.group_id, consumer);
            if self.txn.get(&subkey, None).await?.is_none() {
              return Ok(Reply::Array(Vec::new()));
            }
            let cpel_base = cpel_prefix(&k, head.instance, group.group_id, consumer)?;
            self
              .xpending_range_consumer(&cpel_base, &pel_base, &range)
              .await
          }
        }
      }
    }
  }
}
