//! Valkey 9.2 stream storage (`XADD`, `XLEN`, `XRANGE`, `XREVRANGE`, `XDEL`, `XDELEX`, `XTRIM`, `XSETID`, `XINFO STREAM`).
//!
//! Layout per live stream instance:
//! - Main key: 80-byte `StreamHead` under `TAG_STREAM` (persists even when empty so IDs never regress).
//! - Entry subkeys: `[main_key, b'X', instance_le16, ms_be8, seq_be8]` -> encoded field/value list.

mod codec;
mod parse;

use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use anydb_valkey_repl::{StreamId, StreamRecord, decode_stream_listpack};
pub(super) use codec::{
  INVALID_ID, STREAM_SUBKEY_TAG, StreamHead, TAG_STREAM, ZERO_ID, decode_entry_reply,
  decode_id_wire, decode_subkey_id, entry_subkey, format_id, next_id, parse_exact_id,
  parse_range_bound,
};
use codec::{MAX_ID, encode_entry_flat, encode_entry_pairs, resolve_add_id};
use ihash::{HashSet, HashSetExt};
pub(super) use parse::StreamCmd;
use parse::{
  DelPolicy, RangeArgs, TrimOpts, TrimStrategy, parse_range, parse_xadd, parse_xdel, parse_xdelex,
  parse_xinfo_stream, parse_xsetid, parse_xtrim,
};

use super::{
  Batch, Failure, OK, Result, SYNTAX, WRONGTYPE, count_reply, expire_index::IndexTarget,
  instance_subkey_prefix, key, pack_tag, prefix_end, split, stream_group::AckDelPolicy,
};
use crate::Access;

const SCAN_PAGE_SIZE: usize = 256;
const NO_SUCH_KEY: Failure = Failure::Command("ERR no such key");
const SETID_SMALLER_TOP: Failure =
  Failure::Command("ERR The ID specified in XSETID is smaller than the target stream top item");
const SETID_SMALLER_LEN: Failure = Failure::Command(
  "ERR The entries_added specified in XSETID is smaller than the target stream length",
);
const SETID_SMALLER_MAX_DEL: Failure =
  Failure::Command("ERR The ID specified in XSETID is smaller than provided max-deleted-entry-id");

/// Writes one snapshot stream record using the shared ordered entry subkey layout.
pub(super) async fn put_stream_snapshot<K: KvStore>(
  batch: &mut Batch<'_, K>,
  k: Vec<u8>,
  record: &StreamRecord,
  expiry: u64,
) -> Result<bool> {
  if expiry > i64::MAX as u64 {
    return Err(Failure::Storage);
  }
  let instance = batch.next_instance_id()?;
  let base = instance_subkey_prefix(&k, STREAM_SUBKEY_TAG, instance);
  let mut count = 0_u64;
  let mut first_live: Option<StreamId> = None;
  let mut max_live = ZERO_ID;
  for lp in &record.listpack_li {
    let entries = decode_stream_listpack(&lp.id, &lp.body).map_err(|_| Failure::Storage)?;
    for entry in entries {
      let encoded = encode_entry_flat(&entry.field_li)?;
      batch.put(entry_subkey(&base, entry.id), encoded)?;
      if first_live.is_none_or(|prev| entry.id < prev) {
        first_live = Some(entry.id);
      }
      if entry.id > max_live {
        max_live = entry.id;
      }
      count = count.checked_add(1).ok_or(Failure::Storage)?;
    }
  }
  if count != record.length {
    return Err(Failure::Storage);
  }
  batch.put_stream_snapshot_groups(&k, instance, &record.group_li)?;
  let head = StreamHead {
    expiry,
    instance,
    len: count,
    last_id: record.last_id.max(max_live),
    first_id: first_live.unwrap_or(ZERO_ID),
    max_deleted_id: record.max_deleted_id,
    entries_added: record.entries_added.max(count),
  };
  batch.put_expire_index(
    &k,
    expiry,
    IndexTarget::Collection {
      tag: TAG_STREAM,
      instance,
    },
  )?;
  batch.put_stream_head(k, &head)?;
  Ok(true)
}

impl<'a, K: KvStore> Batch<'a, K> {
  pub(super) async fn stream_cmd(
    &mut self,
    cmd: StreamCmd,
    access: &Access,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    if matches!(cmd, StreamCmd::XinfoStream) {
      return self.xinfo_stream(access, args).await;
    }
    let first = args.first().ok_or(SYNTAX)?;
    let k = key(self.head, first.as_bytes());
    match cmd {
      StreamCmd::Xadd => self.xadd(k, args).await,
      StreamCmd::Xdel => self.xdel(k, args).await,
      StreamCmd::Xdelex => self.xdelex(k, args).await,
      StreamCmd::Xlen => self.xlen(&k, args).await,
      StreamCmd::Xrange => self.xrange(&k, args, false).await,
      StreamCmd::XrevRange => self.xrange(&k, args, true).await,
      StreamCmd::XsetId => self.xsetid(k, args).await,
      StreamCmd::Xtrim => self.xtrim(k, args).await,
      StreamCmd::XinfoStream => Err(SYNTAX),
    }
  }

  async fn load_stream_head(&self, k: &[u8]) -> Result<Option<StreamHead>> {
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
    StreamHead::decode(expiry, body).map(Some)
  }

  fn put_stream_head(&mut self, k: Vec<u8>, head: &StreamHead) -> Result<()> {
    let body = head.encode();
    self.put(k, pack_tag(TAG_STREAM, &body, head.expiry))
  }

  async fn peek_edge(&self, base: &[u8], reverse: bool) -> Result<Option<(StreamId, Vec<u8>)>> {
    let end = prefix_end(base);
    let range = if reverse {
      KeyRange::reverse(base.to_vec(), end, 1)
    } else {
      KeyRange::forward(base.to_vec(), end, 1)
    };
    let mut batch = KvBatch::new();
    self.txn.scan_into(&range, &mut batch, None).await?;
    let Some((raw_key, val)) = batch.iter().next() else {
      return Ok(None);
    };
    Ok(Some((decode_subkey_id(base, raw_key)?, val.to_vec())))
  }

  async fn refresh_first_id(&self, base: &[u8], head: &mut StreamHead) -> Result<()> {
    if head.len == 0 {
      head.first_id = ZERO_ID;
      return Ok(());
    }
    let Some((first_id, _)) = self.peek_edge(base, false).await? else {
      return Err(Failure::Storage);
    };
    head.first_id = first_id;
    Ok(())
  }

  async fn scan_entries(
    &self,
    base: &[u8],
    range: &RangeArgs,
    reverse: bool,
  ) -> Result<Vec<Reply>> {
    if range.count == Some(0) {
      return Ok(Vec::new());
    }
    let mut lo = entry_subkey(base, range.start);
    let mut hi = match next_id(range.end) {
      Some(after_end) => entry_subkey(base, after_end),
      None => prefix_end(base),
    };
    let mut out = Vec::new();
    let mut batch = KvBatch::new();
    loop {
      if !hi.is_empty() && lo >= hi {
        break;
      }
      let take = match range.count {
        Some(limit) => limit.saturating_sub(out.len()).min(SCAN_PAGE_SIZE),
        None => SCAN_PAGE_SIZE,
      };
      if take == 0 {
        break;
      }
      let key_range = if reverse {
        KeyRange::reverse(lo.clone(), hi.clone(), take)
      } else {
        KeyRange::forward(lo.clone(), hi.clone(), take)
      };
      let status = self.txn.scan_into(&key_range, &mut batch, None).await?;
      if batch.is_empty() {
        break;
      }
      let mut last_key = None;
      for (raw_key, val) in batch.iter() {
        let id = decode_subkey_id(base, raw_key)?;
        out.push(decode_entry_reply(id, val)?);
        last_key = Some(raw_key);
      }
      if range.count.is_some_and(|limit| out.len() >= limit) {
        break;
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          let last = last_key.ok_or(Failure::Storage)?;
          if reverse {
            if last == lo.as_slice() {
              break;
            }
            hi.clear();
            hi.extend_from_slice(last);
          } else {
            let mut next = last.to_vec();
            next.push(0);
            if !hi.is_empty() && next >= hi {
              break;
            }
            lo = next;
          }
        }
      }
    }
    Ok(out)
  }

  async fn trim_stream(
    &mut self,
    base: &[u8],
    head: &mut StreamHead,
    trim: &TrimOpts,
  ) -> Result<u64> {
    if head.len == 0 {
      return Ok(0);
    }
    let (end, mut remaining) = match trim.strategy {
      TrimStrategy::MaxLen(max) => {
        if head.len <= max {
          return Ok(0);
        }
        let excess = head.len - max;
        let capped = if trim.approx && trim.limit > 0 {
          excess.min(trim.limit)
        } else {
          excess
        };
        (prefix_end(base), Some(capped))
      }
      TrimStrategy::MinId(min_id) => {
        let cap = if trim.approx && trim.limit > 0 {
          Some(trim.limit)
        } else {
          None
        };
        (entry_subkey(base, min_id), cap)
      }
    };
    if !end.is_empty() && end.as_slice() <= base {
      return Ok(0);
    }
    let mut cursor = base.to_vec();
    let mut deleted = 0_u64;
    let mut max_removed = ZERO_ID;
    let mut batch = KvBatch::new();
    let mut pending = Vec::new();
    loop {
      let take = match remaining {
        Some(0) => break,
        Some(left) => usize::try_from(left)
          .unwrap_or(SCAN_PAGE_SIZE)
          .min(SCAN_PAGE_SIZE),
        None => SCAN_PAGE_SIZE,
      };
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), end.clone(), take),
          &mut batch,
          None,
        )
        .await?;
      if batch.is_empty() {
        break;
      }
      pending.clear();
      for (raw_key, _) in batch.iter() {
        let id = decode_subkey_id(base, raw_key)?;
        if id > max_removed {
          max_removed = id;
        }
        pending.push(raw_key.to_vec());
      }
      let last_key = pending.last().cloned();
      for raw_key in pending.drain(..) {
        self.delete(raw_key)?;
        deleted = deleted.checked_add(1).ok_or(Failure::Storage)?;
        if let Some(left) = remaining.as_mut() {
          *left = left.saturating_sub(1);
        }
      }
      if remaining == Some(0) {
        break;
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
    if deleted > 0 {
      head.len = head.len.checked_sub(deleted).ok_or(Failure::Storage)?;
      if max_removed > head.max_deleted_id {
        head.max_deleted_id = max_removed;
      }
      self.refresh_first_id(base, head).await?;
    }
    Ok(deleted)
  }

  async fn delete_ids(
    &mut self,
    base: &[u8],
    head: &mut StreamHead,
    ids: &[StreamId],
  ) -> Result<Vec<i64>> {
    let mut seen = HashSet::with_capacity(ids.len());
    let mut results = Vec::with_capacity(ids.len());
    let mut touched_first = false;
    let mut deleted = 0_u64;
    for &id in ids {
      if !seen.insert(id) {
        results.push(-1);
        continue;
      }
      let subkey = entry_subkey(base, id);
      if self.txn.get(&subkey, None).await?.is_some() {
        self.delete(subkey)?;
        head.len = head.len.checked_sub(1).ok_or(Failure::Storage)?;
        if id > head.max_deleted_id {
          head.max_deleted_id = id;
        }
        if id == head.first_id {
          touched_first = true;
        }
        deleted = deleted.checked_add(1).ok_or(Failure::Storage)?;
        results.push(1);
      } else {
        results.push(-1);
      }
    }
    if deleted > 0 && touched_first {
      self.refresh_first_id(base, head).await?;
    }
    Ok(results)
  }

  async fn xadd(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let parsed = parse_xadd(args)?;
    let existing = self.load_stream_head(&k).await?;
    let mut head = match existing {
      Some(head) => head,
      None if parsed.nomkstream => return Ok(Reply::NullBulk),
      None => StreamHead::new(0, self.next_instance_id()?),
    };
    let new_id = resolve_add_id(parsed.id, head.last_id, self.now)?;
    let base = instance_subkey_prefix(&k, STREAM_SUBKEY_TAG, head.instance);
    let encoded = encode_entry_pairs(parsed.pairs)?;
    self.put(entry_subkey(&base, new_id), encoded)?;
    if head.len == 0 {
      head.first_id = new_id;
    }
    head.last_id = new_id;
    head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
    head.entries_added = head.entries_added.checked_add(1).ok_or(Failure::Storage)?;
    if let Some(trim) = parsed.trim.as_ref() {
      self.trim_stream(&base, &mut head, trim).await?;
    }
    // Always persist even when trimmed to empty so IDs never regress.
    self.put_stream_head(k, &head)?;
    Ok(Reply::Bulk(format_id(new_id)))
  }

  async fn xdel(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let ids = parse_xdel(args)?;
    let Some(mut head) = self.load_stream_head(&k).await? else {
      return Ok(Reply::Integer(0));
    };
    let base = instance_subkey_prefix(&k, STREAM_SUBKEY_TAG, head.instance);
    let results = self.delete_ids(&base, &mut head, &ids).await?;
    let deleted = results.iter().filter(|&&code| code == 1).count();
    if deleted > 0 {
      self.put_stream_head(k, &head)?;
    }
    count_reply(deleted)
  }

  async fn xdelex(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let parsed = parse_xdelex(args)?;
    let policy = match parsed.policy {
      DelPolicy::KeepRef => AckDelPolicy::KeepRef,
      DelPolicy::DelRef => AckDelPolicy::DelRef,
      DelPolicy::Acked => AckDelPolicy::Acked,
    };
    let results = self.xdelex_with_groups(k, policy, &parsed.ids).await?;
    Ok(Reply::Array(
      results.into_iter().map(Reply::Integer).collect(),
    ))
  }

  async fn xlen(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 1 {
      return Err(SYNTAX);
    }
    let len = self.load_stream_head(k).await?.map_or(0, |head| head.len);
    count_reply(usize::try_from(len).map_err(|_| Failure::Storage)?)
  }

  async fn xrange(&self, k: &[u8], args: &[CmdArg<'_>], reverse: bool) -> Result<Reply> {
    let Some(range) = parse_range(args, reverse)? else {
      return Ok(Reply::Array(Vec::new()));
    };
    let Some(head) = self.load_stream_head(k).await? else {
      return Ok(Reply::Array(Vec::new()));
    };
    if head.len == 0 {
      return Ok(Reply::Array(Vec::new()));
    }
    let base = instance_subkey_prefix(k, STREAM_SUBKEY_TAG, head.instance);
    Ok(Reply::Array(
      self.scan_entries(&base, &range, reverse).await?,
    ))
  }

  async fn xsetid(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let parsed = parse_xsetid(args)?;
    let Some(mut head) = self.load_stream_head(&k).await? else {
      return Err(NO_SUCH_KEY);
    };
    if parsed.last_id < head.last_id {
      return Err(SETID_SMALLER_TOP);
    }
    if let Some(entries_added) = parsed.entries_added {
      if entries_added < head.len {
        return Err(SETID_SMALLER_LEN);
      }
      head.entries_added = entries_added;
    }
    if let Some(max_deleted_id) = parsed.max_deleted_id {
      if max_deleted_id > parsed.last_id {
        return Err(SETID_SMALLER_MAX_DEL);
      }
      if max_deleted_id > head.max_deleted_id {
        head.max_deleted_id = max_deleted_id;
      }
    }
    head.last_id = parsed.last_id;
    self.put_stream_head(k, &head)?;
    Ok(Reply::status(OK))
  }

  async fn xtrim(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let trim = parse_xtrim(args)?;
    let Some(mut head) = self.load_stream_head(&k).await? else {
      return Ok(Reply::Integer(0));
    };
    let base = instance_subkey_prefix(&k, STREAM_SUBKEY_TAG, head.instance);
    let deleted = self.trim_stream(&base, &mut head, &trim).await?;
    if deleted > 0 {
      self.put_stream_head(k, &head)?;
    }
    count_reply(usize::try_from(deleted).map_err(|_| Failure::Storage)?)
  }

  async fn xinfo_stream(&self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let opts = parse_xinfo_stream(args)?;
    access.check(opts.key, false)?;
    let k = key(self.head, opts.key);
    let Some(head) = self.load_stream_head(&k).await? else {
      return Err(NO_SUCH_KEY);
    };
    let base = instance_subkey_prefix(&k, STREAM_SUBKEY_TAG, head.instance);
    let len_i64 = i64::try_from(head.len).map_err(|_| Failure::Storage)?;
    let added_i64 = i64::try_from(head.entries_added).map_err(|_| Failure::Storage)?;
    let nodes_i64 = if head.len == 0 { 1 } else { len_i64 };
    let mut pairs = vec![
      (Reply::Bulk(b"length".to_vec()), Reply::Integer(len_i64)),
      (
        Reply::Bulk(b"radix-tree-keys".to_vec()),
        Reply::Integer(len_i64),
      ),
      (
        Reply::Bulk(b"radix-tree-nodes".to_vec()),
        Reply::Integer(nodes_i64),
      ),
      (
        Reply::Bulk(b"last-generated-id".to_vec()),
        Reply::Bulk(format_id(head.last_id)),
      ),
      (
        Reply::Bulk(b"max-deleted-entry-id".to_vec()),
        Reply::Bulk(format_id(head.max_deleted_id)),
      ),
      (
        Reply::Bulk(b"entries-added".to_vec()),
        Reply::Integer(added_i64),
      ),
      (
        Reply::Bulk(b"recorded-first-entry-id".to_vec()),
        Reply::Bulk(format_id(head.first_id)),
      ),
    ];
    if opts.full {
      let range = RangeArgs {
        start: ZERO_ID,
        end: MAX_ID,
        count: (opts.count > 0).then_some(opts.count),
      };
      let entries = if head.len == 0 {
        Vec::new()
      } else {
        self.scan_entries(&base, &range, false).await?
      };
      let groups = self
        .stream_groups_info(&k, head.instance, head.entries_added)
        .await?;
      pairs.push((Reply::Bulk(b"entries".to_vec()), Reply::Array(entries)));
      pairs.push((Reply::Bulk(b"groups".to_vec()), groups));
    } else {
      let group_cnt = self.stream_groups_count(&k, head.instance).await?;
      pairs.push((Reply::Bulk(b"groups".to_vec()), count_reply(group_cnt)?));
      let first_entry = match self.peek_edge(&base, false).await? {
        Some((id, val)) => decode_entry_reply(id, &val)?,
        None => Reply::Null,
      };
      let last_entry = match self.peek_edge(&base, true).await? {
        Some((id, val)) => decode_entry_reply(id, &val)?,
        None => Reply::Null,
      };
      pairs.push((Reply::Bulk(b"first-entry".to_vec()), first_entry));
      pairs.push((Reply::Bulk(b"last-entry".to_vec()), last_entry));
    }
    Ok(Reply::Map(pairs))
  }
}
