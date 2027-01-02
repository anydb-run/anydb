//! Path hash (`PH*`) commands using instance-scoped, order-preserving subkeys.

mod codec;

use std::collections::BTreeSet;

use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use byte_wild::glob_match;
use codec::{
  PrefixValues, SetCond, common_prefix_len, decode_path_and_field, encode_path_cursor,
  exact_path_bounds, field_subkey, parse_path_groups, parse_pathcount_prefix, parse_pathdel,
  parse_pathscan, parse_phscan, parse_phset, parse_prefixes, path_prefix, subpath_bounds,
};
use itoa::Buffer;

use super::{
  Batch, Failure, InstanceHead, OK, Result, SYNTAX, count_reply, expire_index::IndexTarget,
  instance_subkey_prefix, key, prefix_end,
};

/// Main-key type tag separating path hashes from flat hashes and other types.
pub(super) const TAG_PATHHASH: u8 = 5;
/// Subkey domain tag isolating path hash entries from ordinary hash fields (`b'H'`).
pub(super) const PATHHASH_SUBKEY_TAG: u8 = b'P';

const DEFAULT_SCAN_COUNT: usize = 10;
const SCAN_PAGE_SIZE: usize = 256;
const MAX_SCAN_WORK: usize = 10_000;

/// Dispatched command variants for the 12 Valkey 9.2 path hash commands.
#[derive(Clone, Copy)]
pub(super) enum PathHashCmd {
  Phset,
  Phget,
  Phdel,
  Phmset,
  Phmget,
  Phgetall,
  Phscan,
  Phpathcount,
  Phpathdel,
  Phpathexists,
  Phpathscan,
  Phprefixes,
}

impl<'a, K: KvStore> Batch<'a, K> {
  pub(super) async fn pathhash(&mut self, cmd: PathHashCmd, args: &[CmdArg<'_>]) -> Result<Reply> {
    let first = args.first().ok_or(SYNTAX)?;
    let k = key(self.head, first.as_bytes());
    match cmd {
      PathHashCmd::Phset => self.phset(k, args).await,
      PathHashCmd::Phget => self.phget(&k, args).await,
      PathHashCmd::Phdel => self.phdel(k, args).await,
      PathHashCmd::Phmset => self.phmset(k, args).await,
      PathHashCmd::Phmget => self.phmget(&k, args).await,
      PathHashCmd::Phgetall => self.phgetall(&k, args).await,
      PathHashCmd::Phscan => self.phscan(&k, args).await,
      PathHashCmd::Phpathcount => self.phpathcount(&k, args).await,
      PathHashCmd::Phpathdel => self.phpathdel(k, args).await,
      PathHashCmd::Phpathexists => self.phpathexists(&k, args).await,
      PathHashCmd::Phpathscan => self.phpathscan(&k, args).await,
      PathHashCmd::Phprefixes => self.phprefixes(&k, args).await,
    }
  }

  async fn path_has_any(&self, base: &[u8], path: &[u8]) -> Result<bool> {
    let (start, end) = exact_path_bounds(base, path);
    let mut batch = KvBatch::new();
    let _ = self
      .txn
      .scan_into(&KeyRange::forward(start, end, 1), &mut batch, None)
      .await?;
    Ok(!batch.is_empty())
  }

  async fn next_path_in_range(
    &self,
    base: &[u8],
    cursor: &[u8],
    end: &[u8],
  ) -> Result<Option<Vec<u8>>> {
    if !end.is_empty() && cursor >= end {
      return Ok(None);
    }
    let mut batch = KvBatch::new();
    let _ = self
      .txn
      .scan_into(
        &KeyRange::forward(cursor.to_vec(), end.to_vec(), 1),
        &mut batch,
        None,
      )
      .await?;
    let Some((raw_key, _)) = batch.iter().next() else {
      return Ok(None);
    };
    let suffix = raw_key.strip_prefix(base).ok_or(Failure::Storage)?;
    let (path, _) = decode_path_and_field(suffix)?;
    Ok(Some(path))
  }

  async fn load_path_map(&self, base: &[u8], path: &[u8]) -> Result<Vec<(Reply, Reply)>> {
    let (prefix, end) = exact_path_bounds(base, path);
    let mut cursor = prefix.clone();
    let mut pairs = Vec::new();
    let mut batch = KvBatch::new();
    loop {
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), end.clone(), SCAN_PAGE_SIZE),
          &mut batch,
          None,
        )
        .await?;
      for (raw_key, val) in batch.iter() {
        let field = raw_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Failure::Storage)?;
        pairs.push((Reply::Bulk(field.to_vec()), Reply::Bulk(val.to_vec())));
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          let last = batch
            .iter()
            .last()
            .map(|(k, _)| k)
            .ok_or(Failure::Storage)?;
          let mut next = last.to_vec();
          next.push(0);
          if !end.is_empty() && next >= end {
            break;
          }
          cursor = next;
        }
      }
    }
    Ok(pairs)
  }

  async fn load_path_fields(
    &self,
    base: &[u8],
    path: &[u8],
    fields: &[CmdArg<'_>],
  ) -> Result<Vec<Reply>> {
    let mut out = Vec::with_capacity(fields.len());
    for field in fields {
      let subkey = field_subkey(base, path, field.as_bytes());
      let reply = self
        .txn
        .get(&subkey, None)
        .await?
        .map_or(Reply::NullBulk, Reply::Bulk);
      out.push(reply);
    }
    Ok(out)
  }

  async fn delete_range_count_paths(
    &mut self,
    base: &[u8],
    start: Vec<u8>,
    end: Vec<u8>,
  ) -> Result<(u64, u64)> {
    let mut cursor = start;
    let mut deleted_fields = 0_u64;
    let mut deleted_paths = 0_u64;
    let mut prev_path: Option<Vec<u8>> = None;
    let mut batch = KvBatch::new();
    let mut pending = Vec::new();
    loop {
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), end.clone(), SCAN_PAGE_SIZE),
          &mut batch,
          None,
        )
        .await?;
      pending.clear();
      for (raw_key, _) in batch.iter() {
        let suffix = raw_key.strip_prefix(base).ok_or(Failure::Storage)?;
        let (path, _) = decode_path_and_field(suffix)?;
        if prev_path.as_deref() != Some(path.as_slice()) {
          deleted_paths = deleted_paths.checked_add(1).ok_or(Failure::Storage)?;
          prev_path = Some(path);
        }
        pending.push(raw_key.to_vec());
        deleted_fields = deleted_fields.checked_add(1).ok_or(Failure::Storage)?;
      }
      let last_key = pending.last().cloned();
      for raw_key in pending.drain(..) {
        self.delete(raw_key)?;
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
    Ok((deleted_paths, deleted_fields))
  }

  fn sync_pathhash_head(
    &mut self,
    k: Vec<u8>,
    head: &mut InstanceHead,
    deleted_paths: u64,
  ) -> Result<()> {
    head.len = head
      .len
      .checked_sub(deleted_paths)
      .ok_or(Failure::Storage)?;
    if head.len == 0 {
      self.delete(k)
    } else {
      self.put_instance_head(k, TAG_PATHHASH, head)
    }
  }

  async fn phset(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let parsed = parse_phset(args)?;
    let existing = self.load_instance_head(&k, TAG_PATHHASH).await?;
    if parsed.cond != SetCond::None {
      let Some(head) = existing else {
        if parsed.cond == SetCond::Fxx {
          return Ok(Reply::Null);
        }
        return self.write_new_phset(k, parsed.path, parsed.pairs);
      };
      let base = instance_subkey_prefix(&k, PATHHASH_SUBKEY_TAG, head.instance);
      for [field, _] in parsed.pairs.as_chunks::<2>().0 {
        let present = self
          .txn
          .get(&field_subkey(&base, parsed.path, field.as_bytes()), None)
          .await?
          .is_some();
        let blocked =
          (parsed.cond == SetCond::Fnx && present) || (parsed.cond == SetCond::Fxx && !present);
        if blocked {
          return Ok(Reply::Null);
        }
      }
    }
    let Some(mut head) = existing else {
      return self.write_new_phset(k, parsed.path, parsed.pairs);
    };
    let base = instance_subkey_prefix(&k, PATHHASH_SUBKEY_TAG, head.instance);
    if !self.path_has_any(&base, parsed.path).await? {
      head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
    }
    for [field, value] in parsed.pairs.as_chunks::<2>().0 {
      self.put(
        field_subkey(&base, parsed.path, field.as_bytes()),
        value.as_bytes().to_vec(),
      )?;
    }
    self.put_instance_head(k, TAG_PATHHASH, &head)?;
    Ok(Reply::status(OK))
  }

  fn write_new_phset(&mut self, k: Vec<u8>, path: &[u8], pairs: &[CmdArg<'_>]) -> Result<Reply> {
    let head = InstanceHead {
      expiry: 0,
      instance: self.next_instance_id()?,
      len: 1,
      has_field_ttl: false,
    };
    let base = instance_subkey_prefix(&k, PATHHASH_SUBKEY_TAG, head.instance);
    for [field, value] in pairs.as_chunks::<2>().0 {
      self.put(
        field_subkey(&base, path, field.as_bytes()),
        value.as_bytes().to_vec(),
      )?;
    }
    self.put_instance_head(k, TAG_PATHHASH, &head)?;
    Ok(Reply::status(OK))
  }

  async fn phmset(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let (groups, _) = parse_path_groups(args, 2)?;
    let existing = self.load_instance_head(&k, TAG_PATHHASH).await?;
    let created = existing.is_none();
    let mut head = match existing {
      Some(head) => head,
      None => InstanceHead {
        expiry: 0,
        instance: self.next_instance_id()?,
        len: 0,
        has_field_ttl: false,
      },
    };
    let base = instance_subkey_prefix(&k, PATHHASH_SUBKEY_TAG, head.instance);
    // Track seen paths locally so duplicate path groups never double-count `head.len`.
    let mut seen_paths = BTreeSet::new();
    for group in groups {
      if seen_paths.insert(group.path) && (created || !self.path_has_any(&base, group.path).await?)
      {
        head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
      }
      for [field, value] in group.items.as_chunks::<2>().0 {
        self.put(
          field_subkey(&base, group.path, field.as_bytes()),
          value.as_bytes().to_vec(),
        )?;
      }
    }
    self.put_instance_head(k, TAG_PATHHASH, &head)?;
    Ok(Reply::status(OK))
  }

  async fn phget(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 3 {
      return Err(SYNTAX);
    }
    let path = args[1].as_bytes();
    let fields = &args[2..];
    let Some(head) = self.load_instance_head(k, TAG_PATHHASH).await? else {
      return Ok(Reply::Array(vec![Reply::NullBulk; fields.len()]));
    };
    let base = instance_subkey_prefix(k, PATHHASH_SUBKEY_TAG, head.instance);
    Ok(Reply::Array(
      self.load_path_fields(&base, path, fields).await?,
    ))
  }

  async fn phmget(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let (groups, total_fields) = parse_path_groups(args, 1)?;
    let Some(head) = self.load_instance_head(k, TAG_PATHHASH).await? else {
      return Ok(Reply::Array(vec![Reply::NullBulk; total_fields]));
    };
    let base = instance_subkey_prefix(k, PATHHASH_SUBKEY_TAG, head.instance);
    let mut out = Vec::with_capacity(total_fields);
    for group in groups {
      out.extend(
        self
          .load_path_fields(&base, group.path, group.items)
          .await?,
      );
    }
    Ok(Reply::Array(out))
  }

  async fn phgetall(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 2 {
      return Err(SYNTAX);
    }
    let path = args[1].as_bytes();
    let Some(head) = self.load_instance_head(k, TAG_PATHHASH).await? else {
      return Ok(Reply::Map(Vec::new()));
    };
    let base = instance_subkey_prefix(k, PATHHASH_SUBKEY_TAG, head.instance);
    Ok(Reply::Map(self.load_path_map(&base, path).await?))
  }

  async fn phdel(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 2 {
      return Err(SYNTAX);
    }
    let path = args[1].as_bytes();
    let Some(mut head) = self.load_instance_head(&k, TAG_PATHHASH).await? else {
      return Ok(Reply::Integer(0));
    };
    let base = instance_subkey_prefix(&k, PATHHASH_SUBKEY_TAG, head.instance);
    if args.len() == 2 {
      let (start, end) = exact_path_bounds(&base, path);
      let (deleted_paths, deleted_fields) =
        self.delete_range_count_paths(&base, start, end).await?;
      if deleted_paths > 0 {
        self.sync_pathhash_head(k, &mut head, deleted_paths)?;
      }
      return count_reply(usize::try_from(deleted_fields).map_err(|_| Failure::Storage)?);
    }
    let mut removed = 0_u64;
    let mut deleted_fields = BTreeSet::new();
    for arg in &args[2..] {
      let field = arg.as_bytes();
      if !deleted_fields.insert(field) {
        continue;
      }
      let subkey = field_subkey(&base, path, field);
      if self.txn.get(&subkey, None).await?.is_some() {
        self.delete(subkey)?;
        removed = removed.checked_add(1).ok_or(Failure::Storage)?;
      }
    }
    if removed == 0 {
      return Ok(Reply::Integer(0));
    }
    if !self.path_has_any(&base, path).await? {
      self.sync_pathhash_head(k, &mut head, 1)?;
    }
    count_reply(usize::try_from(removed).map_err(|_| Failure::Storage)?)
  }

  async fn phpathdel(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let (path, with_subpaths) = parse_pathdel(args)?;
    let Some(mut head) = self.load_instance_head(&k, TAG_PATHHASH).await? else {
      return Ok(Reply::Integer(0));
    };
    let base = instance_subkey_prefix(&k, PATHHASH_SUBKEY_TAG, head.instance);
    let (start, end) = if with_subpaths {
      subpath_bounds(&base, path)
    } else {
      exact_path_bounds(&base, path)
    };
    let (deleted_paths, _) = self.delete_range_count_paths(&base, start, end).await?;
    if deleted_paths > 0 {
      self.sync_pathhash_head(k, &mut head, deleted_paths)?;
    }
    count_reply(usize::try_from(deleted_paths).map_err(|_| Failure::Storage)?)
  }

  async fn phpathexists(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 2 {
      return Err(SYNTAX);
    }
    let path = args[1].as_bytes();
    let Some(head) = self.load_instance_head(k, TAG_PATHHASH).await? else {
      return Ok(Reply::Integer(0));
    };
    let base = instance_subkey_prefix(k, PATHHASH_SUBKEY_TAG, head.instance);
    Ok(Reply::Integer(i64::from(
      self.path_has_any(&base, path).await?,
    )))
  }

  async fn phpathcount(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let prefix = parse_pathcount_prefix(args)?;
    let Some(head) = self.load_instance_head(k, TAG_PATHHASH).await? else {
      return Ok(Reply::Integer(0));
    };
    if prefix.is_empty() {
      return count_reply(usize::try_from(head.len).map_err(|_| Failure::Storage)?);
    }
    let base = instance_subkey_prefix(k, PATHHASH_SUBKEY_TAG, head.instance);
    let (mut cursor, end) = subpath_bounds(&base, prefix);
    let mut count = 0_usize;
    while let Some(path) = self.next_path_in_range(&base, &cursor, &end).await? {
      count = count.checked_add(1).ok_or(Failure::Storage)?;
      let next = prefix_end(&path_prefix(&base, &path));
      if next <= cursor {
        return Err(Failure::Storage);
      }
      cursor = next;
    }
    count_reply(count)
  }

  async fn phpathscan(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let opts = parse_pathscan(args, DEFAULT_SCAN_COUNT)?;
    let Some(head) = self.load_instance_head(k, TAG_PATHHASH).await? else {
      return Ok(empty_scan_reply());
    };
    let base = instance_subkey_prefix(k, PATHHASH_SUBKEY_TAG, head.instance);
    let (range_start, end) = subpath_bounds(&base, opts.prefix);
    let mut cursor = match opts.after_path {
      Some(after) => {
        let resume = prefix_end(&path_prefix(&base, after));
        if resume > range_start {
          resume
        } else {
          range_start
        }
      }
      None => range_start,
    };
    let limit = opts.count.min(MAX_SCAN_WORK);
    let mut paths = Vec::with_capacity(limit.min(64));
    while paths.len() < limit {
      let Some(path) = self.next_path_in_range(&base, &cursor, &end).await? else {
        return Ok(Reply::Array(vec![
          Reply::Bulk(b"0".to_vec()),
          Reply::Array(paths),
        ]));
      };
      let next = prefix_end(&path_prefix(&base, &path));
      if next <= cursor {
        return Err(Failure::Storage);
      }
      cursor = next;
      paths.push(Reply::Bulk(path));
    }
    let next_cursor = if self
      .next_path_in_range(&base, &cursor, &end)
      .await?
      .is_some()
      && let Some(Reply::Bulk(last_path)) = paths.last()
    {
      encode_path_cursor(last_path)
    } else {
      b"0".to_vec()
    };
    Ok(Reply::Array(vec![
      Reply::Bulk(next_cursor),
      Reply::Array(paths),
    ]))
  }

  async fn phscan(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let opts = parse_phscan(args, DEFAULT_SCAN_COUNT)?;
    let Some(head) = self.load_instance_head(k, TAG_PATHHASH).await? else {
      return Ok(empty_scan_reply());
    };
    let base = instance_subkey_prefix(k, PATHHASH_SUBKEY_TAG, head.instance);
    let (prefix, end) = exact_path_bounds(&base, opts.path);
    let skip = usize::try_from(opts.cursor).unwrap_or(usize::MAX);
    let page_limit = opts.count.min(MAX_SCAN_WORK);
    let mut cursor = prefix.clone();
    let mut seen = 0_usize;
    let mut scanned = 0_usize;
    let mut total_work = 0_usize;
    let mut out = Vec::new();
    let mut batch = KvBatch::new();
    let mut exhausted = false;
    while scanned < page_limit && total_work < MAX_SCAN_WORK {
      let work_left = MAX_SCAN_WORK - total_work;
      let take = if seen < skip {
        (skip - seen).min(work_left).min(SCAN_PAGE_SIZE)
      } else {
        (page_limit - scanned).min(work_left).min(SCAN_PAGE_SIZE)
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
        exhausted = true;
        break;
      }
      for (raw_key, val) in batch.iter() {
        total_work += 1;
        if seen < skip {
          seen += 1;
          continue;
        }
        seen += 1;
        scanned += 1;
        let field = raw_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Failure::Storage)?;
        if opts.pattern.is_none_or(|pat| glob_match(pat, field)) {
          out.push(Reply::Bulk(field.to_vec()));
          out.push(Reply::Bulk(val.to_vec()));
        }
      }
      match status {
        ScanStatus::Exhausted => {
          exhausted = true;
          break;
        }
        ScanStatus::More(_) => {
          let last = batch
            .iter()
            .last()
            .map(|(k, _)| k)
            .ok_or(Failure::Storage)?;
          let mut next = last.to_vec();
          next.push(0);
          if !end.is_empty() && next >= end {
            exhausted = true;
            break;
          }
          cursor = next;
        }
      }
    }
    // Never return a regressed or stalled cursor if `MAX_SCAN_WORK` stopped with zero progress.
    let next_cursor = if exhausted || scanned == 0 {
      b"0".to_vec()
    } else {
      let mut probe = KvBatch::new();
      let _ = self
        .txn
        .scan_into(&KeyRange::forward(cursor, end, 1), &mut probe, None)
        .await?;
      if probe.is_empty() {
        b"0".to_vec()
      } else {
        Buffer::new().format(seen as u64).as_bytes().to_vec()
      }
    };
    Ok(Reply::Array(vec![
      Reply::Bulk(next_cursor),
      Reply::Array(out),
    ]))
  }

  async fn phprefixes(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let opts = parse_prefixes(args)?;
    let Some(head) = self.load_instance_head(k, TAG_PATHHASH).await? else {
      return Ok(Reply::Array(Vec::new()));
    };
    if opts.exclude_self && opts.query.is_empty() {
      return Ok(Reply::Array(Vec::new()));
    }
    let base = instance_subkey_prefix(k, PATHHASH_SUBKEY_TAG, head.instance);
    let max_len = opts
      .max_path_len
      .map_or(opts.query.len(), |limit| opts.query.len().min(limit));
    let mut upper_end = if opts.exclude_self && max_len == opts.query.len() {
      path_prefix(&base, opts.query)
    } else {
      prefix_end(&path_prefix(&base, &opts.query[..max_len]))
    };
    let mut out = Vec::new();
    let mut batch = KvBatch::new();
    loop {
      if upper_end <= base {
        break;
      }
      let _ = self
        .txn
        .scan_into(
          &KeyRange::reverse(base.clone(), upper_end.clone(), 1),
          &mut batch,
          None,
        )
        .await?;
      let Some((raw_key, _)) = batch.iter().next() else {
        break;
      };
      let suffix = raw_key
        .strip_prefix(base.as_slice())
        .ok_or(Failure::Storage)?;
      let (found, _) = decode_path_and_field(suffix)?;
      let is_match = found.len() <= max_len
        && (!opts.exclude_self || found.len() < opts.query.len())
        && opts.query.starts_with(&found);
      if is_match {
        let key_reply = if opts.lengths {
          count_reply(found.len())?
        } else {
          Reply::Bulk(found.clone())
        };
        let entry = match opts.values {
          PrefixValues::None => key_reply,
          PrefixValues::WithValues => {
            let map = self.load_path_map(&base, &found).await?;
            Reply::Array(vec![key_reply, Reply::Map(map)])
          }
          PrefixValues::Fields(fields) => {
            let vals = self.load_path_fields(&base, &found, fields).await?;
            Reply::Array(vec![key_reply, Reply::Array(vals)])
          }
        };
        out.push(entry);
        if opts.count.is_some_and(|limit| out.len() >= limit) {
          break;
        }
        let next_end = path_prefix(&base, &found);
        if next_end >= upper_end {
          return Err(Failure::Storage);
        }
        upper_end = next_end;
        continue;
      }
      // Jump straight to the longest common prefix; no path strictly between
      // `query[..lcp]` and `found` can be a prefix of `query`.
      let lcp = common_prefix_len(&found, opts.query).min(max_len);
      let next_end = if opts.exclude_self && lcp == opts.query.len() {
        path_prefix(&base, opts.query)
      } else {
        prefix_end(&path_prefix(&base, &opts.query[..lcp]))
      };
      if next_end >= upper_end {
        return Err(Failure::Storage);
      }
      upper_end = next_end;
    }
    Ok(Reply::Array(out))
  }
}

pub(super) async fn put_pathhash_snapshot<K: KvStore>(
  batch: &mut Batch<'_, K>,
  k: Vec<u8>,
  path_li: &[anydb_valkey_repl::PathHashPath],
  expiry: u64,
) -> Result<bool> {
  if path_li.is_empty() || path_li.iter().all(|entry| entry.field_li.is_empty()) {
    return Ok(false);
  }
  let instance = batch.next_instance_id()?;
  let base = instance_subkey_prefix(&k, PATHHASH_SUBKEY_TAG, instance);
  let mut unique_paths = BTreeSet::new();
  for entry in path_li {
    if entry.field_li.is_empty() {
      continue;
    }
    unique_paths.insert(entry.path.as_slice());
    for (field, value) in &entry.field_li {
      batch.put(field_subkey(&base, &entry.path, field), value.clone())?;
    }
  }
  let len = u64::try_from(unique_paths.len()).map_err(|_| Failure::Storage)?;
  let head = InstanceHead {
    expiry,
    instance,
    len,
    has_field_ttl: false,
  };
  batch.put_expire_index(
    &k,
    expiry,
    IndexTarget::Collection {
      tag: TAG_PATHHASH,
      instance,
    },
  )?;
  batch.put_instance_head(k, TAG_PATHHASH, &head)?;
  Ok(true)
}

fn empty_scan_reply() -> Reply {
  Reply::Array(vec![Reply::Bulk(b"0".to_vec()), Reply::Array(Vec::new())])
}
