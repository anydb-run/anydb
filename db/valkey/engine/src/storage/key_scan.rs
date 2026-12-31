//! Scope-bounded keyspace traversal and statistics: `SCAN`, `KEYS`, `RANDOMKEY`, `DBSIZE`.

use anydb_base::random_fill;
use anydb_ddl::{
  VALKEY_META_PREFIX_LEN, ValkeyDbHead, valkey_meta_end_arr, valkey_meta_prefix_arr,
};
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use byte_wild::glob_match;
use hio_sync::AbortToken;
use ihash::fnv1a64;
use itoa::Buffer;

use super::{
  Batch, Failure, Result, SYNTAX, TAG_HASH, TAG_LIST, TAG_SET, TAG_STRING, TAG_ZSET, number,
  pathhash::TAG_PATHHASH, split, stream::TAG_STREAM,
};
use crate::Access;

const DENIED: Failure = Failure::Command("NOPERM access denied");
const INVALID_CURSOR: Failure = Failure::Command("ERR invalid cursor");
const SCAN_LIMIT: Failure = Failure::Command("ERR keyspace scan limit exceeded");
const SCAN_ABORTED: Failure = Failure::Command("ERR scan aborted");

/// Upper bound on physical KV entries fetched per scan page.
const SCAN_PAGE_SIZE: usize = 256;
/// Default `SCAN` batch size when `COUNT` is omitted.
const DEFAULT_SCAN_COUNT: usize = 10;
/// Hard ceiling on physical KV entries visited by one `SCAN` call.
const MAX_SCAN_WORK: usize = 10_000;
/// Hard ceiling on physical KV entries visited by `KEYS`, `RANDOMKEY`, or `DBSIZE`.
const MAX_DB_SCAN_WORK: usize = 65_536;
/// Maximum live `SCAN` cursors retained per session.
const MAX_SESSION_CURSORS: usize = 64;

/// Dispatched command variants for keyspace traversal and statistics.
#[derive(Clone, Copy)]
pub(crate) enum KeyScanCmd {
  Scan,
  Keys,
  RandomKey,
  DbSize,
}

#[derive(Clone, Copy)]
enum TypeFilter {
  Tag(u8),
  Never,
}

struct MetaBounds {
  prefix: [u8; VALKEY_META_PREFIX_LEN],
  end: [u8; VALKEY_META_PREFIX_LEN],
}

impl MetaBounds {
  const fn for_head(head: ValkeyDbHead) -> Self {
    Self {
      prefix: valkey_meta_prefix_arr(head.org_id, head.org_gen, head.space, head.db_id),
      end: valkey_meta_end_arr(head.org_id, head.org_gen, head.space, head.db_id),
    }
  }
}

struct ScanOpts<'a> {
  cursor: u64,
  pattern: Option<&'a [u8]>,
  count: usize,
  type_filter: Option<TypeFilter>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CursorEntry {
  id: u64,
  head: ValkeyDbHead,
  prefix: Vec<u8>,
  next_key: Vec<u8>,
}

/// Bounded per-session registry binding opaque `SCAN` cursor ids to scope and position.
#[derive(Clone, Debug, Default)]
pub struct ScanCursors {
  entries: Vec<CursorEntry>,
}

impl ScanCursors {
  /// Builds an empty cursor registry.
  #[inline]
  pub const fn new() -> Self {
    Self {
      entries: Vec::new(),
    }
  }

  fn resolve(
    &self,
    id: u64,
    head: ValkeyDbHead,
    prefix: &[u8],
    bounds: &MetaBounds,
  ) -> Result<Vec<u8>> {
    let entry = self
      .entries
      .iter()
      .find(|entry| entry.id == id)
      .ok_or(INVALID_CURSOR)?;
    if entry.head != head || entry.prefix != prefix {
      return Err(INVALID_CURSOR);
    }
    if !entry.next_key.starts_with(&bounds.prefix)
      || entry.next_key.as_slice() >= bounds.end.as_slice()
    {
      return Err(INVALID_CURSOR);
    }
    Ok(entry.next_key.clone())
  }

  fn remove(&mut self, id: u64) {
    if let Some(pos) = self.entries.iter().position(|entry| entry.id == id) {
      self.entries.remove(pos);
    }
  }

  fn next_unique_id(&self) -> Result<u64> {
    loop {
      let id = random_u64()?;
      if id != 0 && self.entries.iter().all(|entry| entry.id != id) {
        return Ok(id);
      }
    }
  }

  fn replace(
    &mut self,
    old_id: u64,
    head: ValkeyDbHead,
    prefix: &[u8],
    next_key: Vec<u8>,
  ) -> Result<u64> {
    let id = self.next_unique_id()?;
    if old_id != 0 {
      self.remove(old_id);
    }
    if self.entries.len() >= MAX_SESSION_CURSORS {
      self.entries.remove(0);
    }
    self.entries.push(CursorEntry {
      id,
      head,
      prefix: prefix.to_vec(),
      next_key,
    });
    Ok(id)
  }
}

fn check_abort(abort: &AbortToken) -> Result<()> {
  abort.check().map_err(|_| SCAN_ABORTED)
}

fn random_u64() -> Result<u64> {
  let mut buf = [0_u8; 8];
  random_fill(&mut buf).map_err(|_| Failure::Storage)?;
  Ok(u64::from_le_bytes(buf))
}

fn random_below(upper: u64) -> Result<u64> {
  if upper <= 1 {
    return Ok(0);
  }
  // Rejection sampling eliminates modulo bias across the full u64 range.
  let limit = u64::MAX - (u64::MAX % upper);
  loop {
    let val = random_u64()?;
    if val < limit {
      return Ok(val % upper);
    }
  }
}

/// Validates that `phys_key` is a genuine main metadata key and returns its raw user key.
///
/// Collection subkeys (live or retired) share the parent key's `fnv1a64(parent)` header
/// while appending a domain tag, instance id, and suffix, so re-hashing the full suffix
/// cleanly filters out internal rows without relying on a fixed tag allowlist.
fn parse_main_raw_key<'a>(
  phys_key: &'a [u8],
  meta_prefix: &[u8; VALKEY_META_PREFIX_LEN],
) -> Option<&'a [u8]> {
  if !phys_key.starts_with(meta_prefix) {
    return None;
  }
  let rest = phys_key.get(VALKEY_META_PREFIX_LEN..)?;
  let (hash8, raw_key) = rest.split_first_chunk::<8>()?;
  if fnv1a64(raw_key).to_be_bytes() != *hash8 {
    return None;
  }
  Some(raw_key)
}

fn advance_cursor(last: &[u8], end: &[u8]) -> Option<Vec<u8>> {
  // Always advance with `last || 0x00` so prefix-overlapping keys are never skipped.
  let mut next = Vec::with_capacity(last.len() + 1);
  next.extend_from_slice(last);
  next.push(0);
  if next.as_slice() >= end {
    return None;
  }
  Some(next)
}

fn parse_type_filter(raw: &[u8]) -> TypeFilter {
  if raw.eq_ignore_ascii_case(b"string") {
    TypeFilter::Tag(TAG_STRING)
  } else if raw.eq_ignore_ascii_case(b"hash") {
    TypeFilter::Tag(TAG_HASH)
  } else if raw.eq_ignore_ascii_case(b"list") {
    TypeFilter::Tag(TAG_LIST)
  } else if raw.eq_ignore_ascii_case(b"set") {
    TypeFilter::Tag(TAG_SET)
  } else if raw.eq_ignore_ascii_case(b"zset") {
    TypeFilter::Tag(TAG_ZSET)
  } else if raw.eq_ignore_ascii_case(b"pathhash") {
    TypeFilter::Tag(TAG_PATHHASH)
  } else if raw.eq_ignore_ascii_case(b"stream") {
    TypeFilter::Tag(TAG_STREAM)
  } else {
    // Valkey allows unknown type names and returns zero matches for them.
    TypeFilter::Never
  }
}

fn normalize_pattern(pattern: &[u8]) -> Option<&[u8]> {
  if pattern == b"*" { None } else { Some(pattern) }
}

fn parse_scan_opts<'a>(args: &'a [CmdArg<'_>]) -> Result<ScanOpts<'a>> {
  let first = args.first().ok_or(SYNTAX)?;
  let cursor = number::<u64>(first.as_bytes()).map_err(|_| INVALID_CURSOR)?;
  let mut pattern = None;
  let mut count = DEFAULT_SCAN_COUNT;
  let mut type_filter = None;
  let mut iter = args[1..].iter();
  while let Some(arg) = iter.next() {
    let opt = arg.as_bytes();
    if opt.eq_ignore_ascii_case(b"MATCH") {
      pattern = normalize_pattern(iter.next().ok_or(SYNTAX)?.as_bytes());
    } else if opt.eq_ignore_ascii_case(b"COUNT") {
      let raw = iter.next().ok_or(SYNTAX)?.as_bytes();
      let parsed = number::<i64>(raw)?;
      if parsed < 1 {
        return Err(SYNTAX);
      }
      count = usize::try_from(parsed)
        .unwrap_or(MAX_SCAN_WORK)
        .min(MAX_SCAN_WORK);
    } else if opt.eq_ignore_ascii_case(b"TYPE") {
      let raw = iter.next().ok_or(SYNTAX)?.as_bytes();
      type_filter = Some(parse_type_filter(raw));
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(ScanOpts {
    cursor,
    pattern,
    count,
    type_filter,
  })
}

fn matches_filters(
  raw_key: &[u8],
  tag: u8,
  pattern: Option<&[u8]>,
  type_filter: Option<TypeFilter>,
) -> bool {
  let type_ok = match type_filter {
    None => true,
    Some(TypeFilter::Tag(expected)) => tag == expected,
    Some(TypeFilter::Never) => false,
  };
  type_ok && pattern.is_none_or(|pat| glob_match(pat, raw_key))
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Executes `SCAN`, `KEYS`, `RANDOMKEY`, or `DBSIZE` within the authorized scope.
  pub(crate) async fn key_scan_cmd(
    &self,
    access: &Access,
    cmd: KeyScanCmd,
    args: &[CmdArg<'_>],
    abort: &AbortToken,
    cursors: &mut ScanCursors,
  ) -> Result<Reply> {
    if !access.read {
      return Err(DENIED);
    }
    match cmd {
      KeyScanCmd::Scan => self.exec_scan(access, args, abort, cursors).await,
      KeyScanCmd::Keys => self.exec_keys(access, args, abort).await,
      KeyScanCmd::RandomKey => self.exec_randomkey(access, args, abort).await,
      KeyScanCmd::DbSize => self.exec_dbsize(access, args, abort).await,
    }
  }

  async fn exec_scan(
    &self,
    access: &Access,
    args: &[CmdArg<'_>],
    abort: &AbortToken,
    cursors: &mut ScanCursors,
  ) -> Result<Reply> {
    let opts = parse_scan_opts(args)?;
    let bounds = MetaBounds::for_head(self.head);
    let mut cursor = match opts.cursor {
      0 => bounds.prefix.to_vec(),
      id => cursors.resolve(id, self.head, &access.prefix, &bounds)?,
    };
    let mut visited_main = 0_usize;
    let mut total_work = 0_usize;
    let mut out = Vec::new();
    let mut batch = KvBatch::new();
    let mut exhausted = false;
    let mut progressed = false;

    while visited_main < opts.count && total_work < MAX_SCAN_WORK {
      check_abort(abort)?;
      let work_left = MAX_SCAN_WORK - total_work;
      let take = (opts.count - visited_main)
        .min(work_left)
        .min(SCAN_PAGE_SIZE);
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), bounds.end.to_vec(), take),
          &mut batch,
          None,
        )
        .await?;
      if batch.is_empty() {
        exhausted = true;
        break;
      }
      let mut last_key: Option<&[u8]> = None;
      for (phys_key, raw_val) in batch.iter() {
        last_key = Some(phys_key);
        total_work += 1;
        let Some(raw_key) = parse_main_raw_key(phys_key, &bounds.prefix) else {
          continue;
        };
        if !raw_key.starts_with(&access.prefix) {
          continue;
        }
        let (expiry, tag, _) = split(raw_val)?;
        if expiry != 0 && expiry <= self.now {
          continue;
        }
        visited_main += 1;
        if matches_filters(raw_key, tag, opts.pattern, opts.type_filter) {
          out.push(Reply::Bulk(raw_key.to_vec()));
        }
        if visited_main >= opts.count || total_work >= MAX_SCAN_WORK {
          break;
        }
      }
      let Some(last) = last_key else {
        exhausted = true;
        break;
      };
      let consumed_all = batch.iter().next_back().is_none_or(|(key, _)| key == last);
      if consumed_all && matches!(status, ScanStatus::Exhausted) {
        exhausted = true;
        break;
      }
      match advance_cursor(last, &bounds.end) {
        Some(next_key) => {
          cursor = next_key;
          progressed = true;
        }
        None => {
          exhausted = true;
          break;
        }
      }
    }

    let next_id = if exhausted || !progressed {
      if opts.cursor != 0 {
        cursors.remove(opts.cursor);
      }
      0
    } else {
      let mut probe = KvBatch::new();
      let _ = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), bounds.end.to_vec(), 1),
          &mut probe,
          None,
        )
        .await?;
      if probe.is_empty() {
        if opts.cursor != 0 {
          cursors.remove(opts.cursor);
        }
        0
      } else {
        cursors.replace(opts.cursor, self.head, &access.prefix, cursor)?
      }
    };
    let next_cursor = Buffer::new().format(next_id).as_bytes().to_vec();
    Ok(Reply::Array(vec![
      Reply::Bulk(next_cursor),
      Reply::Array(out),
    ]))
  }

  async fn visit_live_keys<F>(
    &self,
    access: &Access,
    abort: &AbortToken,
    mut on_key: F,
  ) -> Result<()>
  where
    F: FnMut(&[u8]) -> Result<()>,
  {
    let bounds = MetaBounds::for_head(self.head);
    let mut cursor = bounds.prefix.to_vec();
    let mut batch = KvBatch::new();
    let mut total_work = 0_usize;

    while cursor.as_slice() < bounds.end.as_slice() {
      check_abort(abort)?;
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), bounds.end.to_vec(), SCAN_PAGE_SIZE),
          &mut batch,
          None,
        )
        .await?;
      if batch.is_empty() {
        break;
      }
      let mut last_key: Option<&[u8]> = None;
      for (phys_key, raw_val) in batch.iter() {
        last_key = Some(phys_key);
        total_work = total_work.saturating_add(1);
        if total_work > MAX_DB_SCAN_WORK {
          return Err(SCAN_LIMIT);
        }
        let Some(raw_key) = parse_main_raw_key(phys_key, &bounds.prefix) else {
          continue;
        };
        if !raw_key.starts_with(&access.prefix) {
          continue;
        }
        let (expiry, ..) = split(raw_val)?;
        if expiry != 0 && expiry <= self.now {
          continue;
        }
        on_key(raw_key)?;
      }
      if !status.has_more() {
        break;
      }
      let Some(last) = last_key else {
        break;
      };
      match advance_cursor(last, &bounds.end) {
        Some(next_key) => cursor = next_key,
        None => break,
      }
    }
    Ok(())
  }

  async fn exec_keys(
    &self,
    access: &Access,
    args: &[CmdArg<'_>],
    abort: &AbortToken,
  ) -> Result<Reply> {
    if args.len() != 1 {
      return Err(SYNTAX);
    }
    let pattern = normalize_pattern(args[0].as_bytes());
    let mut out = Vec::new();
    self
      .visit_live_keys(access, abort, |raw_key| {
        if pattern.is_none_or(|pat| glob_match(pat, raw_key)) {
          out.push(Reply::Bulk(raw_key.to_vec()));
        }
        Ok(())
      })
      .await?;
    Ok(Reply::Array(out))
  }

  async fn exec_randomkey(
    &self,
    access: &Access,
    args: &[CmdArg<'_>],
    abort: &AbortToken,
  ) -> Result<Reply> {
    if !args.is_empty() {
      return Err(SYNTAX);
    }
    let mut seen = 0_u64;
    let mut chosen: Option<Vec<u8>> = None;
    self
      .visit_live_keys(access, abort, |raw_key| {
        seen = seen.checked_add(1).ok_or(Failure::Storage)?;
        // Reservoir sampling (Algorithm R) keeps memory bounded while remaining uniform.
        if random_below(seen)? == 0 {
          chosen = Some(raw_key.to_vec());
        }
        Ok(())
      })
      .await?;
    Ok(chosen.map_or(Reply::NullBulk, Reply::Bulk))
  }

  async fn exec_dbsize(
    &self,
    access: &Access,
    args: &[CmdArg<'_>],
    abort: &AbortToken,
  ) -> Result<Reply> {
    if !args.is_empty() {
      return Err(SYNTAX);
    }
    let mut count = 0_u64;
    self
      .visit_live_keys(access, abort, |_| {
        count = count.checked_add(1).ok_or(Failure::Storage)?;
        Ok(())
      })
      .await?;
    Ok(Reply::Integer(
      i64::try_from(count).map_err(|_| Failure::Storage)?,
    ))
  }
}
