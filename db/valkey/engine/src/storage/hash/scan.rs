//! Paginated scan and random-sampling hash commands: `HKEYS`, `HVALS`, `HRANDFIELD`, `HSCAN`.

use anydb_base::random_fill;
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use byte_wild::glob_match;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::storage::{
  Batch, Failure, HASH_SUBKEY_TAG, InstanceHead, Result, SYNTAX,
  collection_scan::{
    DEFAULT_SCAN_COUNT, MAX_SCAN_WORK, SCAN_PAGE_SIZE, advance_page_cursor, decode_key_cursor,
    empty_scan_reply, encode_key_cursor, resolve_next_cursor, seek_start,
  },
  inline_state::HashState,
  instance_subkey_prefix, number, prefix_end,
};

const RANGE_OUT_OF_RANGE: Failure = Failure::Command("ERR value is out of range");

/// Hard ceiling on entries returned by one `HRANDFIELD` call.
const MAX_SAMPLE_COUNT: usize = 100_000;

type HashEntry = (Vec<u8>, Option<Vec<u8>>);
type IndexedEntry = (u64, Vec<u8>, Option<Vec<u8>>);

struct HscanOpts<'a> {
  after: Option<&'a [u8]>,
  pattern: Option<&'a [u8]>,
  count: usize,
  no_values: bool,
}

struct HrandOpts {
  count: Option<i64>,
  with_values: bool,
}

fn parse_hrandfield_opts(args: &[CmdArg<'_>]) -> Result<HrandOpts> {
  match args.len() {
    1 => Ok(HrandOpts {
      count: None,
      with_values: false,
    }),
    2 => Ok(HrandOpts {
      count: Some(number::<i64>(args[1].as_bytes())?),
      with_values: false,
    }),
    3 => {
      let count = number::<i64>(args[1].as_bytes())?;
      if !args[2].as_bytes().eq_ignore_ascii_case(b"WITHVALUES") {
        return Err(SYNTAX);
      }
      Ok(HrandOpts {
        count: Some(count),
        with_values: true,
      })
    }
    _ => Err(SYNTAX),
  }
}

fn parse_hscan_opts<'a>(args: &'a [CmdArg<'_>]) -> Result<HscanOpts<'a>> {
  if args.len() < 2 {
    return Err(SYNTAX);
  }
  let after = decode_key_cursor(args[1].as_bytes())?;
  let mut pattern = None;
  let mut count = DEFAULT_SCAN_COUNT;
  let mut no_values = false;
  let mut iter = args[2..].iter();
  while let Some(arg) = iter.next() {
    let opt = arg.as_bytes();
    if opt.eq_ignore_ascii_case(b"MATCH") {
      pattern = Some(iter.next().ok_or(SYNTAX)?.as_bytes());
    } else if opt.eq_ignore_ascii_case(b"COUNT") {
      let raw = iter.next().ok_or(SYNTAX)?.as_bytes();
      let parsed = number::<i64>(raw)?;
      if parsed < 1 {
        return Err(SYNTAX);
      }
      count = usize::try_from(parsed).unwrap_or(MAX_SCAN_WORK);
    } else if opt.eq_ignore_ascii_case(b"NOVALUES") {
      no_values = true;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(HscanOpts {
    after,
    pattern,
    count,
    no_values,
  })
}

fn random_below(upper: u64) -> Result<u64> {
  if upper <= 1 {
    return Ok(0);
  }
  // Rejection sampling avoids modulo bias across the full u64 range.
  let limit = u64::MAX - (u64::MAX % upper);
  let mut buf = [0_u8; 8];
  loop {
    random_fill(&mut buf).map_err(|_| Failure::Storage)?;
    let val = u64::from_le_bytes(buf);
    if val < limit {
      return Ok(val % upper);
    }
  }
}

fn shuffle_entries(items: &mut [HashEntry]) -> Result<()> {
  let len = items.len();
  if len <= 1 {
    return Ok(());
  }
  for i in (1..len).rev() {
    let j = random_below((i + 1) as u64)? as usize;
    items.swap(i, j);
  }
  Ok(())
}

/// Picks `count` distinct sorted indices uniformly from `0..len` using Floyd's algorithm.
fn sample_unique_indices(len: u64, count: usize) -> Result<Vec<u64>> {
  let k = count as u64;
  if k > len {
    return Err(Failure::Storage);
  }
  let mut picked = HashSet::with_capacity(count);
  for j in (len - k)..len {
    let upper = j.checked_add(1).ok_or(Failure::Storage)?;
    let t = random_below(upper)?;
    if !picked.insert(t) {
      picked.insert(j);
    }
  }
  let mut out: Vec<u64> = picked.into_iter().collect();
  out.sort_unstable();
  Ok(out)
}

fn sample_count_limit(count: u64) -> Result<usize> {
  let take = usize::try_from(count).map_err(|_| RANGE_OUT_OF_RANGE)?;
  if take > MAX_SAMPLE_COUNT {
    return Err(RANGE_OUT_OF_RANGE);
  }
  Ok(take)
}

fn format_rand_entries(entries: Vec<HashEntry>, with_values: bool) -> Result<Reply> {
  if !with_values {
    return Ok(Reply::Array(
      entries
        .into_iter()
        .map(|(field, _)| Reply::Bulk(field))
        .collect(),
    ));
  }
  let mut pairs = Vec::with_capacity(entries.len());
  for (field, value) in entries {
    let val = value.ok_or(Failure::Storage)?;
    pairs.push((Reply::Bulk(field), Reply::Bulk(val)));
  }
  Ok(Reply::Pairs(pairs))
}

fn sample_loaded_entries(mut live: Vec<HashEntry>, opts: HrandOpts) -> Result<Reply> {
  if live.is_empty() {
    return Ok(if opts.count.is_some() {
      Reply::Array(Vec::new())
    } else {
      Reply::NullBulk
    });
  }
  let live_len = live.len() as u64;
  let Some(count) = opts.count else {
    let idx = random_below(live_len)? as usize;
    let (field, _) = live.swap_remove(idx);
    return Ok(Reply::Bulk(field));
  };
  if count == 0 {
    return Ok(Reply::Array(Vec::new()));
  }
  if count > 0 {
    let take = sample_count_limit((count as u64).min(live_len))?;
    shuffle_entries(&mut live)?;
    live.truncate(take);
    return format_rand_entries(live, opts.with_values);
  }
  let take = sample_count_limit(count.unsigned_abs())?;
  let mut entries = Vec::with_capacity(take);
  for _ in 0..take {
    let idx = random_below(live_len)? as usize;
    let entry = live.get(idx).ok_or(Failure::Storage)?;
    entries.push(entry.clone());
  }
  format_rand_entries(entries, opts.with_values)
}

impl<'a, K: KvStore> Batch<'a, K> {
  pub(super) async fn hash_keys_or_vals(
    &self,
    k: &[u8],
    args: &[CmdArg<'_>],
    values: bool,
  ) -> Result<Reply> {
    if args.len() != 1 {
      return Err(SYNTAX);
    }
    let head = match self.load_hash_state(k).await? {
      None => return Ok(Reply::Array(Vec::new())),
      Some(HashState::Inline { entries, .. }) => {
        return Ok(Reply::Array(
          entries
            .into_iter()
            .map(|(field, val)| Reply::Bulk(if values { val } else { field }))
            .collect(),
        ));
      }
      Some(HashState::Outline(head)) => head,
    };
    let entries = self.fetch_all_hash_entries(k, head, values).await?;
    let out = if values {
      let mut items = Vec::with_capacity(entries.len());
      for (_, value) in entries {
        items.push(Reply::Bulk(value.ok_or(Failure::Storage)?));
      }
      items
    } else {
      entries
        .into_iter()
        .map(|(field, _)| Reply::Bulk(field))
        .collect()
    };
    Ok(Reply::Array(out))
  }

  async fn fetch_hash_entries_at(
    &self,
    k: &[u8],
    head: InstanceHead,
    targets: &[u64],
    with_values: bool,
  ) -> Result<Vec<IndexedEntry>> {
    if targets.is_empty() {
      return Ok(Vec::new());
    }
    let last_target = *targets.last().ok_or(Failure::Storage)?;
    let prefix = instance_subkey_prefix(k, HASH_SUBKEY_TAG, head.instance);
    let end = prefix_end(&prefix);
    let mut cursor = prefix.clone();
    let mut batch = KvBatch::new();
    let mut out = Vec::with_capacity(targets.len());
    let mut idx = 0_u64;
    let mut next_pos = 0_usize;
    loop {
      let remaining = last_target
        .checked_sub(idx)
        .and_then(|d| d.checked_add(1))
        .ok_or(Failure::Storage)?;
      let page_limit = usize::try_from(remaining)
        .unwrap_or(SCAN_PAGE_SIZE)
        .min(SCAN_PAGE_SIZE);
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor, end.clone(), page_limit),
          &mut batch,
          None,
        )
        .await?;
      if batch.is_empty() {
        return Err(Failure::Storage);
      }
      for (raw_key, val) in batch.iter() {
        if let Some(&target) = targets.get(next_pos)
          && idx == target
        {
          let field = raw_key
            .strip_prefix(prefix.as_slice())
            .ok_or(Failure::Storage)?;
          let stored = if with_values {
            Some(val.to_vec())
          } else {
            None
          };
          out.push((target, field.to_vec(), stored));
          next_pos += 1;
          if next_pos == targets.len() {
            return Ok(out);
          }
        }
        idx = idx.checked_add(1).ok_or(Failure::Storage)?;
      }
      match status {
        ScanStatus::Exhausted => return Err(Failure::Storage),
        ScanStatus::More(_) => {
          cursor = advance_page_cursor(&batch, &end)?.ok_or(Failure::Storage)?;
        }
      }
    }
  }

  async fn fetch_all_hash_entries(
    &self,
    k: &[u8],
    head: InstanceHead,
    with_values: bool,
  ) -> Result<Vec<HashEntry>> {
    let limit = usize::try_from(head.len).map_err(|_| Failure::Storage)?;
    if limit == 0 {
      return Ok(Vec::new());
    }
    let prefix = instance_subkey_prefix(k, HASH_SUBKEY_TAG, head.instance);
    let end = prefix_end(&prefix);
    let mut cursor = prefix.clone();
    let mut batch = KvBatch::new();
    let mut out = Vec::with_capacity(limit.min(SCAN_PAGE_SIZE));
    let mut total_scanned = 0_usize;
    loop {
      let remaining = limit.checked_sub(total_scanned).ok_or(Failure::Storage)?;
      let page_limit = remaining.min(SCAN_PAGE_SIZE);
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor, end.clone(), page_limit),
          &mut batch,
          None,
        )
        .await?;
      if head.has_field_ttl {
        let mut page_fields: Vec<&[u8]> = Vec::with_capacity(batch.len());
        for (raw_key, _) in batch.iter() {
          page_fields.push(
            raw_key
              .strip_prefix(prefix.as_slice())
              .ok_or(Failure::Storage)?,
          );
        }
        let expiries = self
          .batch_load_field_expiries(k, head.instance, &page_fields)
          .await?;
        for (((_raw_key, val), &field), expiry) in
          batch.iter().zip(page_fields.iter()).zip(expiries)
        {
          total_scanned = total_scanned.checked_add(1).ok_or(Failure::Storage)?;
          if expiry.is_some_and(|ts| ts <= self.now) {
            continue;
          }
          let stored = if with_values {
            Some(val.to_vec())
          } else {
            None
          };
          out.push((field.to_vec(), stored));
        }
      } else {
        for (raw_key, val) in batch.iter() {
          let field = raw_key
            .strip_prefix(prefix.as_slice())
            .ok_or(Failure::Storage)?;
          let stored = if with_values {
            Some(val.to_vec())
          } else {
            None
          };
          out.push((field.to_vec(), stored));
          total_scanned = total_scanned.checked_add(1).ok_or(Failure::Storage)?;
        }
      }
      if total_scanned > limit {
        return Err(Failure::Storage);
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          if total_scanned == limit {
            return Err(Failure::Storage);
          }
          cursor = advance_page_cursor(&batch, &end)?.ok_or(Failure::Storage)?;
        }
      }
    }
    if !head.has_field_ttl && out.len() as u64 != head.len {
      return Err(Failure::Storage);
    }
    Ok(out)
  }

  pub(super) async fn hash_randfield(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let opts = parse_hrandfield_opts(args)?;
    let head = match self.load_hash_state(k).await? {
      None => {
        return Ok(if opts.count.is_some() {
          Reply::Array(Vec::new())
        } else {
          Reply::NullBulk
        });
      }
      Some(HashState::Inline { entries, .. }) => {
        let live: Vec<HashEntry> = entries
          .into_iter()
          .map(|(field, val)| (field, opts.with_values.then_some(val)))
          .collect();
        return sample_loaded_entries(live, opts);
      }
      Some(HashState::Outline(head)) => head,
    };
    if head.len == 0 {
      return Ok(if opts.count.is_some() {
        Reply::Array(Vec::new())
      } else {
        Reply::NullBulk
      });
    }
    if head.has_field_ttl {
      let live = self
        .fetch_all_hash_entries(k, head, opts.with_values)
        .await?;
      return sample_loaded_entries(live, opts);
    }
    let Some(count) = opts.count else {
      let target = random_below(head.len)?;
      let mut found = self
        .fetch_hash_entries_at(k, head, &[target], false)
        .await?;
      let (_, field, _) = found.pop().ok_or(Failure::Storage)?;
      return Ok(Reply::Bulk(field));
    };
    if count == 0 {
      return Ok(Reply::Array(Vec::new()));
    }
    if count > 0 {
      let take = sample_count_limit((count as u64).min(head.len))?;
      let mut entries = if take as u64 == head.len {
        self
          .fetch_all_hash_entries(k, head, opts.with_values)
          .await?
      } else {
        let targets = sample_unique_indices(head.len, take)?;
        self
          .fetch_hash_entries_at(k, head, &targets, opts.with_values)
          .await?
          .into_iter()
          .map(|(_, field, val)| (field, val))
          .collect()
      };
      shuffle_entries(&mut entries)?;
      return format_rand_entries(entries, opts.with_values);
    }
    // Use unsigned_abs so i64::MIN never overflows negation.
    let take = sample_count_limit(count.unsigned_abs())?;
    let mut order = Vec::with_capacity(take);
    for _ in 0..take {
      order.push(random_below(head.len)?);
    }
    let mut targets = order.clone();
    targets.sort_unstable();
    targets.dedup();
    let fetched = self
      .fetch_hash_entries_at(k, head, &targets, opts.with_values)
      .await?;
    let mut map: HashMap<u64, HashEntry> = HashMap::with_capacity(fetched.len());
    for (idx, field, val) in fetched {
      map.insert(idx, (field, val));
    }
    let mut entries = Vec::with_capacity(take);
    for idx in order {
      let entry = map.get(&idx).ok_or(Failure::Storage)?;
      entries.push(entry.clone());
    }
    format_rand_entries(entries, opts.with_values)
  }

  pub(super) async fn hash_scan(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let opts = parse_hscan_opts(args)?;
    let head = match self.load_hash_state(k).await? {
      None => return Ok(empty_scan_reply()),
      Some(HashState::Inline { entries, .. }) => {
        let start = match opts.after {
          None => 0,
          Some(after) => entries.partition_point(|(f, _)| f.as_slice() <= after),
        };
        let slice = &entries[start..];
        let take = slice.len().min(opts.count);
        let mut out = Vec::new();
        for (field, val) in &slice[..take] {
          if opts.pattern.is_none_or(|pat| glob_match(pat, field)) {
            out.push(Reply::Bulk(field.clone()));
            if !opts.no_values {
              out.push(Reply::Bulk(val.clone()));
            }
          }
        }
        let next_cursor = if take < slice.len() {
          encode_key_cursor(&slice[take - 1].0)
        } else {
          b"0".to_vec()
        };
        return Ok(Reply::Array(vec![
          Reply::Bulk(next_cursor),
          Reply::Array(out),
        ]));
      }
      Some(HashState::Outline(head)) => head,
    };
    if head.len == 0 {
      return Ok(empty_scan_reply());
    }
    let prefix = instance_subkey_prefix(k, HASH_SUBKEY_TAG, head.instance);
    let end = prefix_end(&prefix);
    let mut cursor = seek_start(&prefix, opts.after);
    if !end.is_empty() && cursor >= end {
      return Ok(empty_scan_reply());
    }
    let page_limit = opts.count.min(MAX_SCAN_WORK);
    let mut scanned = 0_usize;
    let mut total_work = 0_usize;
    let mut last_suffix: Option<Vec<u8>> = None;
    let mut out = Vec::new();
    let mut batch = KvBatch::new();
    let mut exhausted = false;
    while scanned < page_limit && total_work < MAX_SCAN_WORK {
      let work_left = MAX_SCAN_WORK - total_work;
      let take = (page_limit - scanned).min(work_left).min(SCAN_PAGE_SIZE);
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
      let expiries = if head.has_field_ttl {
        let mut page_fields: Vec<&[u8]> = Vec::with_capacity(batch.len());
        for (raw_key, _) in batch.iter() {
          page_fields.push(
            raw_key
              .strip_prefix(prefix.as_slice())
              .ok_or(Failure::Storage)?,
          );
        }
        self
          .batch_load_field_expiries(k, head.instance, &page_fields)
          .await?
      } else {
        Vec::new()
      };
      for (idx, (raw_key, val)) in batch.iter().enumerate() {
        total_work += 1;
        let field = raw_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Failure::Storage)?;
        last_suffix = Some(field.to_vec());
        if head.has_field_ttl
          && expiries
            .get(idx)
            .copied()
            .flatten()
            .is_some_and(|ts| ts <= self.now)
        {
          continue;
        }
        scanned += 1;
        if opts.pattern.is_none_or(|pat| glob_match(pat, field)) {
          out.push(Reply::Bulk(field.to_vec()));
          if !opts.no_values {
            out.push(Reply::Bulk(val.to_vec()));
          }
        }
      }
      match status {
        ScanStatus::Exhausted => {
          exhausted = true;
          break;
        }
        ScanStatus::More(_) => match advance_page_cursor(&batch, &end)? {
          Some(next) => cursor = next,
          None => {
            exhausted = true;
            break;
          }
        },
      }
    }
    let next_cursor =
      resolve_next_cursor(&self.txn, cursor, end, last_suffix.as_deref(), exhausted).await?;
    Ok(Reply::Array(vec![
      Reply::Bulk(next_cursor),
      Reply::Array(out),
    ]))
  }
}
