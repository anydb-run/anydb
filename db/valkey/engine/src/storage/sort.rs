//! `SORT` and `SORT_RO` execution with dynamic external key lookups and bounded memory.

use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

pub(super) use super::sort_parse::SortCmd;
use super::{
  Batch, Failure, HASH_SUBKEY_TAG, Result, TAG_HASH, TAG_LIST, TAG_SET, TAG_STRING, TAG_ZSET,
  WRONGTYPE, count_reply, decode_instance_head, float,
  inline_pack::{
    ENC_INLINE, decode_inline_list, decode_inline_set, decode_inline_zset, inline_hash_get,
  },
  instance_subkey, instance_subkey_prefix, key,
  list::{ListHead, decode_list_head, put_list_snapshot},
  prefix_end,
  set::SET_SUBKEY_TAG,
  sort_parse::{
    LIMIT_EXCEEDED, PatternKey, SORT_MAX_ITEMS, SORT_MAX_OUTPUT_ITEMS, SortItem, SortPattern,
    SortPlan, SortWeight, add_work_bytes, check_get_access, check_items_limit, cmp_sort_items,
    expand_key, limit_window, parse_sort_plan,
  },
  split,
  zset::{ZSET_SCORE_TAG, parse_score_subkey},
};
use crate::Access;

const SCORE_CONVERT: Failure =
  Failure::Command("ERR One or more scores can't be converted into double");

/// Upper bound on collection subkeys requested per scan page.
const SORT_PAGE_LIMIT: usize = 1024;
/// Upper bound on external keys fetched in one `batch_get` call.
const SORT_BATCH_LIMIT: usize = 1024;
type KeyFieldPair = (Vec<u8>, Vec<u8>);
type LookupMap = HashMap<Vec<u8>, Option<Vec<u8>>>;

#[derive(Clone, Copy)]
enum ScanKind {
  Set,
  Zset,
}

struct ScanSpec<'a> {
  key: &'a [u8],
  instance: u128,
  len: u64,
  kind: ScanKind,
  slice: Option<(usize, usize)>,
}

struct SortSource<'a> {
  key: &'a [u8],
  expiry: u64,
  tag: u8,
  body: &'a [u8],
}

fn inline_to_sort_items(
  elems: Vec<Vec<u8>>,
  plan: &SortPlan<'_>,
  work_bytes: &mut usize,
) -> Result<Vec<SortItem>> {
  let (start, end) = if plan.dont_sort {
    limit_window(elems.len(), plan.limit)
  } else {
    (0, elems.len())
  };
  let mut out = Vec::with_capacity(end.saturating_sub(start));
  for elem in elems
    .into_iter()
    .skip(start)
    .take(end.saturating_sub(start))
  {
    add_work_bytes(work_bytes, elem.len())?;
    out.push(SortItem {
      elem,
      weight: SortWeight::None,
    });
  }
  Ok(out)
}

fn advance_cursor(batch: &KvBatch, end: &[u8]) -> Result<Vec<u8>> {
  let last = batch
    .iter()
    .last()
    .map(|(k, _)| k)
    .ok_or(Failure::Storage)?;
  // Append 0x00 so prefix-overlapping members like `a\0` are never skipped.
  let mut next = last.to_vec();
  next.push(0);
  if !end.is_empty() && next.as_slice() >= end {
    return Err(Failure::Storage);
  }
  Ok(next)
}

async fn load_list_items<K: KvStore>(
  batch: &Batch<'_, K>,
  k: &[u8],
  head: &ListHead,
  slice: Option<(usize, usize)>,
  work_bytes: &mut usize,
) -> Result<Vec<SortItem>> {
  let (start, end) = match slice {
    Some((s, e)) => {
      if s >= e {
        return Ok(Vec::new());
      }
      if e > SORT_MAX_ITEMS || e - s > SORT_MAX_ITEMS {
        return Err(LIMIT_EXCEEDED);
      }
      (s, e)
    }
    None => {
      check_items_limit(head.len)?;
      let len = usize::try_from(head.len).map_err(|_| Failure::Storage)?;
      (0, len)
    }
  };
  let mut out = Vec::with_capacity((end - start).min(64));
  let mut offset = 0_usize;
  let mut idx = head.head_chunk;
  while offset < end {
    if idx > head.tail_chunk {
      return Err(Failure::Storage);
    }
    let (items, _) = batch.load_list_chunk(k, head.instance, idx).await?;
    let chunk_end = offset.checked_add(items.len()).ok_or(Failure::Storage)?;
    if chunk_end as u64 > head.len {
      return Err(Failure::Storage);
    }
    if chunk_end > start {
      let lo = start.saturating_sub(offset);
      let hi = end.min(chunk_end) - offset;
      for elem in items.into_iter().skip(lo).take(hi - lo) {
        add_work_bytes(work_bytes, elem.len())?;
        out.push(SortItem {
          elem,
          weight: SortWeight::None,
        });
      }
    }
    offset = chunk_end;
    if offset as u64 == head.len && idx != head.tail_chunk {
      return Err(Failure::Storage);
    }
    if offset >= end {
      break;
    }
    idx = idx.checked_add(1).ok_or(Failure::Storage)?;
  }
  if slice.is_none() && out.len() as u64 != head.len {
    return Err(Failure::Storage);
  }
  Ok(out)
}

async fn load_indexed_items<K: KvStore>(
  batch: &Batch<'_, K>,
  spec: ScanSpec<'_>,
  work_bytes: &mut usize,
) -> Result<Vec<SortItem>> {
  let (start, end) = match spec.slice {
    Some((s, e)) => {
      if s >= e {
        return Ok(Vec::new());
      }
      if e > SORT_MAX_ITEMS || e - s > SORT_MAX_ITEMS {
        return Err(LIMIT_EXCEEDED);
      }
      (s, e)
    }
    None => {
      check_items_limit(spec.len)?;
      let len = usize::try_from(spec.len).map_err(|_| Failure::Storage)?;
      (0, len)
    }
  };
  let tag = match spec.kind {
    ScanKind::Set => SET_SUBKEY_TAG,
    ScanKind::Zset => ZSET_SCORE_TAG,
  };
  let prefix = instance_subkey_prefix(spec.key, tag, spec.instance);
  let scan_end = prefix_end(&prefix);
  let mut cursor = prefix.clone();
  let mut kv_batch = KvBatch::new();
  let mut out = Vec::with_capacity((end - start).min(64));
  let mut seen = 0_usize;
  while seen < end {
    let remaining = end.checked_sub(seen).ok_or(Failure::Storage)?;
    let page_limit = remaining.min(SORT_PAGE_LIMIT);
    let status = batch
      .txn
      .scan_into(
        &KeyRange::forward(cursor, scan_end.clone(), page_limit),
        &mut kv_batch,
        None,
      )
      .await?;
    for (raw_key, _) in kv_batch.iter() {
      let member = match spec.kind {
        ScanKind::Set => raw_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Failure::Storage)?,
        ScanKind::Zset => parse_score_subkey(&prefix, raw_key)?.1,
      };
      if seen >= start && seen < end {
        add_work_bytes(work_bytes, member.len())?;
        out.push(SortItem {
          elem: member.to_vec(),
          weight: SortWeight::None,
        });
      }
      seen = seen.checked_add(1).ok_or(Failure::Storage)?;
      if seen > end {
        return Err(Failure::Storage);
      }
    }
    match status {
      ScanStatus::Exhausted => {
        if spec.slice.is_none() && seen as u64 != spec.len {
          return Err(Failure::Storage);
        }
        break;
      }
      ScanStatus::More(_) => {
        if seen == end {
          break;
        }
        cursor = advance_cursor(&kv_batch, &scan_end)?;
      }
    }
  }
  if spec.slice.is_none() && out.len() as u64 != spec.len {
    return Err(Failure::Storage);
  }
  Ok(out)
}

async fn fetch_hash_fields<K: KvStore>(
  batch: &Batch<'_, K>,
  pending: &[KeyFieldPair],
  out: &mut LookupMap,
  work_bytes: &mut usize,
) -> Result<()> {
  for chunk in pending.chunks(SORT_BATCH_LIMIT) {
    let refs: Vec<&[u8]> = chunk.iter().map(|(_, subkey)| subkey.as_slice()).collect();
    let vals = batch.txn.batch_get(&refs, None).await?;
    if vals.len() != chunk.len() {
      return Err(Failure::Storage);
    }
    for ((elem, _), val) in chunk.iter().zip(vals) {
      if let Some(bytes) = val {
        add_work_bytes(work_bytes, bytes.len())?;
        out.insert(elem.clone(), Some(bytes));
      } else {
        out.insert(elem.clone(), None);
      }
    }
  }
  Ok(())
}

async fn fetch_pattern_values<K: KvStore>(
  batch: &Batch<'_, K>,
  access: &Access,
  pat: PatternKey<'_>,
  items: &[SortItem],
  work_bytes: &mut usize,
) -> Result<HashMap<Vec<u8>, Option<Vec<u8>>>> {
  let mut seen: HashSet<&[u8]> = HashSet::with_capacity(items.len());
  let mut unique: Vec<KeyFieldPair> = Vec::with_capacity(items.len());
  // Authorize every dynamic external key before issuing any batch read.
  for item in items {
    let elem = item.elem.as_slice();
    if seen.insert(elem) {
      let raw_key = expand_key(pat, elem)?;
      access.check(&raw_key, false)?;
      unique.push((elem.to_vec(), key(batch.head, &raw_key)));
    }
  }
  let mut out: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::with_capacity(unique.len());
  let mut hash_pending = Vec::new();
  for chunk in unique.chunks(SORT_BATCH_LIMIT) {
    let refs: Vec<&[u8]> = chunk.iter().map(|(_, mk)| mk.as_slice()).collect();
    let raws = batch.txn.batch_get(&refs, None).await?;
    if raws.len() != chunk.len() {
      return Err(Failure::Storage);
    }
    for ((elem, mk), raw) in chunk.iter().zip(raws) {
      let Some(raw) = raw else {
        out.insert(elem.clone(), None);
        continue;
      };
      let (expiry, tag, body) = split(&raw)?;
      if expiry != 0 && expiry <= batch.now {
        out.insert(elem.clone(), None);
        continue;
      }
      match pat.hash_field {
        None => {
          if tag != TAG_STRING {
            out.insert(elem.clone(), None);
          } else {
            add_work_bytes(work_bytes, body.len())?;
            out.insert(elem.clone(), Some(body.to_vec()));
          }
        }
        Some(field) => {
          if tag != TAG_HASH {
            out.insert(elem.clone(), None);
          } else if body.first().copied() == Some(ENC_INLINE) {
            if let Some(val) = inline_hash_get(body, field)? {
              add_work_bytes(work_bytes, val.len())?;
              out.insert(elem.clone(), Some(val.to_vec()));
            } else {
              out.insert(elem.clone(), None);
            }
          } else {
            let (instance, _) = decode_instance_head(body)?;
            let subkey = instance_subkey(mk, HASH_SUBKEY_TAG, instance, field);
            hash_pending.push((elem.clone(), subkey));
          }
        }
      }
    }
  }
  if !hash_pending.is_empty() {
    fetch_hash_fields(batch, &hash_pending, &mut out, work_bytes).await?;
  }
  Ok(out)
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Executes `SORT` or `SORT_RO` against a consistent transaction snapshot.
  pub(super) async fn sort_cmd(
    &mut self,
    access: &Access,
    cmd: SortCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    let plan = parse_sort_plan(cmd, args)?;
    access.check(plan.source, false)?;
    if let Some(dest) = plan.store {
      access.check(dest, true)?;
    }
    let src_key = key(self.head, plan.source);
    let Some(raw) = self.txn.get(&src_key, None).await? else {
      return self.finish_empty_sort(plan.store).await;
    };
    let (expiry, tag, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return self.finish_empty_sort(plan.store).await;
    }
    let mut work_bytes = 0_usize;
    let mut items = self
      .load_sort_source(
        SortSource {
          key: &src_key,
          expiry,
          tag,
          body,
        },
        &plan,
        &mut work_bytes,
      )
      .await?;
    if items.is_empty() {
      return self.finish_empty_sort(plan.store).await;
    }
    let (start, end) = if plan.dont_sort {
      (0, items.len())
    } else {
      self
        .assign_weights(access, &plan, &mut items, &mut work_bytes)
        .await?;
      items.sort_by(|a, b| cmp_sort_items(a, b, plan.alpha, plan.desc));
      limit_window(items.len(), plan.limit)
    };
    let selected = &items[start..end];
    if selected.is_empty() {
      return self.finish_empty_sort(plan.store).await;
    }
    self
      .emit_sort_output(access, &plan, selected, &mut work_bytes)
      .await
  }

  async fn finish_empty_sort(&mut self, store: Option<&[u8]>) -> Result<Reply> {
    let Some(dest) = store else {
      return Ok(Reply::Array(Vec::new()));
    };
    let dest_key = key(self.head, dest);
    if let Some(raw) = self.txn.get(&dest_key, None).await?
      && let (expiry, ..) = split(&raw)?
      && (expiry == 0 || expiry > self.now)
    {
      self.delete_main_key(dest_key, expiry)?;
    }
    Ok(Reply::Integer(0))
  }

  async fn load_sort_source(
    &self,
    src: SortSource<'_>,
    plan: &SortPlan<'_>,
    work_bytes: &mut usize,
  ) -> Result<Vec<SortItem>> {
    match src.tag {
      TAG_LIST => {
        if src.body.first().copied() == Some(ENC_INLINE) {
          let elems = decode_inline_list(src.body)?;
          return inline_to_sort_items(elems, plan, work_bytes);
        }
        let head = decode_list_head(src.expiry, src.body)?;
        let slice = if plan.dont_sort {
          let len = usize::try_from(head.len).map_err(|_| LIMIT_EXCEEDED)?;
          Some(limit_window(len, plan.limit))
        } else {
          None
        };
        load_list_items(self, src.key, &head, slice, work_bytes).await
      }
      TAG_SET | TAG_ZSET => {
        if src.body.first().copied() == Some(ENC_INLINE) {
          let elems = if src.tag == TAG_SET {
            decode_inline_set(src.body)?
          } else {
            decode_inline_zset(src.body)?
              .into_iter()
              .map(|(member, _)| member)
              .collect()
          };
          return inline_to_sort_items(elems, plan, work_bytes);
        }
        let (instance, len) = decode_instance_head(src.body)?;
        if len == 0 {
          return Ok(Vec::new());
        }
        let slice = if plan.dont_sort {
          let total = usize::try_from(len).map_err(|_| LIMIT_EXCEEDED)?;
          Some(limit_window(total, plan.limit))
        } else {
          None
        };
        let kind = if src.tag == TAG_SET {
          ScanKind::Set
        } else {
          ScanKind::Zset
        };
        load_indexed_items(
          self,
          ScanSpec {
            key: src.key,
            instance,
            len,
            kind,
            slice,
          },
          work_bytes,
        )
        .await
      }
      _ => Err(WRONGTYPE),
    }
  }

  async fn assign_weights(
    &self,
    access: &Access,
    plan: &SortPlan<'_>,
    items: &mut [SortItem],
    work_bytes: &mut usize,
  ) -> Result<()> {
    match plan.by {
      Some(SortPattern::Key(pat)) => {
        let values = fetch_pattern_values(self, access, pat, items, work_bytes).await?;
        for item in items {
          let found = values.get(item.elem.as_slice()).cloned().flatten();
          item.weight = if plan.alpha {
            if let Some(ref bytes) = found {
              add_work_bytes(work_bytes, bytes.len())?;
            }
            SortWeight::ExternalAlpha(found)
          } else {
            let score = match found {
              Some(raw) => float(&raw).map_err(|_| SCORE_CONVERT)?,
              None => 0.0,
            };
            SortWeight::Numeric(score)
          };
        }
      }
      Some(SortPattern::Constant | SortPattern::SelfElem) => {}
      None => {
        if !plan.alpha {
          for item in items {
            let score = float(&item.elem).map_err(|_| SCORE_CONVERT)?;
            item.weight = SortWeight::Numeric(score);
          }
        }
      }
    }
    Ok(())
  }

  async fn emit_sort_output(
    &mut self,
    access: &Access,
    plan: &SortPlan<'_>,
    selected: &[SortItem],
    work_bytes: &mut usize,
  ) -> Result<Reply> {
    let get_count = if plan.gets.is_empty() {
      1
    } else {
      plan.gets.len()
    };
    let out_len = selected
      .len()
      .checked_mul(get_count)
      .ok_or(LIMIT_EXCEEDED)?;
    if out_len > SORT_MAX_OUTPUT_ITEMS {
      return Err(LIMIT_EXCEEDED);
    }
    if plan.gets.is_empty() {
      let mut out = Vec::with_capacity(selected.len());
      for item in selected {
        add_work_bytes(work_bytes, item.elem.len())?;
        out.push(item.elem.clone());
      }
      if let Some(dest) = plan.store {
        return self.write_sort_dest(dest, &out).await;
      }
      return Ok(Reply::Array(out.into_iter().map(Reply::Bulk).collect()));
    }
    // Fail fast across every GET pattern before reading any external keys.
    check_get_access(access, &plan.gets, selected)?;
    let mut fetched = Vec::with_capacity(plan.gets.len());
    for pat in &plan.gets {
      let map = match *pat {
        SortPattern::Key(spec) => {
          Some(fetch_pattern_values(self, access, spec, selected, work_bytes).await?)
        }
        SortPattern::SelfElem | SortPattern::Constant => None,
      };
      fetched.push(map);
    }
    if let Some(dest) = plan.store {
      let mut stored = Vec::with_capacity(out_len);
      for item in selected {
        for (pat, map) in plan.gets.iter().zip(&fetched) {
          let bytes = resolve_get_value(*pat, map.as_ref(), &item.elem).unwrap_or_default();
          add_work_bytes(work_bytes, bytes.len())?;
          stored.push(bytes);
        }
      }
      return self.write_sort_dest(dest, &stored).await;
    }
    let mut replies = Vec::with_capacity(out_len);
    for item in selected {
      for (pat, map) in plan.gets.iter().zip(&fetched) {
        match resolve_get_value(*pat, map.as_ref(), &item.elem) {
          Some(bytes) => {
            add_work_bytes(work_bytes, bytes.len())?;
            replies.push(Reply::Bulk(bytes));
          }
          None => replies.push(Reply::NullBulk),
        }
      }
    }
    Ok(Reply::Array(replies))
  }

  async fn write_sort_dest(&mut self, dest: &[u8], stored: &[Vec<u8>]) -> Result<Reply> {
    if stored.is_empty() {
      return self.finish_empty_sort(Some(dest)).await;
    }
    let dest_key = key(self.head, dest);
    self.clear_existing_expire_index(&dest_key).await?;
    put_list_snapshot(self, dest_key, stored, 0).await?;
    count_reply(stored.len())
  }
}

fn resolve_get_value(
  pat: SortPattern<'_>,
  map: Option<&LookupMap>,
  elem: &[u8],
) -> Option<Vec<u8>> {
  match pat {
    SortPattern::SelfElem => Some(elem.to_vec()),
    SortPattern::Constant => None,
    SortPattern::Key(_) => map?.get(elem)?.clone(),
  }
}
