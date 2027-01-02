//! Source decoding, paginated scanning, presence/score filtering, and output writing for ZSet algebra.

use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;

use super::{
  parse::{OutputKind, normalize_score},
  parse_score_subkey,
};
use crate::storage::{
  Batch, Failure, InstanceHead, Result, TAG_SET, TAG_ZSET, WRONGTYPE, count_reply,
  decode_instance_head,
  inline_pack::{ENC_INLINE, decode_inline_set, decode_inline_zset},
  instance_subkey, instance_subkey_prefix, key, prefix_end,
  set::SET_SUBKEY_TAG,
  split,
  zset::{ZSET_MEMBER_TAG, ZSET_SCORE_TAG, decode_score_val},
};

/// Upper bound on keys fetched in one `batch_get` call.
pub(super) const MEMBER_BATCH_LIMIT: usize = 1024;
/// Upper bound on subkeys requested per scan page.
pub(super) const ZALG_PAGE_LIMIT: usize = 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SourceKind {
  Set,
  Zset,
}

pub(super) enum SourceData {
  Inline(Vec<(Vec<u8>, f64)>),
  Outline(InstanceHead),
}

pub(super) struct SourceRef {
  pub(super) key: Vec<u8>,
  pub(super) kind: SourceKind,
  pub(super) data: SourceData,
}

impl SourceRef {
  pub(super) fn len(&self) -> u64 {
    match &self.data {
      SourceData::Inline(items) => items.len() as u64,
      SourceData::Outline(head) => head.len,
    }
  }
}

pub(super) struct LoadedSources {
  pub(super) unique: Vec<SourceRef>,
  pub(super) inputs: Vec<(usize, f64)>,
  pub(super) first_missing: bool,
  pub(super) first_repeated: bool,
  pub(super) has_empty: bool,
  pub(super) dest_exists: Option<bool>,
}

pub(super) struct InterCandidate {
  pub(super) member: Vec<u8>,
  pub(super) scores: Vec<f64>,
}

pub(super) enum SourceScanner<'a> {
  Inline {
    items: &'a [(Vec<u8>, f64)],
    pos: usize,
    done: bool,
  },
  Outline {
    kind: SourceKind,
    prefix: Vec<u8>,
    end: Vec<u8>,
    cursor: Vec<u8>,
    expected: usize,
    seen: usize,
    done: bool,
  },
}

impl<'a> SourceScanner<'a> {
  pub(super) fn new(source: &'a SourceRef) -> Result<Self> {
    match &source.data {
      SourceData::Inline(items) => Ok(Self::Inline {
        items,
        pos: 0,
        done: items.is_empty(),
      }),
      SourceData::Outline(head) => {
        let expected = usize::try_from(head.len).map_err(|_| Failure::Storage)?;
        let tag = match source.kind {
          SourceKind::Set => SET_SUBKEY_TAG,
          SourceKind::Zset => ZSET_SCORE_TAG,
        };
        let prefix = instance_subkey_prefix(&source.key, tag, head.instance);
        let end = prefix_end(&prefix);
        let cursor = prefix.clone();
        Ok(Self::Outline {
          kind: source.kind,
          prefix,
          end,
          cursor,
          expected,
          seen: 0,
          done: expected == 0,
        })
      }
    }
  }

  pub(super) fn is_done(&self) -> bool {
    match self {
      Self::Inline { done, .. } | Self::Outline { done, .. } => *done,
    }
  }

  pub(super) async fn next_page<K: KvStore>(
    &mut self,
    txn: &K::Txn,
    page_limit: usize,
    batch: &mut KvBatch,
  ) -> Result<Vec<(Vec<u8>, f64)>> {
    if self.is_done() || page_limit == 0 {
      return Ok(Vec::new());
    }
    match self {
      Self::Inline { items, pos, done } => {
        let end = (*pos).saturating_add(page_limit).min(items.len());
        let page = items[*pos..end].to_vec();
        *pos = end;
        if *pos >= items.len() {
          *done = true;
        }
        Ok(page)
      }
      Self::Outline {
        kind,
        prefix,
        end,
        cursor,
        expected,
        seen,
        done,
      } => {
        let remaining = (*expected).checked_sub(*seen).ok_or(Failure::Storage)?;
        let limit = remaining.min(page_limit);
        let status = txn
          .scan_into(
            &KeyRange::forward(cursor.clone(), end.clone(), limit),
            batch,
            None,
          )
          .await?;
        let mut page = Vec::with_capacity(batch.len());
        for (subkey, _) in batch.iter() {
          match *kind {
            SourceKind::Set => {
              let member = subkey
                .strip_prefix(prefix.as_slice())
                .ok_or(Failure::Storage)?;
              page.push((member.to_vec(), 1.0));
            }
            SourceKind::Zset => {
              let (score, member) = parse_score_subkey(prefix, subkey)?;
              page.push((member.to_vec(), score));
            }
          }
        }
        *seen = (*seen).checked_add(page.len()).ok_or(Failure::Storage)?;
        if *seen > *expected {
          return Err(Failure::Storage);
        }
        match status {
          ScanStatus::Exhausted => {
            if *seen != *expected {
              return Err(Failure::Storage);
            }
            *done = true;
          }
          ScanStatus::More(_) => {
            if *seen == *expected {
              return Err(Failure::Storage);
            }
            let last = batch
              .iter()
              .last()
              .map(|(subkey, _)| subkey)
              .ok_or(Failure::Storage)?;
            // Append 0x00 so prefix-overlapping members like `a\0` are never skipped.
            let mut next = last.to_vec();
            next.push(0);
            if !end.is_empty() && next >= *end {
              return Err(Failure::Storage);
            }
            *cursor = next;
          }
        }
        Ok(page)
      }
    }
  }
}

pub(super) fn decode_live_source(
  raw: Option<&[u8]>,
  now: u64,
) -> Result<Option<(SourceKind, SourceData)>> {
  let Some(raw) = raw else {
    return Ok(None);
  };
  let (expiry, tag, body) = split(raw)?;
  if expiry != 0 && expiry <= now {
    return Ok(None);
  }
  let kind = match tag {
    TAG_SET => SourceKind::Set,
    TAG_ZSET => SourceKind::Zset,
    _ => return Err(WRONGTYPE),
  };
  if body.first().copied() == Some(ENC_INLINE) {
    let items = match kind {
      SourceKind::Set => decode_inline_set(body)?
        .into_iter()
        .map(|member| (member, 1.0))
        .collect(),
      SourceKind::Zset => decode_inline_zset(body)?,
    };
    if items.is_empty() {
      return Ok(None);
    }
    return Ok(Some((kind, SourceData::Inline(items))));
  }
  let (instance, len) = decode_instance_head(body)?;
  if len == 0 {
    return Ok(None);
  }
  Ok(Some((
    kind,
    SourceData::Outline(InstanceHead {
      expiry,
      instance,
      len,
      has_field_ttl: false,
    }),
  )))
}

fn member_subkey(source: &SourceRef, head: &InstanceHead, member: &[u8]) -> Vec<u8> {
  let tag = match source.kind {
    SourceKind::Set => SET_SUBKEY_TAG,
    SourceKind::Zset => ZSET_MEMBER_TAG,
  };
  instance_subkey(&source.key, tag, head.instance, member)
}

/// Filters `candidates` in place by membership presence in `other`.
pub(super) async fn filter_by_presence<K: KvStore, T>(
  txn: &K::Txn,
  other: &SourceRef,
  candidates: &mut Vec<T>,
  keep_present: bool,
  member_of: impl Fn(&T) -> &[u8],
) -> Result<()> {
  if candidates.is_empty() {
    return Ok(());
  }
  let other_head = match &other.data {
    SourceData::Inline(items) => {
      candidates.retain(|item| {
        let member = member_of(item);
        items.iter().any(|(m, _)| m.as_slice() == member) == keep_present
      });
      return Ok(());
    }
    SourceData::Outline(head) => head,
  };
  let mut write_idx = 0_usize;
  let mut chunk_start = 0_usize;
  let mut subkeys = Vec::with_capacity(candidates.len().min(MEMBER_BATCH_LIMIT));
  while chunk_start < candidates.len() {
    let chunk_end = (chunk_start + MEMBER_BATCH_LIMIT).min(candidates.len());
    subkeys.clear();
    for item in &candidates[chunk_start..chunk_end] {
      subkeys.push(member_subkey(other, other_head, member_of(item)));
    }
    let refs: Vec<&[u8]> = subkeys.iter().map(Vec::as_slice).collect();
    let found = txn.batch_get(&refs, None).await?;
    if found.len() != subkeys.len() {
      return Err(Failure::Storage);
    }
    for (idx, exists) in found.into_iter().enumerate() {
      if exists.is_some() == keep_present {
        let src_idx = chunk_start + idx;
        if write_idx != src_idx {
          candidates.swap(write_idx, src_idx);
        }
        write_idx += 1;
      }
    }
    chunk_start = chunk_end;
  }
  candidates.truncate(write_idx);
  Ok(())
}

/// Filters `candidates` in place to members present in `other`, recording their scores.
pub(super) async fn filter_by_score<K: KvStore>(
  txn: &K::Txn,
  other: &SourceRef,
  other_idx: usize,
  candidates: &mut Vec<InterCandidate>,
) -> Result<()> {
  if candidates.is_empty() {
    return Ok(());
  }
  let other_head = match &other.data {
    SourceData::Inline(items) => {
      let mut write_idx = 0_usize;
      for src_idx in 0..candidates.len() {
        let Some(&(_, score)) = items
          .iter()
          .find(|(m, _)| m.as_slice() == candidates[src_idx].member.as_slice())
        else {
          continue;
        };
        let slot = candidates[src_idx]
          .scores
          .get_mut(other_idx)
          .ok_or(Failure::Storage)?;
        *slot = match other.kind {
          SourceKind::Set => 1.0,
          SourceKind::Zset => score,
        };
        if write_idx != src_idx {
          candidates.swap(write_idx, src_idx);
        }
        write_idx += 1;
      }
      candidates.truncate(write_idx);
      return Ok(());
    }
    SourceData::Outline(head) => head,
  };
  let mut write_idx = 0_usize;
  let mut chunk_start = 0_usize;
  let mut subkeys = Vec::with_capacity(candidates.len().min(MEMBER_BATCH_LIMIT));
  while chunk_start < candidates.len() {
    let chunk_end = (chunk_start + MEMBER_BATCH_LIMIT).min(candidates.len());
    subkeys.clear();
    for item in &candidates[chunk_start..chunk_end] {
      subkeys.push(member_subkey(other, other_head, &item.member));
    }
    let refs: Vec<&[u8]> = subkeys.iter().map(Vec::as_slice).collect();
    let found = txn.batch_get(&refs, None).await?;
    if found.len() != subkeys.len() {
      return Err(Failure::Storage);
    }
    for (idx, raw) in found.into_iter().enumerate() {
      let Some(raw) = raw else {
        continue;
      };
      let score = match other.kind {
        SourceKind::Set => 1.0,
        SourceKind::Zset => decode_score_val(&raw)?,
      };
      let src_idx = chunk_start + idx;
      let slot = candidates[src_idx]
        .scores
        .get_mut(other_idx)
        .ok_or(Failure::Storage)?;
      *slot = score;
      if write_idx != src_idx {
        candidates.swap(write_idx, src_idx);
      }
      write_idx += 1;
    }
    chunk_start = chunk_end;
  }
  candidates.truncate(write_idx);
  Ok(())
}

fn format_entries(entries: Vec<(Vec<u8>, f64)>, withscores: bool) -> Reply {
  if withscores {
    return Reply::Pairs(
      entries
        .into_iter()
        .map(|(member, score)| (Reply::Bulk(member), Reply::Double(normalize_score(score))))
        .collect(),
    );
  }
  Reply::Array(
    entries
      .into_iter()
      .map(|(member, _)| Reply::Bulk(member))
      .collect(),
  )
}

pub(super) async fn finish_empty<K: KvStore>(
  kind: OutputKind<'_>,
  dest_exists: Option<bool>,
  batch: &mut Batch<'_, K>,
) -> Result<Reply> {
  match kind {
    OutputKind::Collect { .. } => Ok(Reply::Array(Vec::new())),
    OutputKind::Count { .. } => Ok(Reply::Integer(0)),
    OutputKind::Store { dest } => {
      let dest_key = key(batch.head, dest);
      let should_delete = match dest_exists {
        Some(exists) => exists,
        None => batch.txn.get(&dest_key, None).await?.is_some(),
      };
      if should_delete {
        batch.delete_existing_main_key(dest_key).await?;
      }
      Ok(Reply::Integer(0))
    }
  }
}

pub(super) async fn finish_entries<K: KvStore>(
  kind: OutputKind<'_>,
  entries: Vec<(Vec<u8>, f64)>,
  loaded: &LoadedSources,
  batch: &mut Batch<'_, K>,
) -> Result<Reply> {
  if entries.is_empty() {
    return finish_empty(kind, loaded.dest_exists, batch).await;
  }
  match kind {
    OutputKind::Collect { withscores } => Ok(format_entries(entries, withscores)),
    OutputKind::Count { .. } => Ok(Reply::Integer(
      i64::try_from(entries.len()).map_err(|_| Failure::Storage)?,
    )),
    OutputKind::Store { dest } => {
      let dest_key = key(batch.head, dest);
      let count = entries.len();
      batch.clear_existing_expire_index(&dest_key).await?;
      batch.save_zset_items(dest_key, 0, entries)?;
      count_reply(count)
    }
  }
}
