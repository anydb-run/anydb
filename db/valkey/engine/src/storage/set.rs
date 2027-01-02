//! Member-keyed set storage and command execution inside one transaction.
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use ihash::{HashSet, HashSetExt};

use super::{
  Batch, Failure, InstanceHead, Result, SYNTAX, TAG_SET,
  collection::SetCmd,
  count_reply,
  expire_index::IndexTarget,
  inline_pack::{INLINE_MAX_LEN, try_encode_inline_set},
  inline_state::SetState,
  instance_subkey, instance_subkey_prefix, pack_tag, prefix_end,
};

/// Domain byte separating set member subkeys from ordinary user keys.
pub(super) const SET_SUBKEY_TAG: u8 = b'S';
/// Upper bound on member subkeys fetched in one `batch_get` call.
const MEMBER_BATCH_LIMIT: usize = 1024;
/// Upper bound on member subkeys requested per `SMEMBERS` scan page.
const SMEMBERS_PAGE_LIMIT: usize = 1024;

fn dedup_bytes<'a>(items: impl IntoIterator<Item = &'a [u8]>) -> Vec<&'a [u8]> {
  let iter = items.into_iter();
  let (lower, _) = iter.size_hint();
  let mut seen = HashSet::with_capacity(lower);
  let mut unique = Vec::with_capacity(lower);
  for member in iter {
    if seen.insert(member) {
      unique.push(member);
    }
  }
  unique
}

fn fill_subkey_chunk<'a>(
  chunk: &mut Vec<Vec<u8>>,
  iter: &mut impl Iterator<Item = &'a [u8]>,
  key: &[u8],
  instance: u128,
) {
  chunk.clear();
  for member in iter.take(MEMBER_BATCH_LIMIT) {
    chunk.push(instance_subkey(key, SET_SUBKEY_TAG, instance, member));
  }
}

async fn batch_get_chunk<K: KvStore>(
  txn: &K::Txn,
  chunk: &[Vec<u8>],
) -> Result<Vec<Option<Vec<u8>>>> {
  let refs: Vec<&[u8]> = chunk.iter().map(Vec::as_slice).collect();
  let found = txn.batch_get(&refs, None).await?;
  if found.len() != chunk.len() {
    return Err(Failure::Storage);
  }
  Ok(found)
}

/// Writes one snapshot set entry as an instance header plus member subkeys.
pub(super) async fn put_set_snapshot<K: KvStore>(
  batch: &mut Batch<'_, K>,
  k: Vec<u8>,
  member_li: &[Vec<u8>],
  expiry: u64,
) -> Result<bool> {
  if member_li.is_empty() {
    return Ok(false);
  }
  let members = dedup_bytes(member_li.iter().map(Vec::as_slice));
  if members.len() <= INLINE_MAX_LEN {
    let mut sorted = members.clone();
    sorted.sort_unstable();
    if let Some(encoded) = try_encode_inline_set(sorted.len(), sorted.iter().copied())? {
      batch.put_expire_index(&k, expiry, IndexTarget::Inline { tag: TAG_SET })?;
      batch.put(k, pack_tag(TAG_SET, &encoded, expiry))?;
      return Ok(true);
    }
  }
  let instance = batch.next_instance_id()?;
  let mut len = 0_u64;
  for member in members {
    let subkey = instance_subkey(&k, SET_SUBKEY_TAG, instance, member);
    batch.put(subkey, Vec::new())?;
    len = len.checked_add(1).ok_or(Failure::Storage)?;
  }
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
      tag: TAG_SET,
      instance,
    },
  )?;
  batch.put_instance_head(k, TAG_SET, &head)?;
  Ok(true)
}

impl<'a, K: KvStore> Batch<'a, K> {
  pub(super) async fn set(
    &mut self,
    cmd: SetCmd,
    k: Vec<u8>,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    match cmd {
      SetCmd::Sadd => {
        let state = self.load_set_state(&k).await?;
        self.set_add(state, k, args).await
      }
      SetCmd::Srem => {
        let state = self.load_set_state(&k).await?;
        self.set_rem(state, k, args).await
      }
      SetCmd::Scard => {
        if args.len() != 1 {
          return Err(SYNTAX);
        }
        let state = self.load_set_state(&k).await?;
        let len = match state {
          None => 0,
          Some(SetState::Inline { members, .. }) => members.len(),
          Some(SetState::Outline(head)) => {
            usize::try_from(head.len).map_err(|_| Failure::Storage)?
          }
        };
        count_reply(len)
      }
      SetCmd::Sismember => self.set_ismember(&k, args).await,
      SetCmd::Smembers => {
        if args.len() != 1 {
          return Err(SYNTAX);
        }
        let state = self.load_set_state(&k).await?;
        self.set_members(state, &k).await
      }
    }
  }

  async fn set_add(
    &mut self,
    state: Option<SetState>,
    k: Vec<u8>,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    if args.len() < 2 {
      return Err(SYNTAX);
    }
    let members = dedup_bytes(args[1..].iter().map(CmdArg::as_bytes));
    let mut head = match state {
      None => {
        if members.len() <= INLINE_MAX_LEN {
          let mut sorted = members.clone();
          sorted.sort_unstable();
          if let Some(encoded) = try_encode_inline_set(sorted.len(), sorted.iter().copied())? {
            self.put(k, pack_tag(TAG_SET, &encoded, 0))?;
            return count_reply(sorted.len());
          }
        }
        let head = InstanceHead {
          expiry: 0,
          instance: self.next_instance_id()?,
          len: u64::try_from(members.len()).map_err(|_| Failure::Storage)?,
          has_field_ttl: false,
        };
        // A fresh random instance id cannot have existing member subkeys.
        for member in members {
          let subkey = instance_subkey(&k, SET_SUBKEY_TAG, head.instance, member);
          self.put(subkey, Vec::new())?;
        }
        self.put_instance_head(k, TAG_SET, &head)?;
        return count_reply(usize::try_from(head.len).map_err(|_| Failure::Storage)?);
      }
      Some(SetState::Inline {
        expiry,
        members: mut existing,
      }) => {
        let mut added = 0_usize;
        for member in members {
          if let Err(idx) = existing.binary_search_by(|m| m.as_slice().cmp(member)) {
            existing.insert(idx, member.to_vec());
            added = added.checked_add(1).ok_or(Failure::Storage)?;
          }
        }
        if added > 0 {
          self.save_set_members(k, expiry, existing)?;
        }
        return count_reply(added);
      }
      Some(SetState::Outline(head)) => head,
    };
    let mut added = 0_u64;
    let mut iter = members.into_iter();
    let mut chunk = Vec::with_capacity(iter.len().min(MEMBER_BATCH_LIMIT));
    loop {
      fill_subkey_chunk(&mut chunk, &mut iter, &k, head.instance);
      if chunk.is_empty() {
        break;
      }
      let found = batch_get_chunk::<K>(&self.txn, &chunk).await?;
      for (subkey, existing) in chunk.drain(..).zip(found) {
        if existing.is_none() {
          self.put(subkey, Vec::new())?;
          head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
          added = added.checked_add(1).ok_or(Failure::Storage)?;
        }
      }
    }
    if added > 0 {
      self.put_instance_head(k, TAG_SET, &head)?;
    }
    count_reply(usize::try_from(added).map_err(|_| Failure::Storage)?)
  }

  async fn set_rem(
    &mut self,
    state: Option<SetState>,
    k: Vec<u8>,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    if args.len() < 2 {
      return Err(SYNTAX);
    }
    let mut head = match state {
      None => return Ok(Reply::Integer(0)),
      Some(SetState::Inline {
        expiry,
        mut members,
      }) => {
        let mut removed = 0_usize;
        for arg in &args[1..] {
          if let Ok(idx) = members.binary_search_by(|m| m.as_slice().cmp(arg.as_bytes())) {
            members.remove(idx);
            removed = removed.checked_add(1).ok_or(Failure::Storage)?;
          }
        }
        if removed > 0 {
          self.save_set_members(k, expiry, members)?;
        }
        return count_reply(removed);
      }
      Some(SetState::Outline(head)) => head,
    };
    let members = dedup_bytes(args[1..].iter().map(CmdArg::as_bytes));
    let mut removed = 0_u64;
    let mut iter = members.into_iter();
    let mut chunk = Vec::with_capacity(iter.len().min(MEMBER_BATCH_LIMIT));
    loop {
      fill_subkey_chunk(&mut chunk, &mut iter, &k, head.instance);
      if chunk.is_empty() {
        break;
      }
      let found = batch_get_chunk::<K>(&self.txn, &chunk).await?;
      for (subkey, existing) in chunk.drain(..).zip(found) {
        if existing.is_some() {
          self.delete(subkey)?;
          head.len = head.len.checked_sub(1).ok_or(Failure::Storage)?;
          removed = removed.checked_add(1).ok_or(Failure::Storage)?;
        }
      }
    }
    if removed == 0 {
      return Ok(Reply::Integer(0));
    }
    if head.len == 0 {
      self.delete_expire_index(&k, head.expiry)?;
      self.delete(k)?;
    } else {
      self.put_instance_head(k, TAG_SET, &head)?;
    }
    count_reply(usize::try_from(removed).map_err(|_| Failure::Storage)?)
  }

  async fn set_members(&self, state: Option<SetState>, k: &[u8]) -> Result<Reply> {
    let head = match state {
      None => return Ok(Reply::Set(Vec::new())),
      Some(SetState::Inline { members, .. }) => {
        return Ok(Reply::Set(members.into_iter().map(Reply::Bulk).collect()));
      }
      Some(SetState::Outline(head)) => head,
    };
    let limit = usize::try_from(head.len).map_err(|_| Failure::Storage)?;
    if limit == 0 {
      return Ok(Reply::Set(Vec::new()));
    }
    let prefix = instance_subkey_prefix(k, SET_SUBKEY_TAG, head.instance);
    let end = prefix_end(&prefix);
    let mut members = Vec::with_capacity(limit.min(64));
    let mut cursor = prefix.clone();
    let mut batch = KvBatch::new();
    loop {
      let remaining = limit.checked_sub(members.len()).ok_or(Failure::Storage)?;
      let page_limit = remaining.min(SMEMBERS_PAGE_LIMIT);
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor, end.clone(), page_limit),
          &mut batch,
          None,
        )
        .await?;
      for (key, _) in batch.iter() {
        let member = key
          .strip_prefix(prefix.as_slice())
          .ok_or(Failure::Storage)?;
        members.push(Reply::Bulk(member.to_vec()));
      }
      if members.len() > limit {
        return Err(Failure::Storage);
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          if members.len() == limit {
            return Err(Failure::Storage);
          }
          let last = batch
            .iter()
            .last()
            .map(|(key, _)| key)
            .ok_or(Failure::Storage)?;
          // Append 0x00 so prefix-overlapping members like `a\0` are never skipped.
          let mut next = last.to_vec();
          next.push(0);
          if !end.is_empty() && next >= end {
            return Err(Failure::Storage);
          }
          cursor = next;
        }
      }
    }
    if members.len() as u64 != head.len {
      return Err(Failure::Storage);
    }
    Ok(Reply::Set(members))
  }
}
