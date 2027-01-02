//! Unified `ENC_INLINE` / `ENC_OUTLINE` state loading, persistence, and atomic promotion.

use anydb_spi_kv::{KvStore, KvTxn};

use super::{
  Batch, Failure, HASH_SUBKEY_TAG, InstanceHead, Result, TAG_HASH, TAG_LIST, TAG_SET, TAG_ZSET,
  WRONGTYPE, decode_instance_head_ext,
  expire_index::IndexTarget,
  inline_pack::{
    ENC_INLINE, ENC_OUTLINE, InlinePair, InlineZsetItem, decode_inline_hash, decode_inline_list,
    decode_inline_set, decode_inline_zset, try_encode_inline_hash_unsorted, try_encode_inline_list,
    try_encode_inline_set_unsorted, try_encode_inline_zset,
  },
  instance_subkey,
  list::{ListHead, decode_list_head, fresh_list_head},
  pack_tag,
  set::SET_SUBKEY_TAG,
  split,
  zset::{ZSET_MEMBER_TAG, encode_score_val, score_subkey},
};

pub(super) enum HashState {
  Inline {
    expiry: u64,
    entries: Vec<InlinePair>,
  },
  Outline(InstanceHead),
}

pub(super) enum SetState {
  Inline { expiry: u64, members: Vec<Vec<u8>> },
  Outline(InstanceHead),
}

pub(super) enum ZsetState {
  Inline {
    expiry: u64,
    items: Vec<InlineZsetItem>,
  },
  Outline(InstanceHead),
}

pub(super) enum ListState {
  Inline { expiry: u64, items: Vec<Vec<u8>> },
  Outline(ListHead),
}

impl<'a, K: KvStore> Batch<'a, K> {
  pub(super) fn save_inline_body(
    &mut self,
    k: Vec<u8>,
    tag: u8,
    expiry: u64,
    body: &[u8],
  ) -> Result<()> {
    self.sync_expire_index(&k, expiry, expiry, IndexTarget::Inline { tag })?;
    self.put(k, pack_tag(tag, body, expiry))
  }

  pub(super) async fn load_hash_state(&self, k: &[u8]) -> Result<Option<HashState>> {
    let Some(raw) = self.txn.get(k, None).await? else {
      return Ok(None);
    };
    let (expiry, tag, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(None);
    }
    if tag != TAG_HASH {
      return Err(WRONGTYPE);
    }
    match body.first().copied() {
      Some(ENC_INLINE) => Ok(Some(HashState::Inline {
        expiry,
        entries: decode_inline_hash(body)?,
      })),
      Some(ENC_OUTLINE) => {
        let (instance, len, has_field_ttl) = decode_instance_head_ext(body)?;
        Ok(Some(HashState::Outline(InstanceHead {
          expiry,
          instance,
          len,
          has_field_ttl,
        })))
      }
      _ => Err(Failure::Storage),
    }
  }

  pub(super) fn save_hash_entries(
    &mut self,
    k: Vec<u8>,
    expiry: u64,
    entries: Vec<InlinePair>,
  ) -> Result<()> {
    if entries.is_empty() {
      self.delete_expire_index(&k, expiry)?;
      return self.delete(k);
    }
    if let Some(encoded) = try_encode_inline_hash_unsorted(&entries)? {
      return self.save_inline_body(k, TAG_HASH, expiry, &encoded);
    }
    self.promote_hash_entries(k, expiry, entries)?;
    Ok(())
  }

  fn promote_hash_entries(
    &mut self,
    k: Vec<u8>,
    expiry: u64,
    entries: Vec<InlinePair>,
  ) -> Result<InstanceHead> {
    let instance = self.next_instance_id()?;
    let len = u64::try_from(entries.len()).map_err(|_| Failure::Storage)?;
    for (field, val) in entries {
      let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, instance, &field);
      self.put(subkey, val)?;
    }
    let head = InstanceHead {
      expiry,
      instance,
      len,
      has_field_ttl: false,
    };
    self.sync_expire_index(
      &k,
      expiry,
      expiry,
      IndexTarget::Collection {
        tag: TAG_HASH,
        instance,
      },
    )?;
    self.put_instance_head(k, TAG_HASH, &head)?;
    Ok(head)
  }

  pub(super) async fn ensure_hash_outline(&mut self, k: &[u8]) -> Result<Option<InstanceHead>> {
    match self.load_hash_state(k).await? {
      None => Ok(None),
      Some(HashState::Outline(head)) => Ok(Some(head)),
      Some(HashState::Inline { expiry, entries }) => {
        let head = self.promote_hash_entries(k.to_vec(), expiry, entries)?;
        Ok(Some(head))
      }
    }
  }

  pub(super) async fn load_set_state(&self, k: &[u8]) -> Result<Option<SetState>> {
    let Some(raw) = self.txn.get(k, None).await? else {
      return Ok(None);
    };
    let (expiry, tag, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(None);
    }
    if tag != TAG_SET {
      return Err(WRONGTYPE);
    }
    match body.first().copied() {
      Some(ENC_INLINE) => Ok(Some(SetState::Inline {
        expiry,
        members: decode_inline_set(body)?,
      })),
      Some(ENC_OUTLINE) => {
        let (instance, len, has_field_ttl) = decode_instance_head_ext(body)?;
        Ok(Some(SetState::Outline(InstanceHead {
          expiry,
          instance,
          len,
          has_field_ttl,
        })))
      }
      _ => Err(Failure::Storage),
    }
  }

  pub(super) fn save_set_members(
    &mut self,
    k: Vec<u8>,
    expiry: u64,
    members: Vec<Vec<u8>>,
  ) -> Result<()> {
    if members.is_empty() {
      self.delete_expire_index(&k, expiry)?;
      return self.delete(k);
    }
    if let Some(encoded) = try_encode_inline_set_unsorted(&members)? {
      return self.save_inline_body(k, TAG_SET, expiry, &encoded);
    }
    self.promote_set_members(k, expiry, members)?;
    Ok(())
  }

  fn promote_set_members(
    &mut self,
    k: Vec<u8>,
    expiry: u64,
    members: Vec<Vec<u8>>,
  ) -> Result<InstanceHead> {
    let instance = self.next_instance_id()?;
    let len = u64::try_from(members.len()).map_err(|_| Failure::Storage)?;
    for member in members {
      let subkey = instance_subkey(&k, SET_SUBKEY_TAG, instance, &member);
      self.put(subkey, Vec::new())?;
    }
    let head = InstanceHead {
      expiry,
      instance,
      len,
      has_field_ttl: false,
    };
    self.sync_expire_index(
      &k,
      expiry,
      expiry,
      IndexTarget::Collection {
        tag: TAG_SET,
        instance,
      },
    )?;
    self.put_instance_head(k, TAG_SET, &head)?;
    Ok(head)
  }

  pub(super) async fn load_zset_state(&self, k: &[u8]) -> Result<Option<ZsetState>> {
    let Some(raw) = self.txn.get(k, None).await? else {
      return Ok(None);
    };
    let (expiry, tag, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(None);
    }
    if tag != TAG_ZSET {
      return Err(WRONGTYPE);
    }
    match body.first().copied() {
      Some(ENC_INLINE) => Ok(Some(ZsetState::Inline {
        expiry,
        items: decode_inline_zset(body)?,
      })),
      Some(ENC_OUTLINE) => {
        let (instance, len, has_field_ttl) = decode_instance_head_ext(body)?;
        Ok(Some(ZsetState::Outline(InstanceHead {
          expiry,
          instance,
          len,
          has_field_ttl,
        })))
      }
      _ => Err(Failure::Storage),
    }
  }

  pub(super) fn save_zset_items(
    &mut self,
    k: Vec<u8>,
    expiry: u64,
    items: Vec<InlineZsetItem>,
  ) -> Result<()> {
    if items.is_empty() {
      self.delete_expire_index(&k, expiry)?;
      return self.delete(k);
    }
    if let Some(encoded) = try_encode_inline_zset(&items)? {
      return self.save_inline_body(k, TAG_ZSET, expiry, &encoded);
    }
    self.promote_zset_items(k, expiry, items)?;
    Ok(())
  }

  fn promote_zset_items(
    &mut self,
    k: Vec<u8>,
    expiry: u64,
    items: Vec<InlineZsetItem>,
  ) -> Result<InstanceHead> {
    let instance = self.next_instance_id()?;
    let len = u64::try_from(items.len()).map_err(|_| Failure::Storage)?;
    for (member, score) in items {
      let mkey = instance_subkey(&k, ZSET_MEMBER_TAG, instance, &member);
      let skey = score_subkey(&k, instance, score, &member)?;
      self.put(mkey, encode_score_val(score).to_vec())?;
      self.put(skey, Vec::new())?;
    }
    let head = InstanceHead {
      expiry,
      instance,
      len,
      has_field_ttl: false,
    };
    self.sync_expire_index(
      &k,
      expiry,
      expiry,
      IndexTarget::Collection {
        tag: TAG_ZSET,
        instance,
      },
    )?;
    self.put_instance_head(k, TAG_ZSET, &head)?;
    Ok(head)
  }

  pub(super) async fn load_list_state(&self, k: &[u8]) -> Result<Option<ListState>> {
    let Some(raw) = self.txn.get(k, None).await? else {
      return Ok(None);
    };
    let (expiry, tag, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(None);
    }
    if tag != TAG_LIST {
      return Err(WRONGTYPE);
    }
    match body.first().copied() {
      Some(ENC_INLINE) => Ok(Some(ListState::Inline {
        expiry,
        items: decode_inline_list(body)?,
      })),
      Some(ENC_OUTLINE) => Ok(Some(ListState::Outline(decode_list_head(expiry, body)?))),
      _ => Err(Failure::Storage),
    }
  }

  pub(super) fn save_list_items(
    &mut self,
    k: Vec<u8>,
    expiry: u64,
    items: Vec<Vec<u8>>,
  ) -> Result<()> {
    if items.is_empty() {
      self.delete_expire_index(&k, expiry)?;
      return self.delete(k);
    }
    if let Some(encoded) = try_encode_inline_list(items.len(), items.iter().map(Vec::as_slice))? {
      return self.save_inline_body(k, TAG_LIST, expiry, &encoded);
    }
    self.promote_list_items(k, expiry, items)?;
    Ok(())
  }

  fn promote_list_items(
    &mut self,
    k: Vec<u8>,
    expiry: u64,
    items: Vec<Vec<u8>>,
  ) -> Result<ListHead> {
    let mut head = fresh_list_head(expiry, self.next_instance_id()?);
    self.push_chunks_right(&k, &mut head, None, items.iter().map(Vec::as_slice))?;
    self.sync_expire_index(
      &k,
      expiry,
      expiry,
      IndexTarget::Collection {
        tag: TAG_LIST,
        instance: head.instance,
      },
    )?;
    self.put_list_head(k, &head)?;
    Ok(head)
  }
}
