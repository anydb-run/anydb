//! Unified key inspection, independent copy, and atomic rename commands:
//! `TYPE`, `COPY`, `RENAME`, and `RENAMENX`.

use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;

use super::{
  Batch, Failure, HASH_SUBKEY_TAG, HASH_TTL_SUBKEY_TAG, INSTANCE_ID_LEN, InstanceHead, OK, Result,
  SYNTAX, TAG_HASH, TAG_LIST, TAG_PATHHASH, TAG_SET, TAG_STRING, TAG_ZSET, decode_instance_head,
  decode_instance_head_ext,
  expire_index::IndexTarget,
  inline_pack::{
    ENC_INLINE, ENC_OUTLINE, decode_inline_hash, decode_inline_list, decode_inline_set,
    decode_inline_zset,
  },
  instance_subkey_prefix, key,
  list::{LIST_HEAD_LEN, LIST_SUBKEY_TAG, decode_list_head},
  number, pack_tag,
  pathhash::PATHHASH_SUBKEY_TAG,
  prefix_end,
  set::SET_SUBKEY_TAG,
  split,
  stream::{STREAM_SUBKEY_TAG, StreamHead, TAG_STREAM},
  stream_group::{STREAM_CONSUMER_TAG, STREAM_CPEL_TAG, STREAM_GROUP_TAG, STREAM_PEL_TAG},
  zset::{ZSET_MEMBER_TAG, ZSET_SCORE_TAG},
};
use crate::Access;

const NO_SUCH_KEY: Failure = Failure::Command("ERR no such key");
const SAME_OBJECT: Failure = Failure::Command("ERR source and destination objects are the same");
const DB_OUT_OF_RANGE: Failure = Failure::Command("ERR DB index is out of range");
const DB_DENIED: Failure = Failure::Command("NOPERM database not granted");

/// Subkey batch size used when cloning instance-scoped collections.
const COPY_PAGE_SIZE: usize = 256;
type StagedKv = Vec<(Vec<u8>, Vec<u8>)>;
/// Fixed byte width of an encoded hash field millisecond deadline.
const FIELD_EXPIRY_LEN: usize = 8;

/// Dispatched command variants for key inspection, copy, and rename operations.
#[derive(Clone, Copy)]
pub(super) enum KeyOpsCmd {
  Type,
  Copy,
  Rename,
  RenameNx,
}

#[derive(Clone, Copy)]
struct CopyOpts {
  target_db: Option<u64>,
  replace: bool,
}

#[derive(Clone, Copy)]
enum SubkeyCheck {
  None,
  HashTtl,
  ListChunk { head: u64, tail: u64 },
}

fn parse_copy_opts(args: &[CmdArg<'_>]) -> Result<CopyOpts> {
  let mut target_db = None;
  let mut replace = false;
  let mut iter = args.iter();
  while let Some(arg) = iter.next() {
    let opt = arg.as_bytes();
    if opt.eq_ignore_ascii_case(b"REPLACE") {
      replace = true;
    } else if opt.eq_ignore_ascii_case(b"DB") {
      if target_db.is_some() {
        return Err(SYNTAX);
      }
      let raw_db = iter.next().ok_or(SYNTAX)?.as_bytes();
      let db = number::<i64>(raw_db)?;
      if db < 0 {
        return Err(DB_OUT_OF_RANGE);
      }
      target_db = Some(db as u64);
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(CopyOpts { target_db, replace })
}

fn type_name(tag: u8) -> Result<&'static [u8]> {
  match tag {
    TAG_STRING => Ok(b"string"),
    TAG_HASH => Ok(b"hash"),
    TAG_LIST => Ok(b"list"),
    TAG_SET => Ok(b"set"),
    TAG_ZSET => Ok(b"zset"),
    TAG_PATHHASH => Ok(b"pathhash"),
    TAG_STREAM => Ok(b"stream"),
    _ => Err(Failure::Storage),
  }
}

fn decode_list_instance(body: &[u8]) -> Result<(u128, u64, u64)> {
  let head = decode_list_head(0, body)?;
  Ok((head.instance, head.head_chunk, head.tail_chunk))
}

fn rewrite_list_head(body: &[u8], new_instance: u128) -> Result<Vec<u8>> {
  if body.len() != LIST_HEAD_LEN || body.first().copied() != Some(ENC_OUTLINE) {
    return Err(Failure::Storage);
  }
  let mut out = body.to_vec();
  out[1..1 + INSTANCE_ID_LEN].copy_from_slice(&new_instance.to_le_bytes());
  Ok(out)
}

fn validate_subkey(check: SubkeyCheck, suffix: &[u8], val: &[u8]) -> Result<()> {
  match check {
    SubkeyCheck::None => Ok(()),
    SubkeyCheck::HashTtl => {
      let bytes: [u8; FIELD_EXPIRY_LEN] = val.try_into().map_err(|_| Failure::Storage)?;
      let ts = u64::from_le_bytes(bytes);
      if ts == 0 || ts > i64::MAX as u64 {
        return Err(Failure::Storage);
      }
      Ok(())
    }
    SubkeyCheck::ListChunk { head, tail } => {
      let bytes: [u8; 8] = suffix.try_into().map_err(|_| Failure::Storage)?;
      let idx = u64::from_be_bytes(bytes);
      if idx < head || idx > tail {
        return Err(Failure::Storage);
      }
      Ok(())
    }
  }
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Executes `TYPE`, `COPY`, `RENAME`, or `RENAMENX` inside this transaction.
  pub(super) async fn key_ops_cmd(
    &mut self,
    access: &Access,
    cmd: KeyOpsCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    match cmd {
      KeyOpsCmd::Type => self.type_cmd(access, args).await,
      KeyOpsCmd::Copy => self.copy_cmd(access, args).await,
      KeyOpsCmd::Rename => self.rename_cmd(access, args, false).await,
      KeyOpsCmd::RenameNx => self.rename_cmd(access, args, true).await,
    }
  }

  async fn type_cmd(&self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [raw_key] = args else {
      return Err(SYNTAX);
    };
    access.check(raw_key.as_bytes(), false)?;
    let k = key(self.head, raw_key.as_bytes());
    let Some(raw) = self.txn.get(&k, None).await? else {
      return Ok(Reply::status(b"none"));
    };
    let (expiry, tag, _) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(Reply::status(b"none"));
    }
    Ok(Reply::status(type_name(tag)?))
  }

  async fn copy_cmd(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [src_arg, dst_arg, rest @ ..] = args else {
      return Err(SYNTAX);
    };
    let opts = parse_copy_opts(rest)?;
    let src_raw = src_arg.as_bytes();
    let dst_raw = dst_arg.as_bytes();
    // Explicit per-endpoint checks are required because COPY uses KeyExtract::None.
    access.check(src_raw, false)?;
    access.check(dst_raw, true)?;
    if let Some(target_db) = opts.target_db
      && target_db != self.head.db_id
    {
      return Err(DB_DENIED);
    }
    if src_raw == dst_raw {
      return Err(SAME_OBJECT);
    }
    let src_k = key(self.head, src_raw);
    let Some((expiry, tag, body)) = self.load_live_raw(&src_k).await? else {
      return Ok(Reply::Integer(0));
    };
    let dst_k = key(self.head, dst_raw);
    if !opts.replace && self.load_live_raw(&dst_k).await?.is_some() {
      return Ok(Reply::Integer(0));
    }
    self
      .clone_value(&src_k, dst_k, (expiry, tag, &body))
      .await?;
    Ok(Reply::Integer(1))
  }

  async fn rename_cmd(&mut self, access: &Access, args: &[CmdArg<'_>], nx: bool) -> Result<Reply> {
    let [src_arg, dst_arg] = args else {
      return Err(SYNTAX);
    };
    let src_raw = src_arg.as_bytes();
    let dst_raw = dst_arg.as_bytes();
    // Both endpoints are mutated (source deleted, destination written).
    access.check(src_raw, true)?;
    access.check(dst_raw, true)?;
    let src_k = key(self.head, src_raw);
    let Some((expiry, tag, body)) = self.load_live_raw(&src_k).await? else {
      return Err(NO_SUCH_KEY);
    };
    if src_raw == dst_raw {
      return Ok(if nx {
        Reply::Integer(0)
      } else {
        Reply::status(OK)
      });
    }
    let dst_k = key(self.head, dst_raw);
    if nx && self.load_live_raw(&dst_k).await?.is_some() {
      return Ok(Reply::Integer(0));
    }
    self
      .clone_value(&src_k, dst_k, (expiry, tag, &body))
      .await?;
    self.delete_expire_index(&src_k, expiry)?;
    self.delete(src_k)?;
    Ok(if nx {
      Reply::Integer(1)
    } else {
      Reply::status(OK)
    })
  }

  async fn load_live_raw(&self, k: &[u8]) -> Result<Option<(u64, u8, Vec<u8>)>> {
    let Some(raw) = self.txn.get(k, None).await? else {
      return Ok(None);
    };
    let (expiry, tag, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(None);
    }
    Ok(Some((expiry, tag, body.to_vec())))
  }

  async fn clone_value(
    &mut self,
    src_k: &[u8],
    dst_k: Vec<u8>,
    entry: (u64, u8, &[u8]),
  ) -> Result<()> {
    let (expiry, tag, body) = entry;
    if let Some(prev_raw) = self.txn.get(&dst_k, None).await? {
      let (prev_expiry, ..) = split(&prev_raw)?;
      if prev_expiry != 0 && prev_expiry != expiry {
        self.delete_expire_index(&dst_k, prev_expiry)?;
      }
    }
    match tag {
      TAG_STRING => {
        self.put_expire_index(&dst_k, expiry, IndexTarget::String)?;
        self.put(dst_k, pack_tag(TAG_STRING, body, expiry))
      }
      TAG_HASH => self.clone_hash(src_k, dst_k, expiry, body).await,
      TAG_LIST => self.clone_list(src_k, dst_k, expiry, body).await,
      TAG_SET => self.clone_set(src_k, dst_k, expiry, body).await,
      TAG_ZSET => self.clone_zset(src_k, dst_k, expiry, body).await,
      TAG_PATHHASH => self.clone_pathhash(src_k, dst_k, expiry, body).await,
      TAG_STREAM => self.clone_stream(src_k, dst_k, expiry, body).await,
      _ => Err(Failure::Storage),
    }
  }

  async fn clone_hash(
    &mut self,
    src_k: &[u8],
    dst_k: Vec<u8>,
    expiry: u64,
    body: &[u8],
  ) -> Result<()> {
    if body.first().copied() == Some(ENC_INLINE) {
      decode_inline_hash(body)?;
      self.put_expire_index(&dst_k, expiry, IndexTarget::Inline { tag: TAG_HASH })?;
      return self.put(dst_k, pack_tag(TAG_HASH, body, expiry));
    }
    let (old_inst, len, has_field_ttl) = decode_instance_head_ext(body)?;
    // Allocate a fresh instance id so subsequent mutations on either key stay isolated.
    let new_inst = self.next_instance_id()?;
    let src_fields = instance_subkey_prefix(src_k, HASH_SUBKEY_TAG, old_inst);
    let dst_fields = instance_subkey_prefix(&dst_k, HASH_SUBKEY_TAG, new_inst);
    let copied = self
      .copy_subkey_domain(&src_fields, &dst_fields, SubkeyCheck::None)
      .await?;
    if copied != len {
      return Err(Failure::Storage);
    }
    // Preserve hash field-level TTL sidecar entries (`b'E'`) under the new instance.
    let ttl_copied = if has_field_ttl {
      let src_ttl = instance_subkey_prefix(src_k, HASH_TTL_SUBKEY_TAG, old_inst);
      let dst_ttl = instance_subkey_prefix(&dst_k, HASH_TTL_SUBKEY_TAG, new_inst);
      self
        .copy_subkey_domain(&src_ttl, &dst_ttl, SubkeyCheck::HashTtl)
        .await?
    } else {
      0
    };
    let head = InstanceHead {
      expiry,
      instance: new_inst,
      len,
      has_field_ttl: has_field_ttl && ttl_copied > 0,
    };
    self.put_expire_index(
      &dst_k,
      expiry,
      IndexTarget::Collection {
        tag: TAG_HASH,
        instance: new_inst,
      },
    )?;
    self.put_instance_head(dst_k, TAG_HASH, &head)
  }

  async fn clone_list(
    &mut self,
    src_k: &[u8],
    dst_k: Vec<u8>,
    expiry: u64,
    body: &[u8],
  ) -> Result<()> {
    if body.first().copied() == Some(ENC_INLINE) {
      decode_inline_list(body)?;
      self.put_expire_index(&dst_k, expiry, IndexTarget::Inline { tag: TAG_LIST })?;
      return self.put(dst_k, pack_tag(TAG_LIST, body, expiry));
    }
    let (old_inst, head_chunk, tail_chunk) = decode_list_instance(body)?;
    let expected_chunks = tail_chunk
      .checked_sub(head_chunk)
      .and_then(|n| n.checked_add(1))
      .ok_or(Failure::Storage)?;
    let new_inst = self.next_instance_id()?;
    let src_prefix = instance_subkey_prefix(src_k, LIST_SUBKEY_TAG, old_inst);
    let dst_prefix = instance_subkey_prefix(&dst_k, LIST_SUBKEY_TAG, new_inst);
    let check = SubkeyCheck::ListChunk {
      head: head_chunk,
      tail: tail_chunk,
    };
    let copied = self
      .copy_subkey_domain(&src_prefix, &dst_prefix, check)
      .await?;
    if copied != expected_chunks {
      return Err(Failure::Storage);
    }
    let new_body = rewrite_list_head(body, new_inst)?;
    self.put_expire_index(
      &dst_k,
      expiry,
      IndexTarget::Collection {
        tag: TAG_LIST,
        instance: new_inst,
      },
    )?;
    self.put(dst_k, pack_tag(TAG_LIST, &new_body, expiry))
  }

  async fn clone_set(
    &mut self,
    src_k: &[u8],
    dst_k: Vec<u8>,
    expiry: u64,
    body: &[u8],
  ) -> Result<()> {
    if body.first().copied() == Some(ENC_INLINE) {
      decode_inline_set(body)?;
      self.put_expire_index(&dst_k, expiry, IndexTarget::Inline { tag: TAG_SET })?;
      return self.put(dst_k, pack_tag(TAG_SET, body, expiry));
    }
    let (old_inst, len) = decode_instance_head(body)?;
    let new_inst = self.next_instance_id()?;
    let src_prefix = instance_subkey_prefix(src_k, SET_SUBKEY_TAG, old_inst);
    let dst_prefix = instance_subkey_prefix(&dst_k, SET_SUBKEY_TAG, new_inst);
    let copied = self
      .copy_subkey_domain(&src_prefix, &dst_prefix, SubkeyCheck::None)
      .await?;
    if copied != len {
      return Err(Failure::Storage);
    }
    let head = InstanceHead {
      expiry,
      instance: new_inst,
      len,
      has_field_ttl: false,
    };
    self.put_expire_index(
      &dst_k,
      expiry,
      IndexTarget::Collection {
        tag: TAG_SET,
        instance: new_inst,
      },
    )?;
    self.put_instance_head(dst_k, TAG_SET, &head)
  }

  async fn clone_zset(
    &mut self,
    src_k: &[u8],
    dst_k: Vec<u8>,
    expiry: u64,
    body: &[u8],
  ) -> Result<()> {
    if body.first().copied() == Some(ENC_INLINE) {
      decode_inline_zset(body)?;
      self.put_expire_index(&dst_k, expiry, IndexTarget::Inline { tag: TAG_ZSET })?;
      return self.put(dst_k, pack_tag(TAG_ZSET, body, expiry));
    }
    let (old_inst, len) = decode_instance_head(body)?;
    let new_inst = self.next_instance_id()?;
    let src_members = instance_subkey_prefix(src_k, ZSET_MEMBER_TAG, old_inst);
    let dst_members = instance_subkey_prefix(&dst_k, ZSET_MEMBER_TAG, new_inst);
    let member_copied = self
      .copy_subkey_domain(&src_members, &dst_members, SubkeyCheck::None)
      .await?;
    if member_copied != len {
      return Err(Failure::Storage);
    }
    let src_scores = instance_subkey_prefix(src_k, ZSET_SCORE_TAG, old_inst);
    let dst_scores = instance_subkey_prefix(&dst_k, ZSET_SCORE_TAG, new_inst);
    let score_copied = self
      .copy_subkey_domain(&src_scores, &dst_scores, SubkeyCheck::None)
      .await?;
    if score_copied != len {
      return Err(Failure::Storage);
    }
    let head = InstanceHead {
      expiry,
      instance: new_inst,
      len,
      has_field_ttl: false,
    };
    self.put_expire_index(
      &dst_k,
      expiry,
      IndexTarget::Collection {
        tag: TAG_ZSET,
        instance: new_inst,
      },
    )?;
    self.put_instance_head(dst_k, TAG_ZSET, &head)
  }

  async fn clone_pathhash(
    &mut self,
    src_k: &[u8],
    dst_k: Vec<u8>,
    expiry: u64,
    body: &[u8],
  ) -> Result<()> {
    let (old_inst, len) = decode_instance_head(body)?;
    let new_inst = self.next_instance_id()?;
    let src_prefix = instance_subkey_prefix(src_k, PATHHASH_SUBKEY_TAG, old_inst);
    let dst_prefix = instance_subkey_prefix(&dst_k, PATHHASH_SUBKEY_TAG, new_inst);
    let copied = self
      .copy_subkey_domain(&src_prefix, &dst_prefix, SubkeyCheck::None)
      .await?;
    // For pathhash, `len` counts distinct paths and each path holds at least one field.
    if copied < len {
      return Err(Failure::Storage);
    }
    let head = InstanceHead {
      expiry,
      instance: new_inst,
      len,
      has_field_ttl: false,
    };
    self.put_expire_index(
      &dst_k,
      expiry,
      IndexTarget::Collection {
        tag: TAG_PATHHASH,
        instance: new_inst,
      },
    )?;
    self.put_instance_head(dst_k, TAG_PATHHASH, &head)
  }

  async fn clone_stream(
    &mut self,
    src_k: &[u8],
    dst_k: Vec<u8>,
    expiry: u64,
    body: &[u8],
  ) -> Result<()> {
    let mut head = StreamHead::decode(expiry, body)?;
    let old_inst = head.instance;
    let new_inst = self.next_instance_id()?;
    let src_prefix = instance_subkey_prefix(src_k, STREAM_SUBKEY_TAG, old_inst);
    let dst_prefix = instance_subkey_prefix(&dst_k, STREAM_SUBKEY_TAG, new_inst);
    let copied = self
      .copy_subkey_domain(&src_prefix, &dst_prefix, SubkeyCheck::None)
      .await?;
    if copied != head.len {
      return Err(Failure::Storage);
    }
    for tag in [
      STREAM_GROUP_TAG,
      STREAM_CONSUMER_TAG,
      STREAM_PEL_TAG,
      STREAM_CPEL_TAG,
    ] {
      let src_tag = instance_subkey_prefix(src_k, tag, old_inst);
      let dst_tag = instance_subkey_prefix(&dst_k, tag, new_inst);
      self
        .copy_subkey_domain(&src_tag, &dst_tag, SubkeyCheck::None)
        .await?;
    }
    head.instance = new_inst;
    self.put_expire_index(
      &dst_k,
      expiry,
      IndexTarget::Collection {
        tag: TAG_STREAM,
        instance: new_inst,
      },
    )?;
    self.put(dst_k, pack_tag(TAG_STREAM, &head.encode(), expiry))
  }

  async fn copy_subkey_domain(
    &mut self,
    src_prefix: &[u8],
    dst_prefix: &[u8],
    check: SubkeyCheck,
  ) -> Result<u64> {
    let end = prefix_end(src_prefix);
    let mut cursor = src_prefix.to_vec();
    let mut batch = KvBatch::new();
    let mut staged: StagedKv = Vec::new();
    let mut copied = 0_u64;
    loop {
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor, end.clone(), COPY_PAGE_SIZE),
          &mut batch,
          None,
        )
        .await?;
      staged.clear();
      for (raw_key, raw_val) in batch.iter() {
        let suffix = raw_key.strip_prefix(src_prefix).ok_or(Failure::Storage)?;
        validate_subkey(check, suffix, raw_val)?;
        let mut dst_key = Vec::with_capacity(dst_prefix.len() + suffix.len());
        dst_key.extend_from_slice(dst_prefix);
        dst_key.extend_from_slice(suffix);
        staged.push((dst_key, raw_val.to_vec()));
        copied = copied.checked_add(1).ok_or(Failure::Storage)?;
      }
      for (dst_key, val) in staged.drain(..) {
        self.put(dst_key, val)?;
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          let mut next = batch
            .iter()
            .last()
            .map(|(raw_key, _)| raw_key.to_vec())
            .ok_or(Failure::Storage)?;
          // Append 0x00 so prefix-overlapping suffixes like `a\0` are never skipped.
          next.push(0);
          if !end.is_empty() && next >= end {
            break;
          }
          cursor = next;
        }
      }
    }
    Ok(copied)
  }
}
