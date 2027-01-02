//! Single-key fast path and shared transactional command execution.
use core::str::FromStr;

use anydb_ddl::{ValkeyDbHead, valkey_meta_key};
use anydb_spi_kv::{KvStore, KvTxn, ShardFence, push_unique_fence};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use expire_index::IndexTarget;
use hash_ttl::HASH_TTL_SUBKEY_TAG;
use hio_sync::AbortToken;
use ihash::fnv1a64;
pub(crate) use instance::{HASH_SUBKEY_TAG, INSTANCE_ID_LEN, decode_instance_head_ext};
use instance::{
  InstanceHead, decode_instance_head, encode_instance_head, instance_subkey,
  instance_subkey_prefix, prefix_end,
};
use op::{MultiOp, StorageOp};
use pathhash::TAG_PATHHASH;
use stream::TAG_STREAM;

use crate::{
  Access, Failure, Result,
  cmd::{CmdDesc, CmdId, KeyExtract},
};

mod bit;
pub mod blocking;
mod collection;
mod collection_scan;
mod dump;
pub(crate) mod expire;
pub(crate) mod expire_index;
pub(crate) mod flush;
mod geo;
mod hash;
pub(crate) mod hash_ttl;
mod hll;
mod incr;
pub(crate) mod inline_pack;
mod inline_state;
mod instance;
mod key_ops;
pub(crate) mod key_scan;
pub use key_scan::ScanCursors;
mod lcs;
mod list;
mod list_move;
mod list_ops;
mod list_ops_chunk;
mod mset;
mod op;
mod pathhash;
mod set;
mod set_alg;
mod set_ops;
mod sort;
mod sort_parse;
mod stream;
mod stream_group;
pub(crate) mod stream_read;
pub(crate) mod string_cond;
mod string_range;
mod zset;
mod zset_alg;
mod zset_ops;
mod zset_range;

pub(crate) const SYNTAX: Failure = Failure::Command("ERR syntax error");
pub(crate) const INTEGER: Failure = Failure::Command("ERR value is not an integer or out of range");
const DENIED: Failure = Failure::Command("NOPERM access denied");
const READ_ONLY: Failure =
  Failure::Command("READONLY You can't write against a read only replica.");
const UNSUPPORTED: Failure = Failure::Command("ERR unsupported command");
pub(crate) const WRONGTYPE: Failure =
  Failure::Command("WRONGTYPE Operation against a key holding the wrong kind of value");
pub(super) const FLOAT: Failure = Failure::Command("ERR value is not a valid float");
pub(super) const NAN: Failure = Failure::Command("ERR resulting score is not a number (NaN)");
pub(crate) const TAG_STRING: u8 = 0;
pub(crate) const TAG_HASH: u8 = 1;
pub(super) const TAG_LIST: u8 = 2;
pub(super) const TAG_SET: u8 = 3;
pub(super) const TAG_ZSET: u8 = 4;
pub(crate) const OK: &[u8] = b"OK";

pub(crate) fn key(head: ValkeyDbHead, raw: &[u8]) -> Vec<u8> {
  valkey_meta_key(head, fnv1a64(raw).to_be_bytes(), raw)
}

pub(crate) fn after_key(key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len() + 1);
  out.extend_from_slice(key);
  out.push(0);
  out
}

/// Fires post-commit blocking and stream wakeups strictly after a transaction commits.
pub(crate) fn notify_post_commit(
  head: ValkeyDbHead,
  id: CmdId,
  args: &[CmdArg<'_>],
  reply: &Reply,
) {
  blocking::notify_commit(head, id, args, reply);
  let wakeup = stream_read::stream_wakeup();
  match id {
    CmdId::Xadd => {
      if let Some(first) = args.first()
        && !matches!(
          reply,
          Reply::Null | Reply::NullBulk | Reply::NullArray | Reply::Error(_)
        )
      {
        wakeup.notify_key(head, first.as_bytes());
      }
    }
    CmdId::Rename => {
      if let (Some(src), Some(dst)) = (args.first(), args.get(1))
        && src.as_bytes() != dst.as_bytes()
        && matches!(reply, Reply::Simple(status) if status == b"OK")
      {
        wakeup.notify_key(head, dst.as_bytes());
      }
    }
    CmdId::RenameNx | CmdId::Copy => {
      if let Some(dst) = args.get(1)
        && matches!(reply, Reply::Integer(1))
      {
        wakeup.notify_key(head, dst.as_bytes());
      }
    }
    CmdId::Restore => {
      if let Some(dst) = args.first()
        && matches!(reply, Reply::Simple(status) if status == b"OK")
      {
        wakeup.notify_key(head, dst.as_bytes());
      }
    }
    CmdId::Eval | CmdId::EvalSha | CmdId::Fcall => {
      wakeup.notify_scope(head);
    }
    _ => {}
  }
}
pub(super) fn pack_tag(tag: u8, value: &[u8], expiry: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(9 + value.len());
  out.extend_from_slice(&expiry.to_le_bytes());
  out.push(tag);
  out.extend_from_slice(value);
  out
}
pub(crate) fn pack(value: &[u8], expiry: u64) -> Vec<u8> {
  pack_tag(TAG_STRING, value, expiry)
}
pub(crate) type SplitValue<'a> = (u64, u8, &'a [u8]);
pub(crate) fn split(value: &[u8]) -> Result<SplitValue<'_>> {
  let (header, body) = value.split_first_chunk::<8>().ok_or(Failure::Storage)?;
  let expiry = u64::from_le_bytes(*header);
  if expiry > i64::MAX as u64 {
    return Err(Failure::Storage);
  }
  let (&tag, raw) = body.split_first().ok_or(Failure::Storage)?;
  if tag > TAG_STREAM {
    return Err(Failure::Storage);
  }
  Ok((expiry, tag, raw))
}
/// Validates a stored value as a live string, returning `None` when absent or expired.
pub(crate) fn live_string(value: Option<&[u8]>, now: u64) -> Result<Option<&[u8]>> {
  match value.map(split).transpose()? {
    None => Ok(None),
    Some((expiry, ..)) if expiry != 0 && expiry <= now => Ok(None),
    Some((_, tag, body)) if tag == TAG_STRING => Ok(Some(body)),
    Some(_) => Err(WRONGTYPE),
  }
}
fn live(value: &[u8], now: u64) -> Result<bool> {
  let (expiry, ..) = split(value)?;
  Ok(expiry == 0 || expiry > now)
}
pub(crate) fn bulk(value: Option<Vec<u8>>, now: u64) -> Result<Reply> {
  let Some(value) = value else {
    return Ok(Reply::NullBulk);
  };
  let (expiry, tag, body) = split(&value)?;
  if tag != TAG_STRING || (expiry != 0 && expiry <= now) {
    return Ok(Reply::NullBulk);
  }
  Ok(Reply::Bulk(body.to_vec()))
}
pub(super) fn float(raw: &[u8]) -> Result<f64> {
  let value = str::from_utf8(raw)
    .ok()
    .and_then(|text| text.parse::<f64>().ok())
    .ok_or(FLOAT)?;
  if value.is_nan() {
    return Err(FLOAT);
  }
  Ok(if value == 0.0 { 0.0 } else { value })
}
pub(super) fn range_bounds(len: usize, start: i64, stop: i64) -> Option<(usize, usize)> {
  let len = i64::try_from(len).ok()?;
  let norm = |idx: i64| {
    if idx < 0 {
      len.checked_add(idx)
    } else {
      Some(idx)
    }
  };
  let start = norm(start)?.max(0);
  let stop = norm(stop)?.min(len - 1);
  if start <= stop && start < len && stop >= 0 {
    Some((usize::try_from(start).ok()?, usize::try_from(stop).ok()?))
  } else {
    None
  }
}
pub(super) fn zadd_flag(opt: &[u8]) -> Option<u8> {
  [b"NX".as_slice(), b"XX", b"GT", b"LT", b"CH", b"INCR"]
    .into_iter()
    .position(|name| opt.eq_ignore_ascii_case(name))
    .map(|idx| 1_u8 << idx)
}
pub(super) fn count_reply(value: usize) -> Result<Reply> {
  Ok(Reply::Integer(
    i64::try_from(value).map_err(|_| Failure::Storage)?,
  ))
}
pub(crate) fn number<T: FromStr>(raw: &[u8]) -> Result<T> {
  // Valkey accepts only canonical decimal integers, including in stored values.
  if matches!(raw, [b'+', ..] | [b'0', _, ..] | [b'-', b'0', ..]) {
    return Err(INTEGER);
  }
  str::from_utf8(raw)
    .ok()
    .and_then(|s| s.parse().ok())
    .ok_or(INTEGER)
}
impl Access {
  pub(crate) fn check(&self, key: &[u8], write: bool) -> Result<()> {
    if !key.starts_with(&self.prefix) || (write && !self.write) || (!write && !self.read) {
      return Err(DENIED);
    }
    if write && self.replica {
      return Err(READ_ONLY);
    }
    Ok(())
  }
}
pub(crate) struct Batch<'a, K: KvStore> {
  pub(crate) store: &'a K,
  pub(crate) txn: K::Txn,
  pub(crate) fences: Vec<ShardFence>,
  pub(crate) head: ValkeyDbHead,
  pub(crate) now: u64,
}
impl<'a, K: KvStore> Batch<'a, K> {
  pub(crate) async fn begin(store: &'a K, head: ValkeyDbHead, now: u64) -> Result<Self> {
    Ok(Self {
      store,
      txn: store.begin(None).await?,
      fences: Vec::new(),
      head,
      now,
    })
  }
  pub(crate) fn put(&mut self, k: Vec<u8>, v: Vec<u8>) -> Result<()> {
    push_unique_fence(self.store, &mut self.fences, &k)?;
    self.txn.put(k, v)?;
    Ok(())
  }
  fn delete(&mut self, k: Vec<u8>) -> Result<()> {
    push_unique_fence(self.store, &mut self.fences, &k)?;
    self.txn.delete(k)?;
    Ok(())
  }
  pub(super) fn delete_main_key(&mut self, k: Vec<u8>, expiry: u64) -> Result<()> {
    self.delete_expire_index(&k, expiry)?;
    self.delete(k)
  }
  pub(super) async fn clear_existing_expire_index(&mut self, k: &[u8]) -> Result<()> {
    if let Some(raw) = self.txn.get(k, None).await? {
      let (expiry, ..) = split(&raw)?;
      self.delete_expire_index(k, expiry)?;
    }
    Ok(())
  }
  pub(super) async fn delete_existing_main_key(&mut self, k: Vec<u8>) -> Result<bool> {
    let Some(raw) = self.txn.get(&k, None).await? else {
      return Ok(false);
    };
    let (expiry, ..) = split(&raw)?;
    self.delete_main_key(k, expiry)?;
    Ok(true)
  }
  pub(crate) async fn finish(self, commit: bool) -> Result<()> {
    if commit && !self.fences.is_empty() {
      self.txn.commit(&self.fences, None).await?;
    } else {
      self.txn.rollback().await?;
    }
    Ok(())
  }
  fn next_instance_id(&mut self) -> Result<u128> {
    // A random instance id keeps unrelated transactions and nodes from
    // colliding on stale subkeys, including within the same timestamp.
    let mut bytes = [0_u8; INSTANCE_ID_LEN];
    anydb_base::random_fill(&mut bytes).map_err(|_| Failure::Storage)?;
    Ok(u128::from_le_bytes(bytes))
  }
  async fn load_instance_head(&self, k: &[u8], expected_tag: u8) -> Result<Option<InstanceHead>> {
    let Some(raw) = self.txn.get(k, None).await? else {
      return Ok(None);
    };
    let (expiry, tag, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(None);
    }
    if tag != expected_tag {
      return Err(WRONGTYPE);
    }
    let (instance, len, has_field_ttl) = decode_instance_head_ext(body)?;
    Ok(Some(InstanceHead {
      expiry,
      instance,
      len,
      has_field_ttl,
    }))
  }
  fn put_instance_head(&mut self, k: Vec<u8>, tag: u8, head: &InstanceHead) -> Result<()> {
    let body = encode_instance_head(head.instance, head.len, head.has_field_ttl)?;
    self.put(k, pack_tag(tag, &body, head.expiry))
  }
  async fn write_hash_fields<'b, I>(
    &mut self,
    k: &[u8],
    head: &mut InstanceHead,
    fields: I,
  ) -> Result<u64>
  where
    I: IntoIterator<Item = (&'b [u8], &'b [u8])>,
  {
    let mut added = 0_u64;
    if !head.has_field_ttl {
      for (field, value) in fields {
        let subkey = instance_subkey(k, HASH_SUBKEY_TAG, head.instance, field);
        if self.txn.get(&subkey, None).await?.is_none() {
          head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
          added = added.checked_add(1).ok_or(Failure::Storage)?;
        }
        self.put(subkey, value.to_vec())?;
      }
      return Ok(added);
    }
    for (field, value) in fields {
      let subkey = instance_subkey(k, HASH_SUBKEY_TAG, head.instance, field);
      if self.txn.get(&subkey, None).await?.is_none() {
        self
          .delete_field_expiry_if_exists(k, head.instance, field)
          .await?;
        head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
        added = added.checked_add(1).ok_or(Failure::Storage)?;
      } else if let Some(ts) = self.load_field_expiry(k, head.instance, field).await? {
        self.delete(instance_subkey(
          k,
          HASH_TTL_SUBKEY_TAG,
          head.instance,
          field,
        ))?;
        if ts <= self.now {
          added = added.checked_add(1).ok_or(Failure::Storage)?;
        }
      }
      self.put(subkey, value.to_vec())?;
    }
    Ok(added)
  }
  /// Writes one snapshot entry, returning false for an empty collection value.
  pub(crate) async fn put_snapshot_value(
    &mut self,
    k: Vec<u8>,
    value: &anydb_valkey_repl::SnapshotValue,
    expiry: u64,
  ) -> Result<bool> {
    use anydb_valkey_repl::SnapshotValue;
    if expiry > i64::MAX as u64 {
      return Err(Failure::Storage);
    }
    match value {
      SnapshotValue::String(v) => {
        self.put_expire_index(&k, expiry, IndexTarget::String)?;
        self.put(k, pack(v, expiry))?;
        Ok(true)
      }
      SnapshotValue::Hash(fields) => {
        if fields.is_empty() {
          return Ok(false);
        }
        let mut head = InstanceHead {
          expiry,
          instance: self.next_instance_id()?,
          len: 0,
          has_field_ttl: false,
        };
        let mut live_fields = Vec::with_capacity(fields.len());
        for field in fields {
          if let Some(ts) = field.expire_at_ms {
            if ts == 0 || ts > i64::MAX as u64 {
              return Err(Failure::Storage);
            }
            if self.now != 0 && ts <= self.now {
              continue;
            }
            head.has_field_ttl = true;
          }
          live_fields.push(field);
        }
        if live_fields.is_empty() {
          return Ok(false);
        }
        if !head.has_field_ttl && live_fields.len() <= inline_pack::INLINE_MAX_LEN {
          let mut refs: Vec<inline_pack::InlineRefPair<'_>> = live_fields
            .iter()
            .rev()
            .map(|f| (f.field.as_slice(), f.value.as_slice()))
            .collect();
          refs.sort_by(|a, b| a.0.cmp(b.0));
          refs.dedup_by(|a, b| a.0 == b.0);
          if let Some(encoded) = inline_pack::try_encode_inline_hash(refs.len(), refs)? {
            self.put_expire_index(&k, expiry, IndexTarget::Inline { tag: TAG_HASH })?;
            self.put(k, pack_tag(TAG_HASH, &encoded, expiry))?;
            return Ok(true);
          }
        }
        for field in &live_fields {
          let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, head.instance, &field.field);
          if self.txn.get(&subkey, None).await?.is_none() {
            head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
          }
          self.put(subkey, field.value.clone())?;
          if let Some(ts) = field.expire_at_ms {
            self.put_hash_field_expiry(&k, head.instance, &field.field, ts)?;
          }
        }
        self.put_expire_index(
          &k,
          expiry,
          IndexTarget::Collection {
            tag: TAG_HASH,
            instance: head.instance,
          },
        )?;
        self.put_instance_head(k, TAG_HASH, &head)?;
        Ok(true)
      }
      SnapshotValue::List(item_li) => list::put_list_snapshot(self, k, item_li, expiry).await,
      SnapshotValue::Set(member_li) => set::put_set_snapshot(self, k, member_li, expiry).await,
      SnapshotValue::ZSet(item_li) => zset::put_zset_snapshot(self, k, item_li, expiry).await,
      SnapshotValue::Stream(record) => stream::put_stream_snapshot(self, k, record, expiry).await,
      SnapshotValue::PathHash(path_li) => {
        pathhash::put_pathhash_snapshot(self, k, path_li, expiry).await
      }
    }
  }
  async fn load_key(&self, k: &[u8], tag: u8) -> Result<Option<(u64, Vec<u8>)>> {
    let Some(raw) = self.txn.get(k, None).await? else {
      return Ok(None);
    };
    let (expiry, kind, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(None);
    }
    if kind != tag {
      return Err(WRONGTYPE);
    }
    Ok(Some((expiry, body.to_vec())))
  }
  pub(crate) async fn run_cmd(
    &mut self,
    access: &Access,
    desc: &CmdDesc,
    args: &[CmdArg<'_>],
    abort: &AbortToken,
  ) -> Result<Reply> {
    let op = StorageOp::from_id(desc.id).ok_or(UNSUPPORTED)?;
    let write = desc.flags.is_write();
    if matches!(op, StorageOp::Mset) && (args.is_empty() || !args.len().is_multiple_of(2)) {
      return Err(SYNTAX);
    }
    match desc.keys {
      KeyExtract::First => {
        let first = args.first().ok_or(SYNTAX)?;
        access.check(first.as_bytes(), write)?;
      }
      KeyExtract::All { step } => {
        for arg in args.iter().step_by(step as usize) {
          access.check(arg.as_bytes(), write)?;
        }
      }
      KeyExtract::None | KeyExtract::NumKeys { .. } => {}
    }
    match op {
      StorageOp::Expire(cmd) => self.expire_cmd(cmd, args).await,
      StorageOp::ExpireQuery(cmd) => self.expire_query_cmd(cmd, args).await,
      StorageOp::MsetNx => self.msetnx(access, args).await,
      StorageOp::MsetEx => self.msetex(access, args).await,
      StorageOp::Lcs => self.lcs(access, args, abort).await,
      StorageOp::PathHash(cmd) => self.pathhash(cmd, args).await,
      StorageOp::Bit(cmd) => self.bit_cmd(cmd, access, args).await,
      StorageOp::StringCond(cmd) => self.string_cond_cmd(cmd, args).await,
      StorageOp::Dump(cmd) => self.dump_cmd(cmd, args).await,
      StorageOp::KeyOps(cmd) => self.key_ops_cmd(access, cmd, args).await,
      StorageOp::Sort(cmd) => self.sort_cmd(access, cmd, args).await,
      StorageOp::Stream(cmd) => self.stream_cmd(cmd, access, args).await,
      StorageOp::StreamGroup(cmd) => self.stream_group_cmd(cmd, access, args).await,
      StorageOp::Geo(cmd) => self.geo_cmd(access, cmd, args).await,
      StorageOp::Hash(cmd) => self.hash_ops(cmd, args).await,
      StorageOp::HashTtl(cmd) => self.hash_ttl(cmd, args).await,
      StorageOp::ListMove(cmd) => self.list_move_cmd(access, cmd, args).await,
      StorageOp::ListOp(cmd) => self.list_op_cmd(cmd, args).await,
      StorageOp::SetOps(cmd) => self.set_ops(access, cmd, args).await,
      StorageOp::SetAlg(cmd) => self.set_alg(access, cmd, args).await,
      StorageOp::ZsetAlg(cmd) => self.zset_alg(access, cmd, args).await,
      StorageOp::ZsetOp(cmd) => self.zset_ops(access, cmd, args).await,
      StorageOp::ZsetRange(cmd) => self.zset_range_cmd(access, cmd, args).await,
      StorageOp::Coll(cmd) => self.collection(cmd, args).await,
      StorageOp::Hll(cmd) => self.hll(access, cmd, args).await,
      StorageOp::StringRange(cmd) => self.string_range_cmd(cmd, args).await,
      StorageOp::Mset => {
        for [raw, value] in args.as_chunks::<2>().0 {
          self.put(key(self.head, raw.as_bytes()), pack(value.as_bytes(), 0))?;
        }
        Ok(Reply::status(OK))
      }
      StorageOp::Multi(multi) => {
        let mut keys: Vec<_> = args.iter().map(|a| key(self.head, a.as_bytes())).collect();
        if write {
          keys.sort_unstable();
          keys.dedup();
        }
        let refs: Vec<_> = keys.iter().map(Vec::as_slice).collect();
        let values = self.txn.batch_get(&refs, None).await?;
        if matches!(multi, MultiOp::Mget) {
          return values
            .into_iter()
            .map(|v| bulk(v, self.now))
            .collect::<Result<_>>()
            .map(Reply::Array);
        }
        let mut count = 0;
        for (k, value) in keys.into_iter().zip(values) {
          if let Some(v) = value
            && live(&v, self.now)?
          {
            if matches!(multi, MultiOp::Del) {
              let (expiry, ..) = split(&v)?;
              self.delete_expire_index(&k, expiry)?;
              self.delete(k)?;
            }
            count += 1;
          }
        }
        Ok(Reply::Integer(count))
      }
      StorageOp::Set => {
        let first = args.first().ok_or(SYNTAX)?;
        let k = key(self.head, first.as_bytes());
        self.exec_set_ext(k, args).await
      }
      StorageOp::Get => {
        let first = args.first().ok_or(SYNTAX)?;
        let k = key(self.head, first.as_bytes());
        let old = self.txn.get(&k, None).await?;
        Ok(
          live_string(old.as_deref(), self.now)?
            .map_or(Reply::NullBulk, |body| Reply::Bulk(body.to_vec())),
        )
      }
      StorageOp::Incr(incr) => {
        let first = args.first().ok_or(SYNTAX)?;
        let k = key(self.head, first.as_bytes());
        let old = self.txn.get(&k, None).await?;
        let value = old
          .as_deref()
          .map(split)
          .transpose()?
          .filter(|(expires, ..)| *expires == 0 || *expires > self.now);
        self.incr_cmd(incr, k, value, args).await
      }
    }
  }
}
