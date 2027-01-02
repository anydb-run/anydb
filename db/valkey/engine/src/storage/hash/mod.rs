//! Extended hash field commands sharing the instance-scoped layout in `collection.rs`.

mod scan;

use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use itoa::Buffer;

use super::{
  Batch, Failure, HASH_SUBKEY_TAG, INSTANCE_ID_LEN, InstanceHead, OK, Result, SYNTAX, TAG_HASH,
  WRONGTYPE, count_reply, decode_instance_head_ext,
  hash_ttl::HASH_TTL_SUBKEY_TAG,
  incr::{NAN_OR_INF, format_float, parse_finite_float},
  inline_pack::{
    ENC_INLINE, ENC_OUTLINE, INLINE_MAX_LEN, InlineRefPair, inline_hash_get, inline_hash_get_many,
    try_encode_inline_hash,
  },
  inline_state::HashState,
  instance_subkey, key, number, pack_tag, split,
};

const NUMFIELDS_POSITIVE: Failure =
  Failure::Command("ERR Parameter `numfields` should be greater than 0");
const NUMFIELDS_MISMATCH: Failure =
  Failure::Command("ERR The `numfields` parameter should match the number of arguments");
const HASH_NOT_INT: Failure = Failure::Command("ERR hash value is not an integer");
const HASH_OVERFLOW: Failure = Failure::Command("ERR increment or decrement would overflow");
const HASH_NOT_FLOAT: Failure = Failure::Command("ERR hash value is not a float");

/// Upper bound on field subkeys fetched in one `batch_get` call.
const HASH_BATCH_LIMIT: usize = 1024;

/// Dispatched command variants for extended hash operations.
#[derive(Clone, Copy)]
pub(super) enum HashOpCmd {
  Hexists,
  Hgetdel,
  Hincrby,
  Hincrbyfloat,
  Hkeys,
  Hmget,
  Hmset,
  Hrandfield,
  Hscan,
  Hsetnx,
  Hstrlen,
  Hvals,
}

fn parse_stored_float(raw: &[u8]) -> Result<f64> {
  if raw.is_empty() || raw.iter().any(|b| b.is_ascii_whitespace() || *b == 0) {
    return Err(HASH_NOT_FLOAT);
  }
  let text = str::from_utf8(raw).map_err(|_| HASH_NOT_FLOAT)?;
  let value = text.parse::<f64>().map_err(|_| HASH_NOT_FLOAT)?;
  if value.is_nan() {
    return Err(HASH_NOT_FLOAT);
  }
  if !value.is_finite() {
    return Err(NAN_OR_INF);
  }
  Ok(if value == 0.0 { 0.0 } else { value })
}

fn parse_hgetdel_fields<'a, 'b>(args: &'a [CmdArg<'b>]) -> Result<&'a [CmdArg<'b>]> {
  if args.len() < 4 || !args[1].as_bytes().eq_ignore_ascii_case(b"FIELDS") {
    return Err(SYNTAX);
  }
  let numfields = number::<i64>(args[2].as_bytes())?;
  if numfields <= 0 {
    return Err(NUMFIELDS_POSITIVE);
  }
  let fields = &args[3..];
  let expected = usize::try_from(numfields).map_err(|_| NUMFIELDS_MISMATCH)?;
  if fields.len() != expected {
    return Err(NUMFIELDS_MISMATCH);
  }
  Ok(fields)
}

fn dedup_fields<'a>(fields: &'a [CmdArg<'_>]) -> Vec<&'a [u8]> {
  let mut unique = Vec::with_capacity(fields.len());
  let mut seen = HashSet::with_capacity(fields.len());
  for arg in fields {
    let field = arg.as_bytes();
    if seen.insert(field) {
      unique.push(field);
    }
  }
  unique
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Dispatches extended hash commands inside the active transaction.
  pub(super) async fn hash_ops(&mut self, cmd: HashOpCmd, args: &[CmdArg<'_>]) -> Result<Reply> {
    let first = args.first().ok_or(SYNTAX)?;
    let k = key(self.head, first.as_bytes());
    match cmd {
      HashOpCmd::Hexists => self.hash_exists(&k, args).await,
      HashOpCmd::Hgetdel => self.hash_getdel(k, args).await,
      HashOpCmd::Hincrby => self.hash_incrby(k, args).await,
      HashOpCmd::Hincrbyfloat => self.hash_incrbyfloat(k, args).await,
      HashOpCmd::Hkeys => self.hash_keys_or_vals(&k, args, false).await,
      HashOpCmd::Hmget => self.hash_mget(&k, args).await,
      HashOpCmd::Hmset => self.hash_mset(k, args).await,
      HashOpCmd::Hrandfield => self.hash_randfield(&k, args).await,
      HashOpCmd::Hscan => self.hash_scan(&k, args).await,
      HashOpCmd::Hsetnx => self.hash_setnx(k, args).await,
      HashOpCmd::Hstrlen => self.hash_strlen(&k, args).await,
      HashOpCmd::Hvals => self.hash_keys_or_vals(&k, args, true).await,
    }
  }

  async fn batch_read_hash_fields<'b>(
    &self,
    k: &[u8],
    head: InstanceHead,
    unique: &[&'b [u8]],
  ) -> Result<HashMap<&'b [u8], Vec<u8>>> {
    let mut values = HashMap::with_capacity(unique.len());
    let prefix_len = k.len() + 1 + INSTANCE_ID_LEN;
    let inst_bytes = head.instance.to_le_bytes();
    let mut subkey_buf = Vec::new();
    let mut spans = Vec::with_capacity(unique.len().min(HASH_BATCH_LIMIT));
    for group in unique.chunks(HASH_BATCH_LIMIT) {
      subkey_buf.clear();
      spans.clear();
      for &field in group {
        let start = subkey_buf.len();
        subkey_buf.reserve(prefix_len + field.len());
        subkey_buf.extend_from_slice(k);
        subkey_buf.push(HASH_SUBKEY_TAG);
        subkey_buf.extend_from_slice(&inst_bytes);
        subkey_buf.extend_from_slice(field);
        spans.push((start, subkey_buf.len()));
      }
      let refs: Vec<&[u8]> = spans
        .iter()
        .map(|&(start, end)| &subkey_buf[start..end])
        .collect();
      let found = self.txn.batch_get(&refs, None).await?;
      if found.len() != group.len() {
        return Err(Failure::Storage);
      }
      if head.has_field_ttl {
        let expiries = self
          .batch_load_field_expiries(k, head.instance, group)
          .await?;
        for ((&field, val), expiry) in group.iter().zip(found).zip(expiries) {
          if let Some(body) = val
            && !expiry.is_some_and(|ts| ts <= self.now)
          {
            values.insert(field, body);
          }
        }
      } else {
        for (&field, val) in group.iter().zip(found) {
          if let Some(body) = val {
            values.insert(field, body);
          }
        }
      }
    }
    Ok(values)
  }

  /// Reads one hash field while respecting parent expiry, `WRONGTYPE`, inline layout,
  /// and per-field TTL in a single KV batch when field TTLs are enabled.
  pub(super) async fn load_hash_field(&self, k: &[u8], field: &[u8]) -> Result<Option<Vec<u8>>> {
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
    if body.first().copied() == Some(ENC_INLINE) {
      return Ok(inline_hash_get(body, field)?.map(<[u8]>::to_vec));
    }
    let (instance, _, has_field_ttl) = decode_instance_head_ext(body)?;
    let val_key = instance_subkey(k, HASH_SUBKEY_TAG, instance, field);
    if !has_field_ttl {
      return Ok(self.txn.get(&val_key, None).await?);
    }
    let ttl_key = instance_subkey(k, HASH_TTL_SUBKEY_TAG, instance, field);
    let mut found = self
      .txn
      .batch_get(&[val_key.as_slice(), ttl_key.as_slice()], None)
      .await?;
    if found.len() != 2 {
      return Err(Failure::Storage);
    }
    let ttl_raw = found.pop().flatten();
    let Some(val) = found.pop().flatten() else {
      return Ok(None);
    };
    if let Some(raw_ts) = ttl_raw {
      let ts = super::hash_ttl::decode_field_expiry(&raw_ts)?;
      if ts <= self.now {
        return Ok(None);
      }
    }
    Ok(Some(val))
  }

  pub(super) async fn hash_set_fields(
    &mut self,
    k: Vec<u8>,
    pairs: &[[CmdArg<'_>; 2]],
  ) -> Result<usize> {
    match self.load_hash_state(&k).await? {
      None => {
        if pairs.len() <= INLINE_MAX_LEN {
          let mut map: HashMap<&[u8], &[u8]> = HashMap::with_capacity(pairs.len());
          for [f_arg, v_arg] in pairs {
            map.insert(f_arg.as_bytes(), v_arg.as_bytes());
          }
          let mut sorted: Vec<InlineRefPair<'_>> = map.into_iter().collect();
          sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));
          let added = sorted.len();
          if let Some(encoded) = try_encode_inline_hash(added, sorted.iter().copied())? {
            self.put(k, pack_tag(TAG_HASH, &encoded, 0))?;
            return Ok(added);
          }
        }
        let mut head = InstanceHead {
          expiry: 0,
          instance: self.next_instance_id()?,
          len: 0,
          has_field_ttl: false,
        };
        let added = self
          .write_hash_fields(
            &k,
            &mut head,
            pairs.iter().map(|p| (p[0].as_bytes(), p[1].as_bytes())),
          )
          .await?;
        self.put_instance_head(k, TAG_HASH, &head)?;
        usize::try_from(added).map_err(|_| Failure::Storage)
      }
      Some(HashState::Inline {
        expiry,
        mut entries,
      }) => {
        let mut added = 0_usize;
        for [f_arg, v_arg] in pairs {
          let field = f_arg.as_bytes();
          let val = v_arg.as_bytes();
          match entries.binary_search_by(|(f, _)| f.as_slice().cmp(field)) {
            Ok(idx) => entries[idx].1 = val.to_vec(),
            Err(idx) => {
              entries.insert(idx, (field.to_vec(), val.to_vec()));
              added = added.checked_add(1).ok_or(Failure::Storage)?;
            }
          }
        }
        self.save_hash_entries(k, expiry, entries)?;
        Ok(added)
      }
      Some(HashState::Outline(mut head)) => {
        let added = self
          .write_hash_fields(
            &k,
            &mut head,
            pairs.iter().map(|p| (p[0].as_bytes(), p[1].as_bytes())),
          )
          .await?;
        if added > 0 {
          self.put_instance_head(k, TAG_HASH, &head)?;
        }
        usize::try_from(added).map_err(|_| Failure::Storage)
      }
    }
  }

  async fn hash_exists(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 2 {
      return Err(SYNTAX);
    }
    let found = self.load_hash_field(k, args[1].as_bytes()).await?.is_some();
    Ok(Reply::Integer(i64::from(found)))
  }

  async fn hash_strlen(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 2 {
      return Err(SYNTAX);
    }
    let len = self
      .load_hash_field(k, args[1].as_bytes())
      .await?
      .map_or(0, |val| val.len());
    count_reply(len)
  }

  async fn hash_mget(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 2 {
      return Err(SYNTAX);
    }
    let req = &args[1..];
    let Some(raw) = self.txn.get(k, None).await? else {
      return Ok(Reply::Array(vec![Reply::NullBulk; req.len()]));
    };
    let (expiry, tag, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(Reply::Array(vec![Reply::NullBulk; req.len()]));
    }
    if tag != TAG_HASH {
      return Err(WRONGTYPE);
    }
    let head = match body.first().copied() {
      Some(ENC_INLINE) => {
        const STACK_FIELDS: usize = 16;
        if req.len() <= STACK_FIELDS {
          let mut targets = [b"".as_slice(); STACK_FIELDS];
          let mut found = [None; STACK_FIELDS];
          for (idx, arg) in req.iter().enumerate() {
            targets[idx] = arg.as_bytes();
          }
          inline_hash_get_many(body, &targets[..req.len()], &mut found[..req.len()])?;
          return Ok(Reply::Array(
            found[..req.len()]
              .iter()
              .map(|val| val.map_or(Reply::NullBulk, |bytes| Reply::Bulk(bytes.to_vec())))
              .collect(),
          ));
        }
        let targets: Vec<&[u8]> = req.iter().map(CmdArg::as_bytes).collect();
        let mut found = vec![None; req.len()];
        inline_hash_get_many(body, &targets, &mut found)?;
        return Ok(Reply::Array(
          found
            .into_iter()
            .map(|val| val.map_or(Reply::NullBulk, |bytes| Reply::Bulk(bytes.to_vec())))
            .collect(),
        ));
      }
      Some(ENC_OUTLINE) => {
        let (instance, len, has_field_ttl) = decode_instance_head_ext(body)?;
        InstanceHead {
          expiry,
          instance,
          len,
          has_field_ttl,
        }
      }
      _ => return Err(Failure::Storage),
    };
    let mut unique = Vec::with_capacity(req.len());
    let mut remaining: HashMap<&[u8], usize> = HashMap::with_capacity(req.len());
    for arg in req {
      let field = arg.as_bytes();
      match remaining.get_mut(field) {
        Some(count) => *count += 1,
        None => {
          remaining.insert(field, 1);
          unique.push(field);
        }
      }
    }
    let mut values = self.batch_read_hash_fields(k, head, &unique).await?;
    let mut out = Vec::with_capacity(req.len());
    for arg in req {
      let field = arg.as_bytes();
      let reply = if let Some(left) = remaining.get_mut(field) {
        *left -= 1;
        if *left == 0 {
          values.remove(field).map_or(Reply::NullBulk, Reply::Bulk)
        } else {
          values
            .get(field)
            .map_or(Reply::NullBulk, |val| Reply::Bulk(val.clone()))
        }
      } else {
        Reply::NullBulk
      };
      out.push(reply);
    }
    Ok(Reply::Array(out))
  }

  async fn hash_mset(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
      return Err(SYNTAX);
    }
    self
      .hash_set_fields(k, args[1..].as_chunks::<2>().0)
      .await?;
    Ok(Reply::status(OK))
  }

  async fn hash_setnx(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 3 {
      return Err(SYNTAX);
    }
    let field = args[1].as_bytes();
    let value = args[2].as_bytes();
    let mut head = match self.load_hash_state(&k).await? {
      None => {
        if let Some(encoded) = try_encode_inline_hash(1, [(field, value)])? {
          self.put(k, pack_tag(TAG_HASH, &encoded, 0))?;
          return Ok(Reply::Integer(1));
        }
        let head = InstanceHead {
          expiry: 0,
          instance: self.next_instance_id()?,
          len: 1,
          has_field_ttl: false,
        };
        let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, head.instance, field);
        self.put(subkey, value.to_vec())?;
        self.put_instance_head(k, TAG_HASH, &head)?;
        return Ok(Reply::Integer(1));
      }
      Some(HashState::Inline {
        expiry,
        mut entries,
      }) => {
        return match entries.binary_search_by(|(f, _)| f.as_slice().cmp(field)) {
          Ok(_) => Ok(Reply::Integer(0)),
          Err(idx) => {
            entries.insert(idx, (field.to_vec(), value.to_vec()));
            self.save_hash_entries(k, expiry, entries)?;
            Ok(Reply::Integer(1))
          }
        };
      }
      Some(HashState::Outline(head)) => head,
    };
    let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, head.instance, field);
    if self.txn.get(&subkey, None).await?.is_some() {
      let expired = if head.has_field_ttl {
        match self.load_field_expiry(&k, head.instance, field).await? {
          Some(ts) if ts <= self.now => {
            self.delete(instance_subkey(
              &k,
              HASH_TTL_SUBKEY_TAG,
              head.instance,
              field,
            ))?;
            true
          }
          _ => false,
        }
      } else {
        false
      };
      if !expired {
        return Ok(Reply::Integer(0));
      }
      self.put(subkey, value.to_vec())?;
      return Ok(Reply::Integer(1));
    }
    head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
    self.put(subkey, value.to_vec())?;
    self.put_instance_head(k, TAG_HASH, &head)?;
    Ok(Reply::Integer(1))
  }

  async fn hash_getdel(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let fields = parse_hgetdel_fields(args)?;
    let mut head = match self.load_hash_state(&k).await? {
      None => return Ok(Reply::Array(vec![Reply::NullBulk; fields.len()])),
      Some(HashState::Inline {
        expiry,
        mut entries,
      }) => {
        let mut out = Vec::with_capacity(fields.len());
        let mut dirty = false;
        for arg in fields {
          match entries.binary_search_by(|(f, _)| f.as_slice().cmp(arg.as_bytes())) {
            Ok(idx) => {
              let (_, val) = entries.remove(idx);
              dirty = true;
              out.push(Reply::Bulk(val));
            }
            Err(_missing) => out.push(Reply::NullBulk),
          }
        }
        if dirty {
          self.save_hash_entries(k, expiry, entries)?;
        }
        return Ok(Reply::Array(out));
      }
      Some(HashState::Outline(head)) => head,
    };
    let unique = dedup_fields(fields);
    if !head.has_field_ttl {
      let mut values = self.batch_read_hash_fields(&k, head, &unique).await?;
      let mut out = Vec::with_capacity(fields.len());
      let mut removed = 0_u64;
      for arg in fields {
        let field = arg.as_bytes();
        match values.remove(field) {
          Some(body) => {
            let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, head.instance, field);
            self.delete(subkey)?;
            head.len = head.len.checked_sub(1).ok_or(Failure::Storage)?;
            removed = removed.checked_add(1).ok_or(Failure::Storage)?;
            out.push(Reply::Bulk(body));
          }
          None => out.push(Reply::NullBulk),
        }
      }
      if removed > 0 {
        if head.len == 0 {
          self.delete_expire_index(&k, head.expiry)?;
          self.delete(k)?;
        } else {
          self.put_instance_head(k, TAG_HASH, &head)?;
        }
      }
      return Ok(Reply::Array(out));
    }
    let mut dirty = false;
    let mut out = Vec::with_capacity(fields.len());
    for arg in fields {
      let field = arg.as_bytes();
      let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, head.instance, field);
      let Some(body) = self.txn.get(&subkey, None).await? else {
        out.push(Reply::NullBulk);
        continue;
      };
      let expired = match self.load_field_expiry(&k, head.instance, field).await? {
        Some(ts) => {
          self.delete(instance_subkey(
            &k,
            HASH_TTL_SUBKEY_TAG,
            head.instance,
            field,
          ))?;
          ts <= self.now
        }
        None => false,
      };
      self.delete(subkey)?;
      head.len = head.len.checked_sub(1).ok_or(Failure::Storage)?;
      dirty = true;
      out.push(if expired {
        Reply::NullBulk
      } else {
        Reply::Bulk(body)
      });
    }
    if dirty {
      if head.len == 0 {
        self.delete_expire_index(&k, head.expiry)?;
        self.delete(k)?;
      } else {
        self.put_instance_head(k, TAG_HASH, &head)?;
      }
    }
    Ok(Reply::Array(out))
  }

  async fn hash_incrby(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 3 {
      return Err(SYNTAX);
    }
    let field = args[1].as_bytes();
    let delta = number::<i64>(args[2].as_bytes())?;
    let mut head = match self.load_hash_state(&k).await? {
      None => {
        let formatted = Buffer::new().format(delta).as_bytes().to_vec();
        if let Some(encoded) = try_encode_inline_hash(1, [(field, formatted.as_slice())])? {
          self.put(k, pack_tag(TAG_HASH, &encoded, 0))?;
          return Ok(Reply::Integer(delta));
        }
        let head = InstanceHead {
          expiry: 0,
          instance: self.next_instance_id()?,
          len: 1,
          has_field_ttl: false,
        };
        let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, head.instance, field);
        self.put(subkey, formatted)?;
        self.put_instance_head(k, TAG_HASH, &head)?;
        return Ok(Reply::Integer(delta));
      }
      Some(HashState::Inline {
        expiry,
        mut entries,
      }) => {
        let next = match entries.binary_search_by(|(f, _)| f.as_slice().cmp(field)) {
          Ok(idx) => {
            let current = number::<i64>(&entries[idx].1).map_err(|_| HASH_NOT_INT)?;
            let next = current.checked_add(delta).ok_or(HASH_OVERFLOW)?;
            entries[idx].1 = Buffer::new().format(next).as_bytes().to_vec();
            next
          }
          Err(idx) => {
            entries.insert(
              idx,
              (
                field.to_vec(),
                Buffer::new().format(delta).as_bytes().to_vec(),
              ),
            );
            delta
          }
        };
        self.save_hash_entries(k, expiry, entries)?;
        return Ok(Reply::Integer(next));
      }
      Some(HashState::Outline(head)) => head,
    };
    let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, head.instance, field);
    let existing = self.txn.get(&subkey, None).await?;
    let next = match existing {
      Some(raw) => {
        let expired = if head.has_field_ttl {
          match self.load_field_expiry(&k, head.instance, field).await? {
            Some(ts) if ts <= self.now => {
              self.delete(instance_subkey(
                &k,
                HASH_TTL_SUBKEY_TAG,
                head.instance,
                field,
              ))?;
              true
            }
            _ => false,
          }
        } else {
          false
        };
        if expired {
          delta
        } else {
          let current = number::<i64>(&raw).map_err(|_| HASH_NOT_INT)?;
          current.checked_add(delta).ok_or(HASH_OVERFLOW)?
        }
      }
      None => {
        head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
        self.put_instance_head(k, TAG_HASH, &head)?;
        delta
      }
    };
    self.put(subkey, Buffer::new().format(next).as_bytes().to_vec())?;
    Ok(Reply::Integer(next))
  }

  async fn hash_incrbyfloat(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 3 {
      return Err(SYNTAX);
    }
    let field = args[1].as_bytes();
    let delta = parse_finite_float(args[2].as_bytes())?;
    let mut head = match self.load_hash_state(&k).await? {
      None => {
        let formatted = format_float(delta).into_bytes();
        if let Some(encoded) = try_encode_inline_hash(1, [(field, formatted.as_slice())])? {
          self.put(k, pack_tag(TAG_HASH, &encoded, 0))?;
          return Ok(Reply::Bulk(formatted));
        }
        let head = InstanceHead {
          expiry: 0,
          instance: self.next_instance_id()?,
          len: 1,
          has_field_ttl: false,
        };
        let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, head.instance, field);
        self.put(subkey, formatted.clone())?;
        self.put_instance_head(k, TAG_HASH, &head)?;
        return Ok(Reply::Bulk(formatted));
      }
      Some(HashState::Inline {
        expiry,
        mut entries,
      }) => {
        let (idx_res, current) = match entries.binary_search_by(|(f, _)| f.as_slice().cmp(field)) {
          Ok(idx) => (Ok(idx), parse_stored_float(&entries[idx].1)?),
          Err(idx) => (Err(idx), 0.0),
        };
        let next = current + delta;
        if !next.is_finite() {
          return Err(NAN_OR_INF);
        }
        let normalized = if next == 0.0 { 0.0 } else { next };
        let formatted = format_float(normalized).into_bytes();
        match idx_res {
          Ok(idx) => entries[idx].1 = formatted.clone(),
          Err(idx) => entries.insert(idx, (field.to_vec(), formatted.clone())),
        }
        self.save_hash_entries(k, expiry, entries)?;
        return Ok(Reply::Bulk(formatted));
      }
      Some(HashState::Outline(head)) => head,
    };
    let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, head.instance, field);
    let existing = self.txn.get(&subkey, None).await?;
    let current = match existing {
      Some(raw) => {
        let expired = if head.has_field_ttl {
          match self.load_field_expiry(&k, head.instance, field).await? {
            Some(ts) if ts <= self.now => {
              self.delete(instance_subkey(
                &k,
                HASH_TTL_SUBKEY_TAG,
                head.instance,
                field,
              ))?;
              true
            }
            _ => false,
          }
        } else {
          false
        };
        if expired {
          0.0
        } else {
          parse_stored_float(&raw)?
        }
      }
      None => {
        head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
        self.put_instance_head(k, TAG_HASH, &head)?;
        0.0
      }
    };
    let next = current + delta;
    if !next.is_finite() {
      return Err(NAN_OR_INF);
    }
    let normalized = if next == 0.0 { 0.0 } else { next };
    let formatted = format_float(normalized).into_bytes();
    self.put(subkey, formatted.clone())?;
    Ok(Reply::Bulk(formatted))
  }
}
