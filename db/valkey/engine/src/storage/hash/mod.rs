//! Extended hash field commands sharing the instance-scoped layout in `collection.rs`.

mod scan;

use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use itoa::Buffer;

use super::{
  Batch, Failure, HASH_SUBKEY_TAG, InstanceHead, OK, Result, SYNTAX, TAG_HASH, count_reply,
  hash_ttl::HASH_TTL_SUBKEY_TAG,
  incr::{NAN_OR_INF, format_float, parse_finite_float},
  instance_subkey, key, number,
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
    let mut subkeys = Vec::with_capacity(unique.len().min(HASH_BATCH_LIMIT));
    for group in unique.chunks(HASH_BATCH_LIMIT) {
      subkeys.clear();
      for &field in group {
        subkeys.push(instance_subkey(k, HASH_SUBKEY_TAG, head.instance, field));
      }
      let refs: Vec<&[u8]> = subkeys.iter().map(Vec::as_slice).collect();
      let found = self.txn.batch_get(&refs, None).await?;
      if found.len() != group.len() {
        return Err(Failure::Storage);
      }
      let expiries = if head.has_field_ttl {
        self
          .batch_load_field_expiries(k, head.instance, group)
          .await?
      } else {
        vec![None; group.len()]
      };
      for ((&field, val), expiry) in group.iter().zip(found).zip(expiries) {
        if let Some(body) = val
          && !expiry.is_some_and(|ts| ts <= self.now)
        {
          values.insert(field, body);
        }
      }
    }
    Ok(values)
  }

  async fn hash_exists(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 2 {
      return Err(SYNTAX);
    }
    let Some(head) = self.load_instance_head(k, TAG_HASH).await? else {
      return Ok(Reply::Integer(0));
    };
    let subkey = instance_subkey(k, HASH_SUBKEY_TAG, head.instance, args[1].as_bytes());
    let exists = self.txn.get(&subkey, None).await?.is_some();
    if !exists {
      return Ok(Reply::Integer(0));
    }
    if head.has_field_ttl
      && let Some(ts) = self
        .load_field_expiry(k, head.instance, args[1].as_bytes())
        .await?
      && ts <= self.now
    {
      return Ok(Reply::Integer(0));
    }
    Ok(Reply::Integer(1))
  }

  async fn hash_strlen(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 2 {
      return Err(SYNTAX);
    }
    let Some(head) = self.load_instance_head(k, TAG_HASH).await? else {
      return Ok(Reply::Integer(0));
    };
    let subkey = instance_subkey(k, HASH_SUBKEY_TAG, head.instance, args[1].as_bytes());
    let Some(val) = self.txn.get(&subkey, None).await? else {
      return Ok(Reply::Integer(0));
    };
    if head.has_field_ttl
      && let Some(ts) = self
        .load_field_expiry(k, head.instance, args[1].as_bytes())
        .await?
      && ts <= self.now
    {
      return Ok(Reply::Integer(0));
    }
    count_reply(val.len())
  }

  async fn hash_mget(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 2 {
      return Err(SYNTAX);
    }
    let req = &args[1..];
    let Some(head) = self.load_instance_head(k, TAG_HASH).await? else {
      return Ok(Reply::Array(vec![Reply::NullBulk; req.len()]));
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
    let head = self.load_instance_head(&k, TAG_HASH).await?;
    let created = head.is_none();
    let mut head = match head {
      Some(head) => head,
      None => InstanceHead {
        expiry: 0,
        instance: self.next_instance_id()?,
        len: 0,
        has_field_ttl: false,
      },
    };
    let added = self
      .write_hash_fields(
        &k,
        &mut head,
        args[1..]
          .as_chunks::<2>()
          .0
          .iter()
          .map(|pair| (pair[0].as_bytes(), pair[1].as_bytes())),
      )
      .await?;
    if created || added > 0 {
      self.put_instance_head(k, TAG_HASH, &head)?;
    }
    Ok(Reply::status(OK))
  }

  async fn hash_setnx(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 3 {
      return Err(SYNTAX);
    }
    let field = args[1].as_bytes();
    let value = args[2].as_bytes();
    let Some(mut head) = self.load_instance_head(&k, TAG_HASH).await? else {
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
    let Some(mut head) = self.load_instance_head(&k, TAG_HASH).await? else {
      return Ok(Reply::Array(vec![Reply::NullBulk; fields.len()]));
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
    let Some(mut head) = self.load_instance_head(&k, TAG_HASH).await? else {
      let head = InstanceHead {
        expiry: 0,
        instance: self.next_instance_id()?,
        len: 1,
        has_field_ttl: false,
      };
      let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, head.instance, field);
      self.put(subkey, Buffer::new().format(delta).as_bytes().to_vec())?;
      self.put_instance_head(k, TAG_HASH, &head)?;
      return Ok(Reply::Integer(delta));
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
    let Some(mut head) = self.load_instance_head(&k, TAG_HASH).await? else {
      let head = InstanceHead {
        expiry: 0,
        instance: self.next_instance_id()?,
        len: 1,
        has_field_ttl: false,
      };
      let formatted = format_float(delta).into_bytes();
      let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, head.instance, field);
      self.put(subkey, formatted.clone())?;
      self.put_instance_head(k, TAG_HASH, &head)?;
      return Ok(Reply::Bulk(formatted));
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
