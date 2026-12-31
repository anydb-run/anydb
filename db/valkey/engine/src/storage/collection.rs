//! Hash, list, set and sorted-set command execution inside one transaction.
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;

use super::{
  Batch, Failure, HASH_SUBKEY_TAG, InstanceHead, Result, SYNTAX, TAG_HASH, count_reply,
  instance_subkey, instance_subkey_prefix, prefix_end,
};

#[derive(Clone, Copy)]
pub(super) enum HashCmd {
  Hset,
  Hget,
  Hdel,
  Hgetall,
  Hlen,
}

#[derive(Clone, Copy)]
pub(super) enum ListCmd {
  Lpush,
  Rpush,
  Lpop,
  Rpop,
  Lrange,
  Llen,
}

#[derive(Clone, Copy)]
pub(super) enum SetCmd {
  Sadd,
  Srem,
  Smembers,
  Sismember,
  Scard,
}

#[derive(Clone, Copy)]
pub(super) enum ZsetCmd {
  Zadd,
  Zrem,
  Zscore,
  Zcard,
}

#[derive(Clone, Copy)]
pub(super) enum CollectionCmd {
  Hash(HashCmd),
  List(ListCmd),
  Set(SetCmd),
  Zset(ZsetCmd),
}

impl<'a, K: KvStore> Batch<'a, K> {
  pub(super) async fn collection(
    &mut self,
    cmd: CollectionCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    let first = args.first().ok_or(SYNTAX)?;
    let k = super::key(self.head, first.as_bytes());
    match cmd {
      CollectionCmd::Hash(op) => self.hash(op, k, args).await,
      CollectionCmd::List(op) => self.list(op, k, args).await,
      CollectionCmd::Set(op) => self.set(op, k, args).await,
      CollectionCmd::Zset(op) => self.zset(op, k, args).await,
    }
  }
  async fn hash(&mut self, cmd: HashCmd, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let head = self.load_instance_head(&k, TAG_HASH).await?;
    match cmd {
      HashCmd::Hset => {
        if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
          return Err(SYNTAX);
        }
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
        count_reply(usize::try_from(added).map_err(|_| Failure::Storage)?)
      }
      HashCmd::Hget => {
        let Some(head) = head else {
          return Ok(Reply::NullBulk);
        };
        let field = args.get(1).ok_or(SYNTAX)?.as_bytes();
        let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, head.instance, field);
        let Some(val) = self.txn.get(&subkey, None).await? else {
          return Ok(Reply::NullBulk);
        };
        if head.has_field_ttl
          && let Some(ts) = self.load_field_expiry(&k, head.instance, field).await?
          && ts <= self.now
        {
          return Ok(Reply::NullBulk);
        }
        Ok(Reply::Bulk(val))
      }
      HashCmd::Hdel => {
        let Some(mut head) = head else {
          return Ok(Reply::Integer(0));
        };
        let mut removed = 0_u64;
        let mut dirty_head = false;
        for arg in &args[1..] {
          let field = arg.as_bytes();
          let subkey = instance_subkey(&k, HASH_SUBKEY_TAG, head.instance, field);
          if self.txn.get(&subkey, None).await?.is_some() {
            let expired = if head.has_field_ttl {
              match self.load_field_expiry(&k, head.instance, field).await? {
                Some(ts) => {
                  self.delete(instance_subkey(
                    &k,
                    super::hash_ttl::HASH_TTL_SUBKEY_TAG,
                    head.instance,
                    field,
                  ))?;
                  ts <= self.now
                }
                None => false,
              }
            } else {
              false
            };
            self.delete(subkey)?;
            head.len = head.len.checked_sub(1).ok_or(Failure::Storage)?;
            dirty_head = true;
            if !expired {
              removed = removed.checked_add(1).ok_or(Failure::Storage)?;
            }
          }
        }
        if !dirty_head {
          return Ok(Reply::Integer(0));
        }
        if head.len == 0 {
          self.delete_expire_index(&k, head.expiry)?;
          self.delete(k)?;
        } else {
          self.put_instance_head(k, TAG_HASH, &head)?;
        }
        count_reply(usize::try_from(removed).map_err(|_| Failure::Storage)?)
      }
      HashCmd::Hgetall => {
        let Some(head) = head else {
          return Ok(Reply::Map(Vec::new()));
        };
        let prefix = instance_subkey_prefix(&k, HASH_SUBKEY_TAG, head.instance);
        let end = prefix_end(&prefix);
        let limit = usize::try_from(head.len).map_err(|_| Failure::Storage)?;
        let mut pairs = Vec::with_capacity(limit.min(64));
        let mut total_scanned = 0_usize;
        let mut cursor = prefix.clone();
        let mut batch = KvBatch::new();
        loop {
          let remaining = limit.checked_sub(total_scanned).ok_or(Failure::Storage)?;
          let status = self
            .txn
            .scan_into(
              &KeyRange::forward(cursor.clone(), end.clone(), remaining),
              &mut batch,
              None,
            )
            .await?;
          if head.has_field_ttl {
            let mut page_fields: Vec<&[u8]> = Vec::with_capacity(batch.len());
            for (key, _) in batch.iter() {
              page_fields.push(
                key
                  .strip_prefix(prefix.as_slice())
                  .ok_or(Failure::Storage)?,
              );
            }
            let expiries = self
              .batch_load_field_expiries(&k, head.instance, &page_fields)
              .await?;
            for (((_, val), &field), expiry) in batch.iter().zip(page_fields.iter()).zip(expiries) {
              total_scanned = total_scanned.checked_add(1).ok_or(Failure::Storage)?;
              if expiry.is_some_and(|ts| ts <= self.now) {
                continue;
              }
              pairs.push((Reply::Bulk(field.to_vec()), Reply::Bulk(val.to_vec())));
            }
          }
          if !head.has_field_ttl {
            for (key, val) in batch.iter() {
              let field = key
                .strip_prefix(prefix.as_slice())
                .ok_or(Failure::Storage)?;
              pairs.push((Reply::Bulk(field.to_vec()), Reply::Bulk(val.to_vec())));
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
              let last = batch
                .iter()
                .last()
                .map(|(key, _)| key)
                .ok_or(Failure::Storage)?;
              let mut next = last.to_vec();
              next.push(0);
              if next >= end {
                return Err(Failure::Storage);
              }
              cursor = next;
            }
          }
        }
        if !head.has_field_ttl && pairs.len() as u64 != head.len {
          return Err(Failure::Storage);
        }
        Ok(Reply::Map(pairs))
      }
      HashCmd::Hlen => {
        let Some(head) = head else {
          return Ok(Reply::Integer(0));
        };
        let live = if head.has_field_ttl {
          let expired = self.count_expired_hash_fields(&k, head.instance).await?;
          head.len.checked_sub(expired).ok_or(Failure::Storage)?
        } else {
          head.len
        };
        count_reply(usize::try_from(live).map_err(|_| Failure::Storage)?)
      }
    }
  }
}
