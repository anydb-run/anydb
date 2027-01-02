//! Hash field expiration commands: `HEXPIRE`, `HEXPIREAT`, `HEXPIRETIME`,
//! `HPEXPIRE`, `HPEXPIREAT`, `HPEXPIRETIME`, `HPERSIST`, `HTTL`, `HPTTL`,
//! `HGETEX`, and `HSETEX`.
//!
//! Field deadlines live in an instance-scoped sidecar subkey domain (`b'E'`)
//! alongside the existing hash value subkeys (`b'H'`). Fields without a TTL
//! store no sidecar entry, preserving zero overhead for plain hashes while
//! ensuring parent deletion, overwrite, or key expiration isolates retired
//! field deadlines automatically.

mod parse;
mod purge;

use core::result::Result as CoreResult;

use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
pub(crate) use parse::decode_field_expiry;
use parse::{
  FieldCond, FieldState, GetExExpiry, HashTtlCtx, InlineTtlMutation, KeyCond, QueryMode,
  SetExExpiry, apply_inline_hsetex, encode_field_expiry, eval_inline_hexpire, eval_inline_hgetex,
  field_expire_blocked, field_ttl_subkey, inline_hash_map_replies, inline_hsetex_blocked,
  parse_fields_exact, parse_hexpire_args, parse_hgetex_args, parse_hsetex_args,
};

use super::{
  Batch, Failure, HASH_SUBKEY_TAG, INSTANCE_ID_LEN, InstanceHead, Result, SYNTAX, TAG_HASH,
  WRONGTYPE, decode_instance_head_ext,
  expire::{ExpireUnit, ms_to_rounded_secs},
  inline_pack::{ENC_INLINE, ENC_OUTLINE},
  inline_state::HashState,
  instance_subkey, key, split,
};

/// Domain byte separating hash field expiry sidecar subkeys from field values (`b'H'`).
pub(crate) const HASH_TTL_SUBKEY_TAG: u8 = b'E';

/// Dispatched command variants for hash field expiration and TTL operations.
#[derive(Clone, Copy)]
pub(super) enum HashTtlCmd {
  Hexpire,
  HexpireAt,
  HexpireTime,
  HgetEx,
  Hpersist,
  Hpexpire,
  HpexpireAt,
  HpexpireTime,
  Hpttl,
  HsetEx,
  Httl,
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Executes any of the 11 hash field expiration and TTL commands.
  pub(super) async fn hash_ttl(&mut self, cmd: HashTtlCmd, args: &[CmdArg<'_>]) -> Result<Reply> {
    match cmd {
      HashTtlCmd::Hexpire => self.exec_hexpire(ExpireUnit::Seconds, args).await,
      HashTtlCmd::HexpireAt => self.exec_hexpire(ExpireUnit::AtSeconds, args).await,
      HashTtlCmd::Hpexpire => self.exec_hexpire(ExpireUnit::Millis, args).await,
      HashTtlCmd::HpexpireAt => self.exec_hexpire(ExpireUnit::AtMillis, args).await,
      HashTtlCmd::Httl => self.exec_httl(QueryMode::Ttl, args).await,
      HashTtlCmd::Hpttl => self.exec_httl(QueryMode::Pttl, args).await,
      HashTtlCmd::HexpireTime => self.exec_httl(QueryMode::ExpireTime, args).await,
      HashTtlCmd::HpexpireTime => self.exec_httl(QueryMode::PexpireTime, args).await,
      HashTtlCmd::Hpersist => self.exec_hpersist(args).await,
      HashTtlCmd::HgetEx => self.exec_hgetex(args).await,
      HashTtlCmd::HsetEx => self.exec_hsetex(args).await,
    }
  }

  /// Writes a field-level millisecond deadline (hook point for field expiry index).
  pub(super) fn put_hash_field_expiry(
    &mut self,
    k: &[u8],
    instance: u128,
    field: &[u8],
    expire_at_ms: u64,
  ) -> Result<()> {
    if expire_at_ms == 0 || expire_at_ms > i64::MAX as u64 {
      return Err(Failure::Storage);
    }
    self.put(
      field_ttl_subkey(k, instance, field),
      encode_field_expiry(expire_at_ms),
    )
  }

  /// Deletes a field's sidecar deadline if present, returning whether one existed.
  ///
  /// Call from `HSET` (on overwrite) and `HDEL` (on removal) to keep sidecar
  /// entries in sync without inflating plain hash field values.
  pub(super) async fn delete_field_expiry_if_exists(
    &mut self,
    k: &[u8],
    instance: u128,
    field: &[u8],
  ) -> Result<bool> {
    let subkey = field_ttl_subkey(k, instance, field);
    if self.txn.get(&subkey, None).await?.is_some() {
      self.delete(subkey)?;
      return Ok(true);
    }
    Ok(false)
  }

  /// Reads a field's stored deadline if a sidecar entry exists.
  ///
  /// Returns `Ok(None)` for persistent fields or missing sidecars, and
  /// `Ok(Some(ts))` for volatile fields (which may already be `<= self.now`).
  pub(super) async fn load_field_expiry(
    &self,
    k: &[u8],
    instance: u128,
    field: &[u8],
  ) -> Result<Option<u64>> {
    let subkey = field_ttl_subkey(k, instance, field);
    match self.txn.get(&subkey, None).await? {
      Some(raw) => Ok(Some(decode_field_expiry(&raw)?)),
      None => Ok(None),
    }
  }

  /// Reads stored deadlines for a batch of hash fields, returning `Some(ts)` for
  /// every field that has a sidecar `b'E'` entry (which may already be expired).
  pub(super) async fn batch_load_field_expiries(
    &self,
    k: &[u8],
    instance: u128,
    fields: &[&[u8]],
  ) -> Result<Vec<Option<u64>>> {
    let inst_bytes = instance.to_le_bytes();
    let prefix_len = k.len() + 1 + INSTANCE_ID_LEN;
    let mut buf = Vec::with_capacity(fields.len() * (prefix_len + 16));
    let mut spans = Vec::with_capacity(fields.len());
    for &field in fields {
      let start = buf.len();
      buf.extend_from_slice(k);
      buf.push(HASH_TTL_SUBKEY_TAG);
      buf.extend_from_slice(&inst_bytes);
      buf.extend_from_slice(field);
      spans.push((start, buf.len()));
    }
    let refs: Vec<&[u8]> = spans.iter().map(|&(s, e)| &buf[s..e]).collect();
    let found = self.txn.batch_get(&refs, None).await?;
    if found.len() != fields.len() {
      return Err(Failure::Storage);
    }
    let mut out = Vec::with_capacity(found.len());
    for item in found {
      out.push(match item {
        Some(raw) => Some(decode_field_expiry(&raw)?),
        None => None,
      });
    }
    Ok(out)
  }

  /// Syncs `ctx.head` back to KV if any field was added or deleted.
  fn sync_hash_ctx(&mut self, ctx: &HashTtlCtx<'_, '_>) -> Result<()> {
    if !ctx.dirty_head {
      return Ok(());
    }
    if ctx.head.len == 0 {
      if !ctx.created {
        self.delete_expire_index(ctx.key, ctx.head.expiry)?;
        self.delete(ctx.key.to_vec())?;
      }
      return Ok(());
    }
    self.put_instance_head(ctx.key.to_vec(), TAG_HASH, &ctx.head)
  }

  /// Loads a field's live state through the per-command overlay, lazily purging
  /// expired entries encountered during mutating commands.
  async fn load_field_mut<'f>(
    &mut self,
    ctx: &mut HashTtlCtx<'_, 'f>,
    field: &'f [u8],
    need_value: bool,
  ) -> Result<FieldState> {
    if let Some(cached) = ctx.overlay.get(field) {
      let missing_val = need_value
        && matches!(
          cached,
          FieldState::Live {
            value: None,
            expiry: _
          }
        );
      if !missing_val {
        return Ok(cached.clone());
      }
    }
    if ctx.created {
      ctx.overlay.insert(field, FieldState::Absent);
      return Ok(FieldState::Absent);
    }
    let val_key = instance_subkey(ctx.key, HASH_SUBKEY_TAG, ctx.head.instance, field);
    let Some(val) = self.txn.get(&val_key, None).await? else {
      ctx.overlay.insert(field, FieldState::Absent);
      return Ok(FieldState::Absent);
    };
    let expiry = if ctx.head.has_field_ttl {
      match self
        .load_field_expiry(ctx.key, ctx.head.instance, field)
        .await?
      {
        None => 0,
        Some(ts) if ts <= self.now => {
          self.delete(val_key)?;
          self.delete(field_ttl_subkey(ctx.key, ctx.head.instance, field))?;
          ctx.head.len = ctx.head.len.checked_sub(1).ok_or(Failure::Storage)?;
          ctx.dirty_head = true;
          ctx.overlay.insert(field, FieldState::Absent);
          return Ok(FieldState::Absent);
        }
        Some(ts) => ts,
      }
    } else {
      0
    };
    let state = FieldState::Live {
      value: need_value.then_some(val),
      expiry,
    };
    ctx.overlay.insert(field, state.clone());
    Ok(state)
  }

  /// Deletes a live field and its optional sidecar deadline inside `ctx`.
  fn delete_live_field<'f>(
    &mut self,
    ctx: &mut HashTtlCtx<'_, 'f>,
    field: &'f [u8],
    prev_expiry: u64,
  ) -> Result<()> {
    self.delete(instance_subkey(
      ctx.key,
      HASH_SUBKEY_TAG,
      ctx.head.instance,
      field,
    ))?;
    if prev_expiry != 0 {
      self.delete(field_ttl_subkey(ctx.key, ctx.head.instance, field))?;
    }
    ctx.head.len = ctx.head.len.checked_sub(1).ok_or(Failure::Storage)?;
    ctx.dirty_head = true;
    ctx.overlay.insert(field, FieldState::Absent);
    Ok(())
  }

  fn apply_inline_ttl_mutation(
    &mut self,
    k: Vec<u8>,
    key_expiry: u64,
    mutation: InlineTtlMutation,
  ) -> Result<Reply> {
    match mutation {
      InlineTtlMutation::NoOp(replies) => Ok(Reply::Array(replies)),
      InlineTtlMutation::SaveInline { replies, surviving } => {
        self.save_hash_entries(k, key_expiry, surviving)?;
        Ok(Reply::Array(replies))
      }
      InlineTtlMutation::Promote {
        replies,
        surviving,
        ttls,
      } => {
        let mut head = self.promote_hash_entries(k.clone(), key_expiry, surviving)?;
        for (field, exp) in ttls {
          self.put_hash_field_expiry(&k, head.instance, &field, exp)?;
        }
        head.has_field_ttl = true;
        self.put_instance_head(k, TAG_HASH, &head)?;
        Ok(Reply::Array(replies))
      }
    }
  }

  async fn exec_hexpire(&mut self, unit: ExpireUnit, args: &[CmdArg<'_>]) -> Result<Reply> {
    let (flags, expiry, fields) = parse_hexpire_args(unit, args, self.now)?;
    let k = key(self.head, args[0].as_bytes());
    let head = match self.load_hash_state(&k).await? {
      None => return Ok(Reply::Array(vec![Reply::Integer(-2); fields.len()])),
      Some(HashState::Outline(head)) => head,
      Some(HashState::Inline {
        expiry: key_expiry,
        entries,
      }) => {
        let mutation = eval_inline_hexpire(entries, flags, expiry, self.now, fields);
        return self.apply_inline_ttl_mutation(k, key_expiry, mutation);
      }
    };
    let mut ctx = HashTtlCtx::new(&k, head, false, fields.len());
    let mut out = Vec::with_capacity(fields.len());
    for arg in fields {
      let field = arg.as_bytes();
      let state = self.load_field_mut(&mut ctx, field, false).await?;
      let FieldState::Live {
        value,
        expiry: previous,
      } = state
      else {
        out.push(Reply::Integer(-2));
        continue;
      };
      if field_expire_blocked(flags, previous, expiry) {
        out.push(Reply::Integer(0));
        continue;
      }
      if expiry <= self.now {
        self.delete_live_field(&mut ctx, field, previous)?;
        out.push(Reply::Integer(2));
      } else {
        self.put_hash_field_expiry(ctx.key, ctx.head.instance, field, expiry)?;
        if !ctx.head.has_field_ttl {
          ctx.head.has_field_ttl = true;
          ctx.dirty_head = true;
        }
        ctx
          .overlay
          .insert(field, FieldState::Live { value, expiry });
        out.push(Reply::Integer(1));
      }
    }
    self.sync_hash_ctx(&ctx)?;
    Ok(Reply::Array(out))
  }

  async fn resolve_ttl_query_target(
    &self,
    k: &[u8],
    fields: &[CmdArg<'_>],
  ) -> Result<CoreResult<InstanceHead, Reply>> {
    let Some(raw) = self.txn.get(k, None).await? else {
      return Ok(Err(Reply::Array(vec![Reply::Integer(-2); fields.len()])));
    };
    let (expiry, tag, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(Err(Reply::Array(vec![Reply::Integer(-2); fields.len()])));
    }
    if tag != TAG_HASH {
      return Err(WRONGTYPE);
    }
    match body.first().copied() {
      Some(ENC_INLINE) => {
        let replies = inline_hash_map_replies(body, fields, |val| {
          Reply::Integer(if val.is_some() { -1 } else { -2 })
        })?;
        Ok(Err(Reply::Array(replies)))
      }
      Some(ENC_OUTLINE) => {
        let (instance, len, has_field_ttl) = decode_instance_head_ext(body)?;
        Ok(Ok(InstanceHead {
          expiry,
          instance,
          len,
          has_field_ttl,
        }))
      }
      _ => Err(Failure::Storage),
    }
  }

  async fn exec_httl(&self, mode: QueryMode, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 3 {
      return Err(SYNTAX);
    }
    let fields = parse_fields_exact(args, 1, 1)?;
    let k = key(self.head, args[0].as_bytes());
    let head = match self.resolve_ttl_query_target(&k, fields).await? {
      Ok(head) => head,
      Err(reply) => return Ok(reply),
    };
    let inst_bytes = head.instance.to_le_bytes();
    let mut subkey_buf = Vec::with_capacity(fields.len() * (k.len() + 1 + INSTANCE_ID_LEN + 16));
    let mut spans = Vec::with_capacity(fields.len());
    let mut field_slices = Vec::with_capacity(fields.len());
    for arg in fields {
      let f = arg.as_bytes();
      field_slices.push(f);
      let start = subkey_buf.len();
      subkey_buf.extend_from_slice(&k);
      subkey_buf.push(HASH_SUBKEY_TAG);
      subkey_buf.extend_from_slice(&inst_bytes);
      subkey_buf.extend_from_slice(f);
      spans.push((start, subkey_buf.len()));
    }
    let refs: Vec<&[u8]> = spans.iter().map(|&(s, e)| &subkey_buf[s..e]).collect();
    let vals = self.txn.batch_get(&refs, None).await?;
    if vals.len() != fields.len() {
      return Err(Failure::Storage);
    }
    if !head.has_field_ttl {
      return Ok(Reply::Array(
        vals
          .into_iter()
          .map(|v| Reply::Integer(if v.is_some() { -1 } else { -2 }))
          .collect(),
      ));
    }
    let expiries = self
      .batch_load_field_expiries(&k, head.instance, &field_slices)
      .await?;
    let mut out = Vec::with_capacity(fields.len());
    for (val, ts_opt) in vals.into_iter().zip(expiries) {
      let code = match (val, ts_opt) {
        (None, _) => -2,
        (Some(_), None) => -1,
        (Some(_), Some(ts)) if ts <= self.now => -2,
        (Some(_), Some(ts)) => match mode {
          QueryMode::Ttl => ms_to_rounded_secs(ts - self.now),
          QueryMode::Pttl => (ts - self.now) as i64,
          QueryMode::ExpireTime => ms_to_rounded_secs(ts),
          QueryMode::PexpireTime => ts as i64,
        },
      };
      out.push(Reply::Integer(code));
    }
    Ok(Reply::Array(out))
  }

  async fn exec_hpersist(&mut self, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 3 {
      return Err(SYNTAX);
    }
    let fields = parse_fields_exact(args, 1, 1)?;
    let k = key(self.head, args[0].as_bytes());
    let head = match self.resolve_ttl_query_target(&k, fields).await? {
      Ok(head) => head,
      Err(reply) => return Ok(reply),
    };
    let mut ctx = HashTtlCtx::new(&k, head, false, fields.len());
    let mut out = Vec::with_capacity(fields.len());
    for arg in fields {
      let field = arg.as_bytes();
      let state = self.load_field_mut(&mut ctx, field, false).await?;
      let FieldState::Live {
        value,
        expiry: previous,
      } = state
      else {
        out.push(Reply::Integer(-2));
        continue;
      };
      if previous == 0 {
        out.push(Reply::Integer(-1));
        continue;
      }
      self.delete(field_ttl_subkey(ctx.key, ctx.head.instance, field))?;
      ctx
        .overlay
        .insert(field, FieldState::Live { value, expiry: 0 });
      out.push(Reply::Integer(1));
    }
    self.sync_hash_ctx(&ctx)?;
    Ok(Reply::Array(out))
  }

  async fn exec_hgetex(&mut self, args: &[CmdArg<'_>]) -> Result<Reply> {
    let (action, fields) = parse_hgetex_args(args, self.now)?;
    let k = key(self.head, args[0].as_bytes());
    let head = match self.load_hash_state(&k).await? {
      None => return Ok(Reply::Array(vec![Reply::NullBulk; fields.len()])),
      Some(HashState::Outline(head)) => head,
      Some(HashState::Inline {
        expiry: key_expiry,
        entries,
      }) => {
        let mutation = eval_inline_hgetex(entries, action, self.now, fields);
        return self.apply_inline_ttl_mutation(k, key_expiry, mutation);
      }
    };
    let mut ctx = HashTtlCtx::new(&k, head, false, fields.len());
    let mut out = Vec::with_capacity(fields.len());
    for arg in fields {
      let field = arg.as_bytes();
      let state = self.load_field_mut(&mut ctx, field, true).await?;
      let FieldState::Live {
        value,
        expiry: previous,
      } = state
      else {
        out.push(Reply::NullBulk);
        continue;
      };
      out.push(
        value
          .as_ref()
          .map_or(Reply::NullBulk, |v| Reply::Bulk(v.clone())),
      );
      match action {
        GetExExpiry::Keep => {}
        GetExExpiry::Persist => {
          if previous != 0 {
            self.delete(field_ttl_subkey(ctx.key, ctx.head.instance, field))?;
            ctx
              .overlay
              .insert(field, FieldState::Live { value, expiry: 0 });
          }
        }
        GetExExpiry::At(at) => {
          if at <= self.now {
            self.delete_live_field(&mut ctx, field, previous)?;
          } else {
            self.put_hash_field_expiry(ctx.key, ctx.head.instance, field, at)?;
            if !ctx.head.has_field_ttl {
              ctx.head.has_field_ttl = true;
              ctx.dirty_head = true;
            }
            ctx
              .overlay
              .insert(field, FieldState::Live { value, expiry: at });
          }
        }
      }
    }
    self.sync_hash_ctx(&ctx)?;
    Ok(Reply::Array(out))
  }

  async fn exec_hsetex(&mut self, args: &[CmdArg<'_>]) -> Result<Reply> {
    let plan = parse_hsetex_args(args, self.now)?;
    let k = key(self.head, args[0].as_bytes());
    let needs_field_ttl = matches!(plan.expiry, SetExExpiry::At(at) if at > self.now);
    let mut existing = match self.load_hash_state(&k).await? {
      None => {
        if plan.key_cond == KeyCond::Xx || plan.field_cond == FieldCond::Fxx {
          return Ok(Reply::Integer(0));
        }
        if !needs_field_ttl {
          let updated = apply_inline_hsetex(Vec::new(), &plan, self.now);
          if !updated.is_empty() {
            self.save_hash_entries(k, 0, updated)?;
          }
          return Ok(Reply::Integer(1));
        }
        None
      }
      Some(HashState::Inline {
        expiry: key_expiry,
        entries,
      }) => {
        if plan.key_cond == KeyCond::Nx || inline_hsetex_blocked(&entries, &plan) {
          return Ok(Reply::Integer(0));
        }
        if !needs_field_ttl {
          let updated = apply_inline_hsetex(entries, &plan, self.now);
          self.save_hash_entries(k, key_expiry, updated)?;
          return Ok(Reply::Integer(1));
        }
        Some(self.promote_hash_entries(k.clone(), key_expiry, entries)?)
      }
      Some(HashState::Outline(mut head)) => {
        if plan.key_cond != KeyCond::None {
          let removed = self.purge_expired_hash_fields(&k, &mut head).await?;
          if head.len == 0 {
            if removed == 0 {
              self.delete_main_key(k.clone(), head.expiry)?;
            }
            None
          } else {
            Some(head)
          }
        } else {
          Some(head)
        }
      }
    };
    if (plan.key_cond == KeyCond::Nx && existing.is_some())
      || (plan.key_cond == KeyCond::Xx && existing.is_none())
    {
      return Ok(Reply::Integer(0));
    }
    let created = existing.is_none();
    let head = match existing.take() {
      Some(head) => head,
      None => InstanceHead {
        expiry: 0,
        instance: self.next_instance_id()?,
        len: 0,
        has_field_ttl: false,
      },
    };
    let pair_cnt = plan.pairs.len() / 2;
    let mut ctx = HashTtlCtx::new(&k, head, created, pair_cnt);
    if plan.field_cond != FieldCond::None {
      for [field_arg, _] in plan.pairs.as_chunks::<2>().0 {
        let state = self
          .load_field_mut(&mut ctx, field_arg.as_bytes(), false)
          .await?;
        let exists = matches!(state, FieldState::Live { .. });
        let blocked = (plan.field_cond == FieldCond::Fnx && exists)
          || (plan.field_cond == FieldCond::Fxx && !exists);
        if blocked {
          self.sync_hash_ctx(&ctx)?;
          return Ok(Reply::Integer(0));
        }
      }
    }
    for [field_arg, val_arg] in plan.pairs.as_chunks::<2>().0 {
      let field = field_arg.as_bytes();
      let val = val_arg.as_bytes();
      let state = self.load_field_mut(&mut ctx, field, false).await?;
      let (was_live, prev_expiry) = match state {
        FieldState::Absent => (false, 0),
        FieldState::Live { expiry, .. } => (true, expiry),
      };
      let next_expiry = match plan.expiry {
        SetExExpiry::At(at) if at <= self.now => {
          if was_live {
            self.delete_live_field(&mut ctx, field, prev_expiry)?;
          }
          continue;
        }
        SetExExpiry::At(at) => at,
        SetExExpiry::KeepTtl => prev_expiry,
        SetExExpiry::Clear => 0,
      };
      if !was_live {
        ctx.head.len = ctx.head.len.checked_add(1).ok_or(Failure::Storage)?;
        ctx.dirty_head = true;
      }
      self.put(
        instance_subkey(ctx.key, HASH_SUBKEY_TAG, ctx.head.instance, field),
        val.to_vec(),
      )?;
      match plan.expiry {
        SetExExpiry::At(at) => {
          self.put_hash_field_expiry(ctx.key, ctx.head.instance, field, at)?;
          if !ctx.head.has_field_ttl {
            ctx.head.has_field_ttl = true;
            ctx.dirty_head = true;
          }
        }
        SetExExpiry::Clear if prev_expiry != 0 => {
          self.delete(field_ttl_subkey(ctx.key, ctx.head.instance, field))?;
        }
        SetExExpiry::KeepTtl | SetExExpiry::Clear => {}
      }
      ctx.overlay.insert(
        field,
        FieldState::Live {
          value: Some(val.to_vec()),
          expiry: next_expiry,
        },
      );
    }
    self.sync_hash_ctx(&ctx)?;
    Ok(Reply::Integer(1))
  }
}
