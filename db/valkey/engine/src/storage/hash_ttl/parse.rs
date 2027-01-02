//! Argument parsing and condition helpers for hash field expiration commands.

use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  super::{
    Failure, InstanceHead, Result, SYNTAX,
    expire::{
      ExpireOpt, ExpireUnit, expire_blocked, parse_expire_flags_until, parse_expire_opt,
      parse_expire_unit, resolve_expire_at_ms, resolve_positive_expire_at_ms,
    },
    inline_pack::{InlinePair, inline_hash_get_many},
    instance_subkey, number,
  },
  HASH_TTL_SUBKEY_TAG,
};

const FIELD_EXPIRY_LEN: usize = 8;

#[derive(Clone)]
pub(super) enum FieldState {
  /// Field does not exist (absent, deleted, or lazily purged).
  Absent,
  /// Field is live with optional value bytes and deadline (`0` means persistent).
  Live { value: Option<Vec<u8>>, expiry: u64 },
}

pub(super) struct HashTtlCtx<'k, 'f> {
  pub(super) key: &'k [u8],
  pub(super) head: InstanceHead,
  pub(super) dirty_head: bool,
  pub(super) created: bool,
  pub(super) overlay: HashMap<&'f [u8], FieldState>,
}

impl<'k, 'f> HashTtlCtx<'k, 'f> {
  pub(super) fn new(key: &'k [u8], head: InstanceHead, created: bool, cap: usize) -> Self {
    Self {
      key,
      head,
      dirty_head: false,
      created,
      overlay: HashMap::with_capacity(cap),
    }
  }
}

/// Builds the sidecar expiry subkey for one hash field inside an instance.
pub(super) fn field_ttl_subkey(k: &[u8], instance: u128, field: &[u8]) -> Vec<u8> {
  instance_subkey(k, HASH_TTL_SUBKEY_TAG, instance, field)
}

/// Encodes a strictly positive millisecond field deadline.
pub(super) fn encode_field_expiry(expire_at_ms: u64) -> Vec<u8> {
  expire_at_ms.to_le_bytes().to_vec()
}

/// Decodes and validates a stored 8-byte millisecond field deadline.
pub(crate) fn decode_field_expiry(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; FIELD_EXPIRY_LEN] = raw.try_into().map_err(|_| Failure::Storage)?;
  let ts = u64::from_le_bytes(bytes);
  if ts == 0 || ts > i64::MAX as u64 {
    return Err(Failure::Storage);
  }
  Ok(ts)
}

pub(super) fn inline_hash_map_replies<F>(
  body: &[u8],
  fields: &[CmdArg<'_>],
  map: F,
) -> Result<Vec<Reply>>
where
  F: FnMut(Option<&[u8]>) -> Reply,
{
  const STACK_FIELDS: usize = 16;
  if fields.len() <= STACK_FIELDS {
    let mut targets = [b"".as_slice(); STACK_FIELDS];
    let mut found = [None; STACK_FIELDS];
    for (idx, arg) in fields.iter().enumerate() {
      targets[idx] = arg.as_bytes();
    }
    inline_hash_get_many(body, &targets[..fields.len()], &mut found[..fields.len()])?;
    return Ok(found[..fields.len()].iter().copied().map(map).collect());
  }
  let targets: Vec<&[u8]> = fields.iter().map(CmdArg::as_bytes).collect();
  let mut found = vec![None; fields.len()];
  inline_hash_get_many(body, &targets, &mut found)?;
  Ok(found.into_iter().map(map).collect())
}

const BAD_NUMFIELDS: Failure = Failure::Command("ERR numfields must be greater than zero");

#[derive(Clone, Copy)]
pub(super) enum QueryMode {
  Ttl,
  Pttl,
  ExpireTime,
  PexpireTime,
}

#[derive(Clone, Copy)]
pub(super) enum GetExExpiry {
  Keep,
  Persist,
  At(u64),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyCond {
  None,
  Nx,
  Xx,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FieldCond {
  None,
  Fnx,
  Fxx,
}

#[derive(Clone, Copy)]
pub(super) enum SetExExpiry {
  Clear,
  KeepTtl,
  At(u64),
}

pub(super) struct HsetExPlan<'a, 'b> {
  pub(super) key_cond: KeyCond,
  pub(super) field_cond: FieldCond,
  pub(super) expiry: SetExExpiry,
  pub(super) pairs: &'a [CmdArg<'b>],
}

fn parse_positive_numfields(raw: &[u8]) -> Result<usize> {
  let value = number::<i64>(raw)?;
  if value <= 0 {
    return Err(BAD_NUMFIELDS);
  }
  usize::try_from(value).map_err(|_| BAD_NUMFIELDS)
}

/// Parses `FIELDS <numfields> <items...>` requiring an exact trailing count.
pub(super) fn parse_fields_exact<'a, 'b>(
  args: &'a [CmdArg<'b>],
  idx: usize,
  stride: usize,
) -> Result<&'a [CmdArg<'b>]> {
  let kw = args.get(idx).ok_or(SYNTAX)?.as_bytes();
  if !kw.eq_ignore_ascii_case(b"FIELDS") {
    return Err(SYNTAX);
  }
  let count_raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
  let numfields = parse_positive_numfields(count_raw)?;
  let item_len = numfields.checked_mul(stride).ok_or(SYNTAX)?;
  let items = args.get(idx + 2..).ok_or(SYNTAX)?;
  if items.len() != item_len {
    return Err(SYNTAX);
  }
  Ok(items)
}

pub(super) fn field_expire_blocked(flags: u8, previous: u64, expiry: u64) -> bool {
  expire_blocked(flags, previous, expiry)
}

pub(super) type HexpireArgs<'a, 'b> = (u8, u64, &'a [CmdArg<'b>]);

pub(super) fn parse_hexpire_args<'a, 'b>(
  unit: ExpireUnit,
  args: &'a [CmdArg<'b>],
  now: u64,
) -> Result<HexpireArgs<'a, 'b>> {
  if args.len() < 4 {
    return Err(SYNTAX);
  }
  let raw_when = number::<i64>(args[1].as_bytes())?;
  let (flags, offset) = parse_expire_flags_until(&args[2..], Some(b"FIELDS"))?;
  let fields = parse_fields_exact(args, 2 + offset, 1)?;
  let expiry = resolve_expire_at_ms(unit, raw_when, now)?;
  Ok((flags, expiry, fields))
}

pub(super) fn parse_hgetex_args<'a, 'b>(
  args: &'a [CmdArg<'b>],
  now: u64,
) -> Result<(GetExExpiry, &'a [CmdArg<'b>])> {
  if args.len() < 3 {
    return Err(SYNTAX);
  }
  let first_opt = args[1].as_bytes();
  if first_opt.eq_ignore_ascii_case(b"FIELDS") {
    let fields = parse_fields_exact(args, 1, 1)?;
    return Ok((GetExExpiry::Keep, fields));
  }
  if first_opt.eq_ignore_ascii_case(b"PERSIST") {
    let fields = parse_fields_exact(args, 2, 1)?;
    return Ok((GetExExpiry::Persist, fields));
  }
  let unit = parse_expire_unit(first_opt).ok_or(SYNTAX)?;
  let raw = number::<u64>(args.get(2).ok_or(SYNTAX)?.as_bytes())?;
  let at = resolve_positive_expire_at_ms(unit, raw, now)?;
  let fields = parse_fields_exact(args, 3, 1)?;
  Ok((GetExExpiry::At(at), fields))
}

pub(super) fn parse_hsetex_args<'a, 'b>(
  args: &'a [CmdArg<'b>],
  now: u64,
) -> Result<HsetExPlan<'a, 'b>> {
  if args.len() < 4 {
    return Err(SYNTAX);
  }
  let mut key_cond = KeyCond::None;
  let mut field_cond = FieldCond::None;
  let mut expiry_opt: Option<ExpireOpt> = None;
  let mut idx = 1_usize;
  let mut opts = args[1..].iter();
  while let Some(arg) = opts.next() {
    let opt = arg.as_bytes();
    if opt.eq_ignore_ascii_case(b"FIELDS") {
      break;
    }
    if opt.eq_ignore_ascii_case(b"NX") {
      if key_cond != KeyCond::None {
        return Err(SYNTAX);
      }
      key_cond = KeyCond::Nx;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"XX") {
      if key_cond != KeyCond::None {
        return Err(SYNTAX);
      }
      key_cond = KeyCond::Xx;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"FNX") {
      if field_cond != FieldCond::None {
        return Err(SYNTAX);
      }
      field_cond = FieldCond::Fnx;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"FXX") {
      if field_cond != FieldCond::None {
        return Err(SYNTAX);
      }
      field_cond = FieldCond::Fxx;
      idx += 1;
    } else if parse_expire_opt(opt, &mut opts, &mut expiry_opt, now)? {
      idx += if opt.eq_ignore_ascii_case(b"KEEPTTL") {
        1
      } else {
        2
      };
    } else {
      return Err(SYNTAX);
    }
  }
  let pairs = parse_fields_exact(args, idx, 2)?;
  let expiry = match expiry_opt {
    None => SetExExpiry::Clear,
    Some(ExpireOpt::KeepTtl) => SetExExpiry::KeepTtl,
    Some(ExpireOpt::AtMs(at)) => SetExExpiry::At(at),
  };
  Ok(HsetExPlan {
    key_cond,
    field_cond,
    expiry,
    pairs,
  })
}

pub(super) enum InlineTtlMutation {
  NoOp(Vec<Reply>),
  SaveInline {
    replies: Vec<Reply>,
    surviving: Vec<InlinePair>,
  },
  Promote {
    replies: Vec<Reply>,
    surviving: Vec<InlinePair>,
    ttls: Vec<(Vec<u8>, u64)>,
  },
}

fn finish_inline_ttl_mutation(
  entries: Vec<InlinePair>,
  replies: Vec<Reply>,
  deleted: Vec<bool>,
  expiries: Vec<u64>,
  deleted_any: bool,
  ttl_set_any: bool,
) -> InlineTtlMutation {
  if !deleted_any && !ttl_set_any {
    return InlineTtlMutation::NoOp(replies);
  }
  let mut surviving = Vec::with_capacity(entries.len());
  let mut ttls = Vec::new();
  for ((entry, del), exp) in entries.into_iter().zip(deleted).zip(expiries) {
    if del {
      continue;
    }
    if exp != 0 {
      ttls.push((entry.0.clone(), exp));
    }
    surviving.push(entry);
  }
  if ttl_set_any {
    InlineTtlMutation::Promote {
      replies,
      surviving,
      ttls,
    }
  } else {
    InlineTtlMutation::SaveInline { replies, surviving }
  }
}

pub(super) fn eval_inline_hexpire(
  entries: Vec<InlinePair>,
  flags: u8,
  expiry: u64,
  now: u64,
  fields: &[CmdArg<'_>],
) -> InlineTtlMutation {
  let mut idx_map: HashMap<&[u8], usize> = HashMap::with_capacity(entries.len());
  for (idx, (field, _)) in entries.iter().enumerate() {
    idx_map.insert(field.as_slice(), idx);
  }
  let mut deleted = vec![false; entries.len()];
  let mut expiries = vec![0_u64; entries.len()];
  let mut deleted_any = false;
  let mut ttl_set_any = false;
  let mut replies = Vec::with_capacity(fields.len());
  for arg in fields {
    let Some(&idx) = idx_map.get(arg.as_bytes()) else {
      replies.push(Reply::Integer(-2));
      continue;
    };
    if deleted[idx] {
      replies.push(Reply::Integer(-2));
      continue;
    }
    let previous = expiries[idx];
    if field_expire_blocked(flags, previous, expiry) {
      replies.push(Reply::Integer(0));
      continue;
    }
    if expiry <= now {
      deleted[idx] = true;
      deleted_any = true;
      replies.push(Reply::Integer(2));
    } else {
      expiries[idx] = expiry;
      ttl_set_any = true;
      replies.push(Reply::Integer(1));
    }
  }
  drop(idx_map);
  finish_inline_ttl_mutation(
    entries,
    replies,
    deleted,
    expiries,
    deleted_any,
    ttl_set_any,
  )
}

pub(super) fn eval_inline_hgetex(
  entries: Vec<InlinePair>,
  action: GetExExpiry,
  now: u64,
  fields: &[CmdArg<'_>],
) -> InlineTtlMutation {
  let mut idx_map: HashMap<&[u8], usize> = HashMap::with_capacity(entries.len());
  for (idx, (field, _)) in entries.iter().enumerate() {
    idx_map.insert(field.as_slice(), idx);
  }
  let mut deleted = vec![false; entries.len()];
  let mut expiries = vec![0_u64; entries.len()];
  let mut deleted_any = false;
  let mut ttl_set_any = false;
  let mut replies = Vec::with_capacity(fields.len());
  for arg in fields {
    let Some(&idx) = idx_map.get(arg.as_bytes()) else {
      replies.push(Reply::NullBulk);
      continue;
    };
    if deleted[idx] {
      replies.push(Reply::NullBulk);
      continue;
    }
    replies.push(Reply::Bulk(entries[idx].1.clone()));
    if let GetExExpiry::At(at) = action {
      if at <= now {
        deleted[idx] = true;
        deleted_any = true;
      } else {
        expiries[idx] = at;
        ttl_set_any = true;
      }
    }
  }
  drop(idx_map);
  finish_inline_ttl_mutation(
    entries,
    replies,
    deleted,
    expiries,
    deleted_any,
    ttl_set_any,
  )
}

pub(super) fn inline_hsetex_blocked(entries: &[InlinePair], plan: &HsetExPlan<'_, '_>) -> bool {
  if plan.field_cond == FieldCond::None {
    return false;
  }
  let mut live: HashSet<&[u8]> = HashSet::with_capacity(entries.len());
  for (field, _) in entries {
    live.insert(field.as_slice());
  }
  for [field_arg, _] in plan.pairs.as_chunks::<2>().0 {
    let exists = live.contains(field_arg.as_bytes());
    if (plan.field_cond == FieldCond::Fnx && exists)
      || (plan.field_cond == FieldCond::Fxx && !exists)
    {
      return true;
    }
  }
  false
}

pub(super) fn apply_inline_hsetex(
  entries: Vec<InlinePair>,
  plan: &HsetExPlan<'_, '_>,
  now: u64,
) -> Vec<InlinePair> {
  let mut map: HashMap<Vec<u8>, Vec<u8>> =
    HashMap::with_capacity(entries.len() + plan.pairs.len() / 2);
  for (field, value) in entries {
    map.insert(field, value);
  }
  let delete_only = matches!(plan.expiry, SetExExpiry::At(at) if at <= now);
  for [field_arg, val_arg] in plan.pairs.as_chunks::<2>().0 {
    let field = field_arg.as_bytes();
    if delete_only {
      map.remove(field);
    } else {
      map.insert(field.to_vec(), val_arg.as_bytes().to_vec());
    }
  }
  map.into_iter().collect()
}
