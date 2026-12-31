//! Dual-index sorted-set storage and command execution inside one transaction.
//!
//! Layout per live sorted-set instance:
//! - Main key: `InstanceHead` (`TAG_ZSET`, 16-byte instance id, 8-byte member count).
//! - Member index: `[main_key, b'z', instance_le16, member]` -> `f64` LE bytes.
//! - Score index: `[main_key, b'Z', instance_le16, ord_f64_be8, member]` -> empty.
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use anydb_valkey_repl::ZSetItem;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  Batch, FLOAT, Failure, InstanceHead, NAN, Result, SYNTAX, TAG_ZSET, collection::ZsetCmd,
  count_reply, expire_index::IndexTarget, float, instance_subkey, instance_subkey_prefix,
  zadd_flag,
};

/// Domain byte for the member -> score index subkeys.
pub(super) const ZSET_MEMBER_TAG: u8 = b'z';
/// Domain byte for the ordered (score, member) -> empty index subkeys.
pub(super) const ZSET_SCORE_TAG: u8 = b'Z';
/// Upper bound on member subkeys fetched in one `batch_get` call.
const MEMBER_BATCH_LIMIT: usize = 1024;
const SIGN_BIT: u64 = 1_u64 << 63;
const NEG_ZERO_ORD: u64 = !SIGN_BIT;

#[derive(Clone, Copy)]
struct ZaddOpts {
  nx: bool,
  xx: bool,
  gt: bool,
  lt: bool,
  ch: bool,
  incr: bool,
}

struct ZaddPlan<'a> {
  final_scores: Vec<(&'a [u8], f64)>,
  added: i64,
  changed: i64,
  incr_score: Option<f64>,
  blocked_incr: bool,
}

impl<'a> ZaddPlan<'a> {
  fn blocked_incr() -> Self {
    Self {
      final_scores: Vec::new(),
      added: 0,
      changed: 0,
      incr_score: None,
      blocked_incr: true,
    }
  }
}

fn normalize_score(score: f64) -> f64 {
  if score == 0.0 { 0.0 } else { score }
}

/// Encodes a non-NaN `f64` into unsigned big-endian bytes preserving numeric order.
///
/// Negative zero is canonicalized to positive zero so both share one index key.
pub(super) fn encode_ord_score(score: f64) -> Result<[u8; 8]> {
  if score.is_nan() {
    return Err(FLOAT);
  }
  let bits = normalize_score(score).to_bits();
  let ord = if bits & SIGN_BIT != 0 {
    !bits
  } else {
    bits ^ SIGN_BIT
  };
  Ok(ord.to_be_bytes())
}

/// Decodes an order-preserving big-endian score back into its canonical `f64`.
pub(super) fn decode_ord_score(bytes: [u8; 8]) -> Result<f64> {
  let ord = u64::from_be_bytes(bytes);
  if ord == NEG_ZERO_ORD {
    return Err(Failure::Storage);
  }
  let bits = if ord & SIGN_BIT != 0 {
    ord ^ SIGN_BIT
  } else {
    !ord
  };
  let score = f64::from_bits(bits);
  if score.is_nan() {
    return Err(Failure::Storage);
  }
  Ok(normalize_score(score))
}

pub(super) fn encode_score_val(score: f64) -> [u8; 8] {
  normalize_score(score).to_le_bytes()
}

pub(super) fn decode_score_val(raw: &[u8]) -> Result<f64> {
  let bytes: [u8; 8] = raw.try_into().map_err(|_| Failure::Storage)?;
  let score = f64::from_le_bytes(bytes);
  if score.is_nan() {
    return Err(Failure::Storage);
  }
  Ok(normalize_score(score))
}

pub(super) fn score_subkey(
  key: &[u8],
  instance: u128,
  score: f64,
  member: &[u8],
) -> Result<Vec<u8>> {
  let ord = encode_ord_score(score)?;
  let mut out = instance_subkey_prefix(key, ZSET_SCORE_TAG, instance);
  out.reserve(ord.len() + member.len());
  out.extend_from_slice(&ord);
  out.extend_from_slice(member);
  Ok(out)
}

pub(super) fn parse_score_subkey<'a>(prefix: &[u8], full_key: &'a [u8]) -> Result<(f64, &'a [u8])> {
  let rest = full_key.strip_prefix(prefix).ok_or(Failure::Storage)?;
  let (score_bytes, member) = rest.split_first_chunk::<8>().ok_or(Failure::Storage)?;
  let score = decode_ord_score(*score_bytes)?;
  Ok((score, member))
}

type ParsedZadd<'a> = (ZaddOpts, Vec<(&'a [u8], f64)>);

fn parse_zadd_args<'a>(args: &'a [CmdArg<'_>]) -> Result<ParsedZadd<'a>> {
  let mut flags = 0_u8;
  let mut idx = 1_usize;
  while let Some(arg) = args.get(idx) {
    let Some(bit) = zadd_flag(arg.as_bytes()) else {
      break;
    };
    flags |= bit;
    idx += 1;
  }
  let has = |bit: u8| flags & bit != 0;
  let opts = ZaddOpts {
    nx: has(1),
    xx: has(2),
    gt: has(4),
    lt: has(8),
    ch: has(16),
    incr: has(32),
  };
  if (opts.nx && opts.xx) || (opts.gt && opts.lt) || (opts.nx && (opts.gt || opts.lt)) {
    return Err(SYNTAX);
  }
  let rest = &args[idx..];
  if rest.len() < 2 || !rest.len().is_multiple_of(2) || (opts.incr && rest.len() != 2) {
    return Err(SYNTAX);
  }
  // Validate every score before any KV read or staged mutation.
  let mut pairs = Vec::with_capacity(rest.len() / 2);
  for pair in rest.as_chunks::<2>().0 {
    let score = float(pair[0].as_bytes())?;
    pairs.push((pair[1].as_bytes(), score));
  }
  Ok((opts, pairs))
}

pub(super) fn dedup_members<'a>(items: impl IntoIterator<Item = &'a [u8]>) -> Vec<&'a [u8]> {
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

fn plan_zadd<'a>(
  pairs: &[(&'a [u8], f64)],
  initial: &HashMap<&'a [u8], Option<f64>>,
  opts: ZaddOpts,
) -> Result<ZaddPlan<'a>> {
  let mut working: HashMap<&'a [u8], f64> = HashMap::new();
  let mut order: Vec<&'a [u8]> = Vec::new();
  let mut added = 0_i64;
  let mut changed = 0_i64;
  let mut incr_score = None;
  // Apply pairs in argument order so duplicate members observe prior updates.
  for &(member, score) in pairs {
    let old = working
      .get(member)
      .copied()
      .or_else(|| initial.get(member).copied().flatten());
    if (opts.nx && old.is_some()) || (opts.xx && old.is_none()) {
      if opts.incr {
        return Ok(ZaddPlan::blocked_incr());
      }
      continue;
    }
    let Some(old) = old else {
      if working.insert(member, score).is_none() {
        order.push(member);
      }
      added += 1;
      changed += 1;
      if opts.incr {
        incr_score = Some(score);
      }
      continue;
    };
    let next = if opts.incr {
      let sum = old + score;
      if sum.is_nan() {
        return Err(NAN);
      }
      normalize_score(sum)
    } else {
      score
    };
    if (opts.gt && next <= old) || (opts.lt && next >= old) {
      if opts.incr {
        return Ok(ZaddPlan::blocked_incr());
      }
      continue;
    }
    if next != old {
      if working.insert(member, next).is_none() {
        order.push(member);
      }
      changed += 1;
    }
    if opts.incr {
      incr_score = Some(next);
    }
  }
  let final_scores = order
    .into_iter()
    .filter_map(|member| working.get(member).copied().map(|score| (member, score)))
    .collect();
  Ok(ZaddPlan {
    final_scores,
    added,
    changed,
    incr_score,
    blocked_incr: false,
  })
}

pub(super) async fn batch_get_scores<'m, K: KvStore>(
  txn: &K::Txn,
  key: &[u8],
  instance: u128,
  members: &[&'m [u8]],
) -> Result<HashMap<&'m [u8], Option<f64>>> {
  let mut subkeys = Vec::with_capacity(members.len().min(MEMBER_BATCH_LIMIT));
  let mut scores = HashMap::with_capacity(members.len());
  for chunk in members.chunks(MEMBER_BATCH_LIMIT) {
    subkeys.clear();
    for member in chunk {
      subkeys.push(instance_subkey(key, ZSET_MEMBER_TAG, instance, member));
    }
    let refs: Vec<&[u8]> = subkeys.iter().map(Vec::as_slice).collect();
    let found = txn.batch_get(&refs, None).await?;
    if found.len() != chunk.len() {
      return Err(Failure::Storage);
    }
    for (&member, raw) in chunk.iter().zip(found) {
      let score = raw.as_deref().map(decode_score_val).transpose()?;
      scores.insert(member, score);
    }
  }
  Ok(scores)
}

/// Writes one snapshot sorted-set entry as an instance header plus both indexes.
pub(super) async fn put_zset_snapshot<K: KvStore>(
  batch: &mut Batch<'_, K>,
  k: Vec<u8>,
  item_li: &[ZSetItem],
  expiry: u64,
) -> Result<bool> {
  if item_li.is_empty() {
    return Ok(false);
  }
  let mut scores: HashMap<&[u8], f64> = HashMap::with_capacity(item_li.len());
  let mut order: Vec<&[u8]> = Vec::with_capacity(item_li.len());
  for item in item_li {
    if item.score.is_nan() {
      return Err(Failure::Storage);
    }
    let score = normalize_score(item.score);
    let member = item.member.as_slice();
    if scores.insert(member, score).is_none() {
      order.push(member);
    }
  }
  let instance = batch.next_instance_id()?;
  let mut len = 0_u64;
  for member in order {
    let score = *scores.get(member).ok_or(Failure::Storage)?;
    let mkey = instance_subkey(&k, ZSET_MEMBER_TAG, instance, member);
    let skey = score_subkey(&k, instance, score, member)?;
    batch.put(mkey, encode_score_val(score).to_vec())?;
    batch.put(skey, Vec::new())?;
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
      tag: TAG_ZSET,
      instance,
    },
  )?;
  batch.put_instance_head(k, TAG_ZSET, &head)?;
  Ok(true)
}

impl<'a, K: KvStore> Batch<'a, K> {
  pub(super) async fn zset(
    &mut self,
    cmd: ZsetCmd,
    k: Vec<u8>,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    let head = self.load_instance_head(&k, TAG_ZSET).await?;
    match cmd {
      ZsetCmd::Zadd => self.zset_add(head, k, args).await,
      ZsetCmd::Zrem => self.zset_rem(head, k, args).await,
      ZsetCmd::Zscore => self.zset_score(head, &k, args).await,
      ZsetCmd::Zcard => {
        if args.len() != 1 {
          return Err(SYNTAX);
        }
        count_reply(usize::try_from(head.map_or(0, |h| h.len)).map_err(|_| Failure::Storage)?)
      }
    }
  }

  pub(super) async fn zset_add(
    &mut self,
    head: Option<InstanceHead>,
    k: Vec<u8>,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    let (opts, pairs) = parse_zadd_args(args)?;
    let initial = if let Some(head) = head {
      let members = dedup_members(pairs.iter().map(|&(m, _)| m));
      batch_get_scores::<K>(&self.txn, &k, head.instance, &members).await?
    } else {
      HashMap::new()
    };
    let plan = plan_zadd(&pairs, &initial, opts)?;
    if plan.blocked_incr {
      return Ok(Reply::Null);
    }
    let created = head.is_none();
    let mut head = match head {
      Some(head) => head,
      None if !plan.final_scores.is_empty() => InstanceHead {
        expiry: 0,
        instance: self.next_instance_id()?,
        len: 0,
        has_field_ttl: false,
      },
      None => {
        return Ok(if opts.incr {
          plan.incr_score.map_or(Reply::Null, Reply::Double)
        } else {
          Reply::Integer(0)
        });
      }
    };
    let mut len_added = 0_u64;
    for (member, next_score) in plan.final_scores {
      let old_score = initial.get(member).copied().flatten();
      if old_score == Some(next_score) {
        continue;
      }
      if let Some(prev) = old_score {
        let old_skey = score_subkey(&k, head.instance, prev, member)?;
        self.delete(old_skey)?;
      } else {
        head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
        len_added = len_added.checked_add(1).ok_or(Failure::Storage)?;
      }
      let new_skey = score_subkey(&k, head.instance, next_score, member)?;
      let mkey = instance_subkey(&k, ZSET_MEMBER_TAG, head.instance, member);
      self.put(new_skey, Vec::new())?;
      self.put(mkey, encode_score_val(next_score).to_vec())?;
    }
    if created || len_added > 0 {
      self.put_instance_head(k, TAG_ZSET, &head)?;
    }
    if opts.incr {
      return Ok(plan.incr_score.map_or(Reply::Null, Reply::Double));
    }
    Ok(Reply::Integer(if opts.ch {
      plan.changed
    } else {
      plan.added
    }))
  }

  async fn zset_rem(
    &mut self,
    head: Option<InstanceHead>,
    k: Vec<u8>,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    if args.len() < 2 {
      return Err(SYNTAX);
    }
    let Some(mut head) = head else {
      return Ok(Reply::Integer(0));
    };
    let members = dedup_members(args[1..].iter().map(CmdArg::as_bytes));
    let existing = batch_get_scores::<K>(&self.txn, &k, head.instance, &members).await?;
    let mut removed = 0_u64;
    for member in members {
      let Some(old_score) = existing.get(member).copied().flatten() else {
        continue;
      };
      let mkey = instance_subkey(&k, ZSET_MEMBER_TAG, head.instance, member);
      let skey = score_subkey(&k, head.instance, old_score, member)?;
      self.delete(mkey)?;
      self.delete(skey)?;
      head.len = head.len.checked_sub(1).ok_or(Failure::Storage)?;
      removed = removed.checked_add(1).ok_or(Failure::Storage)?;
    }
    if removed == 0 {
      return Ok(Reply::Integer(0));
    }
    if head.len == 0 {
      self.delete_expire_index(&k, head.expiry)?;
      self.delete(k)?;
    } else {
      self.put_instance_head(k, TAG_ZSET, &head)?;
    }
    count_reply(usize::try_from(removed).map_err(|_| Failure::Storage)?)
  }

  async fn zset_score(
    &self,
    head: Option<InstanceHead>,
    k: &[u8],
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    if args.len() != 2 {
      return Err(SYNTAX);
    }
    let Some(head) = head else {
      return Ok(Reply::Null);
    };
    let subkey = instance_subkey(k, ZSET_MEMBER_TAG, head.instance, args[1].as_bytes());
    let Some(raw) = self.txn.get(&subkey, None).await? else {
      return Ok(Reply::Null);
    };
    Ok(Reply::Double(decode_score_val(&raw)?))
  }
}
