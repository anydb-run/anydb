//! Atomic multi-key conditional write and expiration commands (`MSETNX`, `MSETEX`).
use core::slice::Iter;

use anydb_ddl::ValkeyDbHead;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use ihash::{HashMap, HashMapExt};

use super::{
  Access, Batch, Failure, INTEGER, Result, SYNTAX, expire_index::IndexTarget, key, number, pack,
  split,
};

const NUMKEYS_POSITIVE: Failure = Failure::Command("ERR numkeys should be greater than 0");

#[derive(Clone, Copy)]
enum MsetCond {
  Nx,
  Xx,
}

#[derive(Clone, Copy)]
enum MsetExpiry {
  None,
  KeepTtl,
  At(u64),
}

impl MsetExpiry {
  const fn resolve(self, prev_expiry: Option<u64>) -> u64 {
    match self {
      Self::None => 0,
      Self::KeepTtl => match prev_expiry {
        Some(expiry) => expiry,
        None => 0,
      },
      Self::At(ts) => ts,
    }
  }
}

#[derive(Clone, Copy)]
struct MsetOpts {
  cond: Option<MsetCond>,
  expiry: MsetExpiry,
}

struct WriteEntry<'a> {
  db_key: Vec<u8>,
  value: &'a [u8],
}

fn parse_expiry(
  opts: &mut Iter<'_, CmdArg<'_>>,
  absolute: bool,
  scale: u64,
  now: u64,
) -> Result<u64> {
  let n = number::<u64>(opts.next().ok_or(SYNTAX)?.as_bytes())?;
  if n == 0 {
    return Err(INTEGER);
  }
  n.checked_mul(scale)
    .and_then(|ms| ms.checked_add(if absolute { 0 } else { now }))
    .filter(|&x| x <= i64::MAX as u64)
    .ok_or(INTEGER)
}

fn parse_msetex_opts(args: &[CmdArg<'_>], now: u64) -> Result<MsetOpts> {
  let mut cond = None;
  let mut expiry = None;
  let mut opts = args.iter();
  while let Some(arg) = opts.next() {
    let opt = arg.as_bytes();
    if opt.eq_ignore_ascii_case(b"NX") {
      if cond.is_some() {
        return Err(SYNTAX);
      }
      cond = Some(MsetCond::Nx);
    } else if opt.eq_ignore_ascii_case(b"XX") {
      if cond.is_some() {
        return Err(SYNTAX);
      }
      cond = Some(MsetCond::Xx);
    } else if opt.eq_ignore_ascii_case(b"KEEPTTL") {
      if expiry.is_some() {
        return Err(SYNTAX);
      }
      expiry = Some(MsetExpiry::KeepTtl);
    } else {
      if expiry.is_some() {
        return Err(SYNTAX);
      }
      let (absolute, scale) = if opt.eq_ignore_ascii_case(b"EX") {
        (false, 1000)
      } else if opt.eq_ignore_ascii_case(b"PX") {
        (false, 1)
      } else if opt.eq_ignore_ascii_case(b"EXAT") {
        (true, 1000)
      } else if opt.eq_ignore_ascii_case(b"PXAT") {
        (true, 1)
      } else {
        return Err(SYNTAX);
      };
      expiry = Some(MsetExpiry::At(parse_expiry(
        &mut opts, absolute, scale, now,
      )?));
    }
  }
  Ok(MsetOpts {
    cond,
    expiry: expiry.unwrap_or(MsetExpiry::None),
  })
}

/// Checks write access on every input key and deduplicates pairs (last duplicate wins).
fn build_plan<'a>(
  access: &Access,
  head: ValkeyDbHead,
  pair_args: &'a [CmdArg<'_>],
) -> Result<Vec<WriteEntry<'a>>> {
  let (pairs, rem) = pair_args.as_chunks::<2>();
  if !rem.is_empty() {
    return Err(SYNTAX);
  }
  let mut entries: Vec<WriteEntry<'a>> = Vec::with_capacity(pairs.len());
  let mut index: HashMap<&'a [u8], usize> = HashMap::with_capacity(pairs.len());
  for [raw, value] in pairs {
    let raw_key = raw.as_bytes();
    access.check(raw_key, true)?;
    if let Some(&idx) = index.get(raw_key) {
      let entry = entries.get_mut(idx).ok_or(Failure::Storage)?;
      entry.value = value.as_bytes();
    } else {
      let idx = entries.len();
      entries.push(WriteEntry {
        db_key: key(head, raw_key),
        value: value.as_bytes(),
      });
      index.insert(raw_key, idx);
    }
  }
  Ok(entries)
}

fn live_expiry(raw: Option<&[u8]>, now: u64) -> Result<Option<u64>> {
  let Some(raw) = raw else {
    return Ok(None);
  };
  let (expiry, ..) = split(raw)?;
  if expiry != 0 && expiry <= now {
    return Ok(None);
  }
  Ok(Some(expiry))
}

fn check_condition(cond: Option<MsetCond>, existing: &[Option<u64>]) -> bool {
  match cond {
    None => true,
    Some(MsetCond::Nx) => existing.iter().all(Option::is_none),
    Some(MsetCond::Xx) => existing.iter().all(Option::is_some),
  }
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Executes `MSETNX key value [key value ...]` atomically inside this transaction.
  pub(super) async fn msetnx(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.is_empty() || !args.len().is_multiple_of(2) {
      return Err(SYNTAX);
    }
    let plan = build_plan(access, self.head, args)?;
    let opts = MsetOpts {
      cond: Some(MsetCond::Nx),
      expiry: MsetExpiry::None,
    };
    self.apply_mset_plan(plan, opts).await
  }

  /// Executes `MSETEX numkeys key value ... [NX|XX] [EX|PX|EXAT|PXAT|KEEPTTL]` atomically.
  pub(super) async fn msetex(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let numkeys = number::<i64>(args.first().ok_or(SYNTAX)?.as_bytes())?;
    if numkeys <= 0 {
      return Err(NUMKEYS_POSITIVE);
    }
    let numkeys = usize::try_from(numkeys).map_err(|_| INTEGER)?;
    let pair_len = numkeys.checked_mul(2).ok_or(SYNTAX)?;
    let opt_start = 1_usize.checked_add(pair_len).ok_or(SYNTAX)?;
    if opt_start > args.len() {
      return Err(SYNTAX);
    }
    // Validate trailing options before checking keys or reading storage.
    let opts = parse_msetex_opts(&args[opt_start..], self.now)?;
    let plan = build_plan(access, self.head, &args[1..opt_start])?;
    self.apply_mset_plan(plan, opts).await
  }

  fn write_mset_entry(
    &mut self,
    entry: WriteEntry<'_>,
    old_expiry: u64,
    expiry: u64,
  ) -> Result<()> {
    if expiry != 0 && expiry <= self.now {
      self.delete_main_key(entry.db_key, old_expiry)
    } else {
      self.sync_expire_index(&entry.db_key, old_expiry, expiry, IndexTarget::String)?;
      self.put(entry.db_key, pack(entry.value, expiry))
    }
  }

  async fn apply_mset_plan(&mut self, plan: Vec<WriteEntry<'_>>, opts: MsetOpts) -> Result<Reply> {
    let need_read = opts.cond.is_some() || matches!(opts.expiry, MsetExpiry::KeepTtl);
    if need_read {
      let refs: Vec<&[u8]> = plan.iter().map(|entry| entry.db_key.as_slice()).collect();
      let found = self.txn.batch_get(&refs, None).await?;
      if found.len() != plan.len() {
        return Err(Failure::Storage);
      }
      let mut expiries = Vec::with_capacity(found.len());
      for raw in found {
        expiries.push(live_expiry(raw.as_deref(), self.now)?);
      }
      if !check_condition(opts.cond, &expiries) {
        return Ok(Reply::Integer(0));
      }
      for (entry, prev_expiry) in plan.into_iter().zip(expiries) {
        self.write_mset_entry(
          entry,
          prev_expiry.unwrap_or(0),
          opts.expiry.resolve(prev_expiry),
        )?;
      }
    } else {
      let expiry = opts.expiry.resolve(None);
      for entry in plan {
        self.write_mset_entry(entry, 0, expiry)?;
      }
    }
    Ok(Reply::Integer(1))
  }
}
