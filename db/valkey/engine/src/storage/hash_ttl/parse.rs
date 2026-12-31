//! Argument parsing and condition helpers for hash field expiration commands.

use anydb_valkey_proto::CmdArg;

use super::super::{
  Failure, Result, SYNTAX,
  expire::{
    ExpireOpt, ExpireUnit, parse_expire_opt, parse_expire_unit, resolve_expire_at_ms,
    resolve_positive_expire_at_ms,
  },
  number,
};

const NX: u8 = 1;
const XX: u8 = 2;
const GT: u8 = 4;
const LT: u8 = 8;

const BAD_NUMFIELDS: Failure = Failure::Command("ERR numfields must be greater than zero");
const NX_CONFLICT: Failure =
  Failure::Command("ERR NX and XX, GT or LT options at the same time are not compatible");
const GT_LT_CONFLICT: Failure =
  Failure::Command("ERR GT and LT options at the same time are not compatible");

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

fn parse_field_expire_flags(args: &[CmdArg<'_>]) -> Result<(u8, usize)> {
  let mut flags = 0_u8;
  let mut idx = 0_usize;
  while let Some(arg) = args.get(idx) {
    let opt = arg.as_bytes();
    if opt.eq_ignore_ascii_case(b"FIELDS") {
      break;
    } else if opt.eq_ignore_ascii_case(b"NX") {
      flags |= NX;
    } else if opt.eq_ignore_ascii_case(b"XX") {
      flags |= XX;
    } else if opt.eq_ignore_ascii_case(b"GT") {
      flags |= GT;
    } else if opt.eq_ignore_ascii_case(b"LT") {
      flags |= LT;
    } else {
      return Err(SYNTAX);
    }
    idx += 1;
  }
  if flags & NX != 0 && flags & (XX | GT | LT) != 0 {
    return Err(NX_CONFLICT);
  }
  if flags & GT != 0 && flags & LT != 0 {
    return Err(GT_LT_CONFLICT);
  }
  Ok((flags, idx))
}

pub(super) fn field_expire_blocked(flags: u8, previous: u64, expiry: u64) -> bool {
  // Persistent fields have no deadline, so they behave as infinite TTL.
  let current = (previous != 0).then_some(previous);
  (flags & NX != 0 && current.is_some())
    || (flags & XX != 0 && current.is_none())
    || (flags & GT != 0 && current.is_none_or(|c| expiry <= c))
    || (flags & LT != 0 && current.is_some_and(|c| expiry >= c))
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
  let (flags, offset) = parse_field_expire_flags(&args[2..])?;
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
