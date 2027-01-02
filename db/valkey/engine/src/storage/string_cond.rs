//! Conditional string update and delete commands plus shared expiry parsing.
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;

use super::{
  Batch, OK, Result, SYNTAX, TAG_STRING, WRONGTYPE,
  expire::{
    ExpireOpt, ExpireUnit, parse_expire_opt, parse_expire_unit, resolve_positive_expire_at_ms,
  },
  expire_index::IndexTarget,
  key, number, pack, split,
};

/// Conditional string write and delete commands dispatched through `Batch`.
#[derive(Clone, Copy)]
pub(super) enum StringCondCmd {
  GetDel,
  GetEx,
  GetSet,
  SetNx,
  SetEx,
  PsetEx,
  DelEx,
  DelIfEq,
}

#[derive(Clone, Copy)]
enum SetCond<'a> {
  Nx,
  Xx,
  IfEq(&'a [u8]),
  IfNe(&'a [u8]),
}

#[derive(Clone, Copy)]
enum SetExpiry {
  None,
  KeepTtl,
  At(u64),
}

struct SetPlan<'a> {
  cond: Option<SetCond<'a>>,
  get: bool,
  expiry: SetExpiry,
}

impl SetPlan<'_> {
  const fn needs_read(&self) -> bool {
    self.cond.is_some() || self.get || matches!(self.expiry, SetExpiry::KeepTtl)
  }
}

/// Parses `SET` options after `[key, value]`, returning `Some(expiry_ms)` when
/// the command is unconditional and requires no pre-read, or `None` when the
/// caller must fall back to a transactional read-modify-write `Batch`.
pub(crate) fn parse_unconditional_set_expiry(opts: &[CmdArg<'_>], now: u64) -> Result<Option<u64>> {
  let plan = parse_set_plan(opts, now)?;
  if plan.needs_read() {
    return Ok(None);
  }
  Ok(Some(match plan.expiry {
    SetExpiry::At(ts) => ts,
    SetExpiry::None | SetExpiry::KeepTtl => 0,
  }))
}

enum GetExAction {
  Keep,
  Persist,
  SetExpiry(u64),
}

#[derive(Clone, Copy)]
enum DelCond<'a> {
  IfEq(&'a [u8]),
  IfNe(&'a [u8]),
}

fn parse_set_plan<'a>(args: &'a [CmdArg<'_>], now: u64) -> Result<SetPlan<'a>> {
  let mut cond = None;
  let mut get = false;
  let mut expiry = None;
  let mut opts = args.iter();
  while let Some(arg) = opts.next() {
    let opt = arg.as_bytes();
    if opt.eq_ignore_ascii_case(b"NX") {
      if cond.is_some() {
        return Err(SYNTAX);
      }
      cond = Some(SetCond::Nx);
    } else if opt.eq_ignore_ascii_case(b"XX") {
      if cond.is_some() {
        return Err(SYNTAX);
      }
      cond = Some(SetCond::Xx);
    } else if opt.eq_ignore_ascii_case(b"IFEQ") {
      if cond.is_some() {
        return Err(SYNTAX);
      }
      let expected = opts.next().ok_or(SYNTAX)?.as_bytes();
      cond = Some(SetCond::IfEq(expected));
    } else if opt.eq_ignore_ascii_case(b"IFNE") {
      if cond.is_some() {
        return Err(SYNTAX);
      }
      let expected = opts.next().ok_or(SYNTAX)?.as_bytes();
      cond = Some(SetCond::IfNe(expected));
    } else if opt.eq_ignore_ascii_case(b"GET") {
      get = true;
    } else if !parse_expire_opt(opt, &mut opts, &mut expiry, now)? {
      return Err(SYNTAX);
    }
  }
  let expiry = match expiry {
    None => SetExpiry::None,
    Some(ExpireOpt::KeepTtl) => SetExpiry::KeepTtl,
    Some(ExpireOpt::AtMs(ts)) => SetExpiry::At(ts),
  };
  Ok(SetPlan { cond, get, expiry })
}

fn parse_getex_action(args: &[CmdArg<'_>], now: u64) -> Result<GetExAction> {
  match args {
    [] => Ok(GetExAction::Keep),
    [opt] if opt.as_bytes().eq_ignore_ascii_case(b"PERSIST") => Ok(GetExAction::Persist),
    [opt, val] => {
      let unit = parse_expire_unit(opt.as_bytes()).ok_or(SYNTAX)?;
      let raw = number::<u64>(val.as_bytes())?;
      let ts = resolve_positive_expire_at_ms(unit, raw, now)?;
      Ok(GetExAction::SetExpiry(ts))
    }
    _ => Err(SYNTAX),
  }
}

fn parse_del_cond<'a>(op: &'a [u8], value: &'a [u8]) -> Result<DelCond<'a>> {
  if op.eq_ignore_ascii_case(b"IFEQ") {
    Ok(DelCond::IfEq(value))
  } else if op.eq_ignore_ascii_case(b"IFNE") {
    Ok(DelCond::IfNe(value))
  } else {
    Err(SYNTAX)
  }
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Persists a string value or deletes the key when `expiry` has already elapsed.
  pub(super) fn write_string_with_expiry(
    &mut self,
    k: Vec<u8>,
    old_expiry: u64,
    value: &[u8],
    expiry: u64,
  ) -> Result<()> {
    if expiry != 0 && expiry <= self.now {
      self.delete_main_key(k, old_expiry)
    } else {
      self.sync_expire_index(&k, old_expiry, expiry, IndexTarget::String)?;
      self.put(k, pack(value, expiry))
    }
  }

  /// Executes `SET` with optional `NX`, `XX`, `IFEQ`, `IFNE`, `GET`, `KEEPTTL` and expiry flags.
  pub(super) async fn exec_set_ext(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let val_arg = args.get(1).ok_or(SYNTAX)?;
    let plan = parse_set_plan(&args[2..], self.now)?;
    self.apply_set(k, val_arg.as_bytes(), plan).await
  }

  /// Executes `GETDEL`, `GETEX`, `GETSET`, `SETNX`, `SETEX`, `PSETEX`, `DELEX` and `DELIFEQ`.
  pub(super) async fn string_cond_cmd(
    &mut self,
    cmd: StringCondCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    let first = args.first().ok_or(SYNTAX)?;
    let k = key(self.head, first.as_bytes());
    match cmd {
      StringCondCmd::GetDel => self.getdel(k, args).await,
      StringCondCmd::GetEx => self.getex(k, args).await,
      StringCondCmd::GetSet => {
        let [_, val_arg] = args else {
          return Err(SYNTAX);
        };
        let plan = SetPlan {
          cond: None,
          get: true,
          expiry: SetExpiry::None,
        };
        self.apply_set(k, val_arg.as_bytes(), plan).await
      }
      StringCondCmd::SetNx => {
        let [_, val_arg] = args else {
          return Err(SYNTAX);
        };
        let plan = SetPlan {
          cond: Some(SetCond::Nx),
          get: false,
          expiry: SetExpiry::None,
        };
        let reply = self.apply_set(k, val_arg.as_bytes(), plan).await?;
        Ok(Reply::Integer(i64::from(!matches!(reply, Reply::NullBulk))))
      }
      StringCondCmd::SetEx => self.setex(k, args, ExpireUnit::Seconds).await,
      StringCondCmd::PsetEx => self.setex(k, args, ExpireUnit::Millis).await,
      StringCondCmd::DelEx => {
        let [_, op_arg, val_arg] = args else {
          return Err(SYNTAX);
        };
        let cond = parse_del_cond(op_arg.as_bytes(), val_arg.as_bytes())?;
        self.apply_del_cond(k, cond).await
      }
      StringCondCmd::DelIfEq => {
        let [_, val_arg] = args else {
          return Err(SYNTAX);
        };
        self
          .apply_del_cond(k, DelCond::IfEq(val_arg.as_bytes()))
          .await
      }
    }
  }

  async fn setex(&mut self, k: Vec<u8>, args: &[CmdArg<'_>], unit: ExpireUnit) -> Result<Reply> {
    let [_, ttl_arg, val_arg] = args else {
      return Err(SYNTAX);
    };
    let raw = number::<u64>(ttl_arg.as_bytes())?;
    let ts = resolve_positive_expire_at_ms(unit, raw, self.now)?;
    let plan = SetPlan {
      cond: None,
      get: false,
      expiry: SetExpiry::At(ts),
    };
    self.apply_set(k, val_arg.as_bytes(), plan).await
  }

  async fn apply_set(&mut self, k: Vec<u8>, value: &[u8], plan: SetPlan<'_>) -> Result<Reply> {
    // Unconditional SET skips the pre-read to keep the common write path minimal.
    if !plan.needs_read() {
      let expiry = match plan.expiry {
        SetExpiry::At(ts) => ts,
        SetExpiry::None | SetExpiry::KeepTtl => 0,
      };
      self.write_string_with_expiry(k, 0, value, expiry)?;
      return Ok(Reply::status(OK));
    }
    let old = self.txn.get(&k, None).await?;
    let previous = old
      .as_deref()
      .map(split)
      .transpose()?
      .filter(|(expires, ..)| *expires == 0 || *expires > self.now);
    let check_string = plan.get || matches!(plan.cond, Some(SetCond::IfEq(_) | SetCond::IfNe(_)));
    if check_string
      && let Some((_, tag, _)) = previous
      && tag != TAG_STRING
    {
      return Err(WRONGTYPE);
    }
    let allowed = match plan.cond {
      None => true,
      Some(SetCond::Nx) => previous.is_none(),
      Some(SetCond::Xx) => previous.is_some(),
      Some(SetCond::IfEq(expected)) => matches!(previous, Some((_, _, body)) if body == expected),
      Some(SetCond::IfNe(expected)) => previous.is_none_or(|(_, _, body)| body != expected),
    };
    let reply = if plan.get {
      previous.map_or(Reply::NullBulk, |(_, _, body)| Reply::Bulk(body.to_vec()))
    } else if allowed {
      Reply::status(OK)
    } else {
      Reply::NullBulk
    };
    if !allowed {
      return Ok(reply);
    }
    let expiry = match plan.expiry {
      SetExpiry::None => 0,
      SetExpiry::KeepTtl => previous.map_or(0, |(expires, ..)| expires),
      SetExpiry::At(ts) => ts,
    };
    let old_expiry = previous.map_or(0, |(expires, ..)| expires);
    if previous.is_some() || expiry == 0 || expiry > self.now {
      self.write_string_with_expiry(k, old_expiry, value, expiry)?;
    }
    Ok(reply)
  }

  async fn getdel(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 1 {
      return Err(SYNTAX);
    }
    let old = self.txn.get(&k, None).await?;
    let Some((expiry, tag, body)) = old
      .as_deref()
      .map(split)
      .transpose()?
      .filter(|(expires, ..)| *expires == 0 || *expires > self.now)
    else {
      return Ok(Reply::NullBulk);
    };
    if tag != TAG_STRING {
      return Err(WRONGTYPE);
    }
    let reply = Reply::Bulk(body.to_vec());
    self.delete_expire_index(&k, expiry)?;
    self.delete(k)?;
    Ok(reply)
  }

  async fn getex(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let action = parse_getex_action(&args[1..], self.now)?;
    let old = self.txn.get(&k, None).await?;
    let Some((current_expiry, tag, body)) = old
      .as_deref()
      .map(split)
      .transpose()?
      .filter(|(expires, ..)| *expires == 0 || *expires > self.now)
    else {
      return Ok(Reply::NullBulk);
    };
    if tag != TAG_STRING {
      return Err(WRONGTYPE);
    }
    let reply = Reply::Bulk(body.to_vec());
    match action {
      GetExAction::Keep => {}
      GetExAction::Persist => {
        if current_expiry != 0 {
          self.write_string_with_expiry(k, current_expiry, body, 0)?;
        }
      }
      GetExAction::SetExpiry(expiry) => {
        self.write_string_with_expiry(k, current_expiry, body, expiry)?;
      }
    }
    Ok(reply)
  }

  async fn apply_del_cond(&mut self, k: Vec<u8>, cond: DelCond<'_>) -> Result<Reply> {
    let old = self.txn.get(&k, None).await?;
    let Some((expiry, tag, body)) = old
      .as_deref()
      .map(split)
      .transpose()?
      .filter(|(expires, ..)| *expires == 0 || *expires > self.now)
    else {
      return Ok(Reply::Integer(0));
    };
    if tag != TAG_STRING {
      return Err(WRONGTYPE);
    }
    let matched = match cond {
      DelCond::IfEq(expected) => body == expected,
      DelCond::IfNe(expected) => body != expected,
    };
    if !matched {
      return Ok(Reply::Integer(0));
    }
    self.delete_expire_index(&k, expiry)?;
    self.delete(k)?;
    Ok(Reply::Integer(1))
  }
}
