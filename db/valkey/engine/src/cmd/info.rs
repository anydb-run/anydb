//! Executable-only `COMMAND` introspection handlers derived from `cmd::commands()`.

use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{
  AclCatFlags, CmdArg, CmdFlags, CommandSpec, KeyBeginSearch, KeyFind, KeySpec, KeySpecFlags,
  command_spec,
};
use byte_wild::glob_match;

use super::{CmdDesc, CmdId, KeyExtract, commands};
use crate::{Failure, Result};

const ERR_SYNTAX: Failure = Failure::Command("ERR syntax error");
const ERR_UNKNOWN_CAT: Failure = Failure::Command("ERR No such ACL category");
const ERR_INVALID_CMD: Failure = Failure::Command("ERR Invalid command specified");
const ERR_INVALID_ARITY: Failure =
  Failure::Command("ERR Invalid number of arguments specified for command");
const ERR_INVALID_ARGS: Failure = Failure::Command("ERR Invalid arguments specified for command");
const ERR_NO_KEYS: Failure = Failure::Command("ERR The command has no key arguments");

const CMD_FLAG_NAMES: &[(CmdFlags, &[u8])] = &[
  (CmdFlags::CMD_WRITE, b"write"),
  (CmdFlags::CMD_READONLY, b"readonly"),
  (CmdFlags::CMD_DENYOOM, b"denyoom"),
  (CmdFlags::CMD_ADMIN, b"admin"),
  (CmdFlags::CMD_PUBSUB, b"pubsub"),
  (CmdFlags::CMD_NOSCRIPT, b"noscript"),
  (CmdFlags::CMD_LOADING, b"loading"),
  (CmdFlags::CMD_STALE, b"stale"),
  (CmdFlags::CMD_SKIP_MONITOR, b"skip_monitor"),
  (CmdFlags::CMD_ASKING, b"asking"),
  (CmdFlags::CMD_FAST, b"fast"),
  (CmdFlags::CMD_NO_AUTH, b"no_auth"),
  (CmdFlags::CMD_MAY_REPLICATE, b"may_replicate"),
  (CmdFlags::CMD_SENTINEL, b"sentinel"),
  (CmdFlags::CMD_ONLY_SENTINEL, b"only_sentinel"),
  (CmdFlags::CMD_NO_MULTI, b"no_multi"),
  (CmdFlags::CMD_MOVABLE_KEYS, b"movablekeys"),
  (CmdFlags::CMD_BLOCKING, b"blocking"),
  (CmdFlags::CMD_NO_MANDATORY_KEYS, b"no_mandatory_keys"),
  (CmdFlags::CMD_NO_ASYNC_LOADING, b"no_async_loading"),
  (CmdFlags::CMD_ALLOW_BUSY, b"allow_busy"),
  (CmdFlags::CMD_PROTECTED, b"protected"),
  (CmdFlags::CMD_ALL_DBS, b"all_dbs"),
  (
    CmdFlags::CMD_TOUCHES_ARBITRARY_KEYS,
    b"touches_arbitrary_keys",
  ),
];

const KEY_FLAG_NAMES: &[(KeySpecFlags, &[u8])] = &[
  (KeySpecFlags::RO, b"RO"),
  (KeySpecFlags::RW, b"RW"),
  (KeySpecFlags::OW, b"OW"),
  (KeySpecFlags::RM, b"RM"),
  (KeySpecFlags::ACCESS, b"access"),
  (KeySpecFlags::INSERT, b"insert"),
  (KeySpecFlags::UPDATE, b"update"),
  (KeySpecFlags::DELETE, b"delete"),
  (KeySpecFlags::NOT_KEY, b"not_key"),
  (KeySpecFlags::INCOMPLETE, b"incomplete"),
  (KeySpecFlags::VARIABLE_FLAGS, b"variable_flags"),
];

/// Executes `COMMAND` and its implemented subcommands using only `cmd::commands()`.
///
/// For `COMMAND|*` subcommands, `args` excludes the subcommand token.
pub(crate) fn run(id: CmdId, args: &[CmdArg<'_>]) -> Result<Reply> {
  match id {
    CmdId::Command => command_all(args),
    CmdId::CommandCount => command_count(args),
    CmdId::CommandDocs => command_docs(args),
    CmdId::CommandGetKeys => command_getkeys(args, false),
    CmdId::CommandGetKeysAndFlags => command_getkeys(args, true),
    CmdId::CommandHelp => command_help(args),
    CmdId::CommandInfo => command_info(args),
    CmdId::CommandList => command_list(args),
    _ => Err(Failure::Command("ERR unsupported command")),
  }
}

type KeyHit = (usize, Vec<&'static [u8]>);
type SpecPair = (&'static CmdDesc, &'static CommandSpec);

fn lower_bytes(raw: &[u8]) -> Vec<u8> {
  raw.iter().map(u8::to_ascii_lowercase).collect()
}

fn is_subcommand_of(full_name: &[u8], container: &[u8]) -> bool {
  full_name.len() > container.len() + 1
    && full_name[container.len()] == b'|'
    && full_name[..container.len()].eq_ignore_ascii_case(container)
}

fn pair_of(d: &'static CmdDesc) -> Option<SpecPair> {
  Some((d, d.spec()?))
}

fn lookup_exec(name: &[u8]) -> Option<SpecPair> {
  commands().find_map(|d| {
    d.name
      .eq_ignore_ascii_case(name)
      .then_some(d)
      .and_then(pair_of)
  })
}

fn lookup_exec_sub(container: &[u8], sub: &[u8]) -> Option<SpecPair> {
  commands().find_map(|d| {
    (is_subcommand_of(d.name, container) && d.name[container.len() + 1..].eq_ignore_ascii_case(sub))
      .then_some(d)
      .and_then(pair_of)
  })
}

fn collect_exec_subcommands(container: &[u8]) -> Vec<SpecPair> {
  if container.contains(&b'|') {
    return Vec::new();
  }
  commands()
    .filter_map(|d| {
      is_subcommand_of(d.name, container)
        .then_some(d)
        .and_then(pair_of)
    })
    .collect()
}

fn command_all(args: &[CmdArg<'_>]) -> Result<Reply> {
  if !args.is_empty() {
    return Err(ERR_SYNTAX);
  }
  Ok(Reply::Array(
    commands()
      .filter_map(|d| {
        let spec = d.spec()?;
        let subs = collect_exec_subcommands(d.name);
        Some(info_entry(spec, &subs))
      })
      .collect(),
  ))
}

fn command_count(args: &[CmdArg<'_>]) -> Result<Reply> {
  if !args.is_empty() {
    return Err(ERR_SYNTAX);
  }
  let count = i64::try_from(commands().len()).map_err(|_| Failure::Storage)?;
  Ok(Reply::Integer(count))
}

fn lookup_exec_or_container(raw: &[u8]) -> Option<(&'static CommandSpec, Vec<SpecPair>)> {
  let subs = collect_exec_subcommands(raw);
  let spec = lookup_exec(raw)
    .map(|(_d, spec)| spec)
    .or_else(|| (!subs.is_empty()).then(|| command_spec(raw)).flatten())?;
  Some((spec, subs))
}

fn command_info(args: &[CmdArg<'_>]) -> Result<Reply> {
  Ok(Reply::Array(
    args
      .iter()
      .map(|arg| match lookup_exec_or_container(arg.as_bytes()) {
        Some((spec, subs)) => info_entry(spec, &subs),
        None => Reply::Null,
      })
      .collect(),
  ))
}

fn command_docs(args: &[CmdArg<'_>]) -> Result<Reply> {
  if args.is_empty() {
    let pairs = commands()
      .filter_map(|desc| {
        let spec = desc.spec()?;
        let subs = collect_exec_subcommands(desc.name);
        Some((Reply::Bulk(lower_bytes(spec.name)), doc_entry(spec, &subs)))
      })
      .collect();
    return Ok(Reply::Map(pairs));
  }
  let mut seen: Vec<&'static [u8]> = Vec::with_capacity(args.len());
  let mut pairs = Vec::with_capacity(args.len());
  for arg in args {
    let Some((spec, subs)) = lookup_exec_or_container(arg.as_bytes()) else {
      continue;
    };
    if seen.contains(&spec.name) {
      continue;
    }
    seen.push(spec.name);
    pairs.push((Reply::Bulk(lower_bytes(spec.name)), doc_entry(spec, &subs)));
  }
  Ok(Reply::Map(pairs))
}

fn command_list(args: &[CmdArg<'_>]) -> Result<Reply> {
  let names = match args {
    [] => commands()
      .map(|desc| Reply::Bulk(lower_bytes(desc.name)))
      .collect(),
    [kw, kind, value] if kw.as_bytes().eq_ignore_ascii_case(b"FILTERBY") => {
      let (filter_kind, filter_val) = (kind.as_bytes(), value.as_bytes());
      if filter_kind.eq_ignore_ascii_case(b"MODULE") {
        // No loadable external modules are exposed in the executable table.
        Vec::new()
      } else if filter_kind.eq_ignore_ascii_case(b"ACLCAT") {
        let cat = AclCatFlags::from_name(filter_val).ok_or(ERR_UNKNOWN_CAT)?;
        commands()
          .filter(|desc| desc.spec().is_some_and(|s| s.acl_cat.contains(cat)))
          .map(|desc| Reply::Bulk(lower_bytes(desc.name)))
          .collect()
      } else if filter_kind.eq_ignore_ascii_case(b"PATTERN") {
        let pat_lower = lower_bytes(filter_val);
        commands()
          .filter_map(|desc| {
            let name_lower = lower_bytes(desc.name);
            glob_match(&pat_lower, &name_lower).then_some(Reply::Bulk(name_lower))
          })
          .collect()
      } else {
        return Err(ERR_SYNTAX);
      }
    }
    _ => return Err(ERR_SYNTAX),
  };
  Ok(Reply::Array(names))
}

fn command_help_line(name: &[u8]) -> Option<&'static [u8]> {
  match name {
    b"COMMAND|COUNT" => Some(b"COMMAND COUNT -- Return the total number of executable commands."),
    b"COMMAND|DOCS" => {
      Some(b"COMMAND DOCS [<command-name> ...] -- Return documentary information about commands.")
    }
    b"COMMAND|GETKEYS" => Some(
      b"COMMAND GETKEYS <command> [<arg> ...] -- Return the keys from a full command invocation.",
    ),
    b"COMMAND|GETKEYSANDFLAGS" => Some(
      b"COMMAND GETKEYSANDFLAGS <command> [<arg> ...] -- Return the keys and access flags from a full command invocation.",
    ),
    b"COMMAND|HELP" => Some(b"COMMAND HELP -- Return this help."),
    b"COMMAND|INFO" => {
      Some(b"COMMAND INFO [<command-name> ...] -- Return details about multiple commands.")
    }
    b"COMMAND|LIST" => Some(
      b"COMMAND LIST [FILTERBY (MODULE <module-name> | ACLCAT <category> | PATTERN <pattern>)] -- Return an array of command names.",
    ),
    _ => None,
  }
}

fn command_help(args: &[CmdArg<'_>]) -> Result<Reply> {
  if !args.is_empty() {
    return Err(ERR_SYNTAX);
  }
  Ok(Reply::Array(
    commands()
      .filter_map(|desc| command_help_line(desc.name))
      .map(|line| Reply::Bulk(line.to_vec()))
      .collect(),
  ))
}

fn resolve_target_for_keys(
  argv: &[CmdArg<'_>],
) -> Result<(&'static CmdDesc, &'static CommandSpec)> {
  let Some(first) = argv.first() else {
    return Err(ERR_SYNTAX);
  };
  let name = first.as_bytes();
  let has_subs = commands().any(|desc| is_subcommand_of(desc.name, name));
  if has_subs {
    if let Some(second) = argv.get(1) {
      return lookup_exec_sub(name, second.as_bytes()).ok_or(ERR_INVALID_CMD);
    }
    return lookup_exec(name).ok_or(ERR_INVALID_ARGS);
  }
  lookup_exec(name).ok_or(ERR_INVALID_CMD)
}

fn command_getkeys(argv: &[CmdArg<'_>], with_flags: bool) -> Result<Reply> {
  let (desc, spec) = resolve_target_for_keys(argv)?;
  if !spec.accepts_arg_cnt(argv.len()) {
    return Err(ERR_INVALID_ARITY);
  }
  let keys = if !spec.key_spec_li.is_empty() {
    extract_from_key_specs(spec.key_spec_li, argv)?
  } else if desc.keys != KeyExtract::None {
    extract_from_fallback(desc, argv)?
  } else {
    return Err(ERR_NO_KEYS);
  };
  let items = keys
    .into_iter()
    .map(|(idx, flags)| {
      let key = Reply::Bulk(argv[idx].as_bytes().to_vec());
      if with_flags {
        let flag_items = flags
          .into_iter()
          .map(|name| Reply::Simple(name.to_vec()))
          .collect();
        Reply::Array(vec![key, Reply::Array(flag_items)])
      } else {
        key
      }
    })
    .collect();
  Ok(Reply::Array(items))
}

fn to_usize(raw: i32) -> Result<usize> {
  usize::try_from(raw).map_err(|_| ERR_INVALID_ARGS)
}

fn parse_non_neg_usize(raw: &[u8]) -> Option<usize> {
  if raw.is_empty() || !raw.iter().all(u8::is_ascii_digit) {
    return None;
  }
  raw.iter().try_fold(0_usize, |acc, &b| {
    acc.checked_mul(10)?.checked_add(usize::from(b - b'0'))
  })
}

fn find_begin_index(begin: KeyBeginSearch, argv: &[CmdArg<'_>]) -> Option<usize> {
  match begin {
    KeyBeginSearch::Index { pos } => usize::try_from(pos).ok().filter(|&i| i < argv.len()),
    KeyBeginSearch::Keyword {
      keyword,
      start_from,
    } => {
      let matched = if start_from >= 0 {
        let start = usize::try_from(start_from).ok()?;
        (start..argv.len()).find(|&i| argv[i].as_bytes().eq_ignore_ascii_case(keyword))?
      } else {
        let end = isize::try_from(argv.len())
          .ok()?
          .checked_add(isize::try_from(start_from).ok()?)?;
        let end_u = usize::try_from(end).ok()?;
        (1..=end_u).rev().find(|&i| {
          argv
            .get(i)
            .is_some_and(|a| a.as_bytes().eq_ignore_ascii_case(keyword))
        })?
      };
      matched.checked_add(1).filter(|&next| next < argv.len())
    }
    KeyBeginSearch::Unknown => None,
  }
}

fn key_flag_names(flags: KeySpecFlags) -> Vec<&'static [u8]> {
  KEY_FLAG_NAMES
    .iter()
    .filter_map(|&(bit, name)| flags.contains(bit).then_some(name))
    .collect()
}

fn extract_range_keys(
  spec: &KeySpec,
  begin: usize,
  argv: &[CmdArg<'_>],
  out: &mut Vec<KeyHit>,
) -> Result<()> {
  let KeyFind::Range {
    last_key,
    step,
    limit,
  } = spec.key_find
  else {
    return Ok(());
  };
  let step_u = to_usize(step)
    .ok()
    .filter(|&s| s > 0)
    .ok_or(ERR_INVALID_ARGS)?;
  let end = if last_key >= 0 {
    begin
      .checked_add(to_usize(last_key)?)
      .ok_or(ERR_INVALID_ARGS)?
  } else {
    let raw_end = isize::try_from(argv.len())
      .map_err(|_| ERR_INVALID_ARGS)?
      .checked_add(isize::try_from(last_key).map_err(|_| ERR_INVALID_ARGS)?)
      .ok_or(ERR_INVALID_ARGS)?;
    usize::try_from(raw_end).map_err(|_| ERR_INVALID_ARGS)?
  };
  if end < begin || end >= argv.len() {
    return Err(ERR_INVALID_ARGS);
  }
  let mut stop = end;
  if limit >= 2 {
    let keep = (end - begin + 1) / to_usize(limit)?;
    if keep == 0 {
      return Ok(());
    }
    stop = begin + keep - 1;
  } else if last_key == -1 && step_u > 1 && !(argv.len() - begin).is_multiple_of(step_u) {
    return Err(ERR_INVALID_ARGS);
  }
  let flags = key_flag_names(spec.flag);
  let mut idx = begin;
  while idx <= stop {
    out.push((idx, flags.clone()));
    let Some(next) = idx.checked_add(step_u) else {
      break;
    };
    idx = next;
  }
  Ok(())
}

fn extract_keynum_keys(
  spec: &KeySpec,
  begin: usize,
  argv: &[CmdArg<'_>],
  out: &mut Vec<KeyHit>,
) -> Result<()> {
  let KeyFind::KeyNum {
    key_num_idx,
    first_key,
    step,
  } = spec.key_find
  else {
    return Ok(());
  };
  let step_u = to_usize(step)
    .ok()
    .filter(|&s| s > 0)
    .ok_or(ERR_INVALID_ARGS)?;
  let num_pos = begin
    .checked_add(to_usize(key_num_idx)?)
    .ok_or(ERR_INVALID_ARGS)?;
  let first_pos = begin
    .checked_add(to_usize(first_key)?)
    .ok_or(ERR_INVALID_ARGS)?;
  let num_arg = argv.get(num_pos).ok_or(ERR_INVALID_ARGS)?;
  let num_keys = parse_non_neg_usize(num_arg.as_bytes()).ok_or(ERR_INVALID_ARGS)?;
  if num_keys == 0 {
    return Ok(());
  }
  let span = num_keys.checked_mul(step_u).ok_or(ERR_INVALID_ARGS)?;
  let end_excl = first_pos.checked_add(span).ok_or(ERR_INVALID_ARGS)?;
  if end_excl > argv.len() {
    return Err(ERR_INVALID_ARGS);
  }
  let flags = key_flag_names(spec.flag);
  for i in 0..num_keys {
    out.push((first_pos + i * step_u, flags.clone()));
  }
  Ok(())
}

fn extract_from_key_specs(specs: &[KeySpec], argv: &[CmdArg<'_>]) -> Result<Vec<KeyHit>> {
  let mut out = Vec::new();
  let mut saw_known = false;
  for spec in specs {
    if spec.flag.contains(KeySpecFlags::NOT_KEY) {
      continue;
    }
    if matches!(spec.begin_search, KeyBeginSearch::Unknown)
      || matches!(spec.key_find, KeyFind::Unknown)
    {
      continue;
    }
    saw_known = true;
    let is_optional_keyword = matches!(spec.begin_search, KeyBeginSearch::Keyword { .. });
    let Some(begin) = find_begin_index(spec.begin_search, argv) else {
      // Allow trailing optional index ranges (e.g. `PFMERGE dst` with no sources).
      if is_optional_keyword || !out.is_empty() {
        continue;
      }
      return Err(ERR_INVALID_ARGS);
    };
    match spec.key_find {
      KeyFind::Range { .. } => extract_range_keys(spec, begin, argv, &mut out)?,
      KeyFind::KeyNum { .. } => extract_keynum_keys(spec, begin, argv, &mut out)?,
      KeyFind::Unknown => {}
    }
  }
  if !saw_known {
    return Err(ERR_NO_KEYS);
  }
  Ok(out)
}

fn extract_from_fallback(desc: &CmdDesc, argv: &[CmdArg<'_>]) -> Result<Vec<KeyHit>> {
  let base_flag: &[u8] = if desc.flags.is_write() { b"RW" } else { b"RO" };
  let flags = vec![base_flag];
  let mut out = Vec::new();
  match desc.keys {
    KeyExtract::None => return Err(ERR_NO_KEYS),
    KeyExtract::First => {
      if argv.len() < 2 {
        return Err(ERR_INVALID_ARGS);
      }
      out.push((1, flags));
    }
    KeyExtract::All { step } => {
      let step_u = usize::from(step.max(1));
      if argv.len() < 2 || (step_u > 1 && !(argv.len() - 1).is_multiple_of(step_u)) {
        return Err(ERR_INVALID_ARGS);
      }
      let mut idx = 1;
      while idx < argv.len() {
        out.push((idx, flags.clone()));
        idx += step_u;
      }
    }
    KeyExtract::NumKeys {
      count_idx,
      first_key,
    } => {
      let count_pos = usize::from(count_idx)
        .checked_add(1)
        .ok_or(ERR_INVALID_ARGS)?;
      let first_pos = usize::from(first_key)
        .checked_add(1)
        .ok_or(ERR_INVALID_ARGS)?;
      let count_arg = argv.get(count_pos).ok_or(ERR_INVALID_ARGS)?;
      let count = parse_non_neg_usize(count_arg.as_bytes()).ok_or(ERR_INVALID_ARGS)?;
      let end_excl = first_pos.checked_add(count).ok_or(ERR_INVALID_ARGS)?;
      if end_excl > argv.len() {
        return Err(ERR_INVALID_ARGS);
      }
      for idx in first_pos..end_excl {
        out.push((idx, flags.clone()));
      }
    }
  }
  Ok(out)
}

fn legacy_key_range(specs: &[KeySpec]) -> (i64, i64, i64) {
  let Some(first_spec) = specs.first() else {
    return (0, 0, 0);
  };
  let mut first = 0_i64;
  let mut last = 0_i64;
  let mut step = 0_i64;
  for (i, spec) in specs.iter().enumerate() {
    if spec.flag.contains(KeySpecFlags::INCOMPLETE) {
      return (0, 0, 0);
    }
    let KeyBeginSearch::Index { pos } = spec.begin_search else {
      return (0, 0, 0);
    };
    let KeyFind::Range {
      last_key,
      step: spec_step,
      limit,
    } = spec.key_find
    else {
      return (0, 0, 0);
    };
    if pos <= 0 || spec_step <= 0 || limit != 0 {
      return (0, 0, 0);
    }
    let start = i64::from(pos);
    let end = if last_key < 0 {
      i64::from(last_key)
    } else {
      start + i64::from(last_key)
    };
    if i == 0 {
      first = start;
      last = end;
      step = i64::from(spec_step);
    } else if i64::from(spec_step) != step || last < 0 || start != last + step {
      return (0, 0, 0);
    } else {
      last = end;
    }
  }
  if first_spec.flag.contains(KeySpecFlags::NOT_KEY) && specs.len() == 1 {
    return (0, 0, 0);
  }
  (first, last, step)
}

fn info_flags(flags: CmdFlags) -> Reply {
  Reply::Array(
    CMD_FLAG_NAMES
      .iter()
      .filter(|&&(bit, _)| flags.contains(bit))
      .map(|&(_, name)| Reply::Simple(name.to_vec()))
      .collect(),
  )
}

fn info_acl_cats(cats: AclCatFlags) -> Reply {
  Reply::Array(
    AclCatFlags::CATEGORY_LI
      .iter()
      .filter(|&&(_, bit)| cats.contains(bit))
      .map(|&(name, _)| {
        let mut buf = Vec::with_capacity(name.len() + 1);
        buf.push(b'@');
        buf.extend_from_slice(name.as_bytes());
        Reply::Simple(buf)
      })
      .collect(),
  )
}

fn info_tips(tips: &[&[u8]]) -> Reply {
  Reply::Array(
    tips
      .iter()
      .map(|tip| Reply::Bulk(lower_bytes(tip)))
      .collect(),
  )
}

const GROUP_MAP: &[(AclCatFlags, &[u8])] = &[
  (AclCatFlags::STRING, b"string"),
  (AclCatFlags::HASH, b"hash"),
  (AclCatFlags::LIST, b"list"),
  (AclCatFlags::SET, b"set"),
  (AclCatFlags::SORTEDSET, b"sorted-set"),
  (AclCatFlags::BITMAP, b"bitmap"),
  (AclCatFlags::HYPERLOGLOG, b"hyperloglog"),
  (AclCatFlags::SCRIPTING, b"scripting"),
  (AclCatFlags::KEYSPACE, b"generic"),
  (AclCatFlags::CONNECTION, b"connection"),
  (AclCatFlags::TRANSACTION, b"transactions"),
  (AclCatFlags::PUBSUB, b"pubsub"),
  (AclCatFlags::GEO, b"geo"),
  (AclCatFlags::STREAM, b"stream"),
  (AclCatFlags::ADMIN, b"server"),
];

fn kv_bulk(k: &[u8], v: &[u8]) -> (Reply, Reply) {
  (Reply::Bulk(k.to_vec()), Reply::Bulk(v.to_vec()))
}

fn kv_int(k: &[u8], v: i64) -> (Reply, Reply) {
  (Reply::Bulk(k.to_vec()), Reply::Integer(v))
}

fn kv_reply(k: &[u8], v: Reply) -> (Reply, Reply) {
  (Reply::Bulk(k.to_vec()), v)
}

fn map_type_spec(ty: &[u8], spec: Vec<(Reply, Reply)>) -> Reply {
  Reply::Map(vec![
    kv_bulk(b"type", ty),
    kv_reply(b"spec", Reply::Map(spec)),
  ])
}

fn key_spec_reply(spec: &KeySpec) -> Reply {
  let flags = Reply::Array(
    key_flag_names(spec.flag)
      .into_iter()
      .map(|name| Reply::Simple(name.to_vec()))
      .collect(),
  );
  let begin_search = match spec.begin_search {
    KeyBeginSearch::Index { pos } => {
      map_type_spec(b"index", vec![kv_int(b"index", i64::from(pos))])
    }
    KeyBeginSearch::Keyword {
      keyword,
      start_from,
    } => map_type_spec(
      b"keyword",
      vec![
        kv_bulk(b"keyword", keyword),
        kv_int(b"startfrom", i64::from(start_from)),
      ],
    ),
    KeyBeginSearch::Unknown => map_type_spec(b"unknown", Vec::new()),
  };
  let find_keys = match spec.key_find {
    KeyFind::Range {
      last_key,
      step,
      limit,
    } => map_type_spec(
      b"range",
      vec![
        kv_int(b"lastkey", i64::from(last_key)),
        kv_int(b"keystep", i64::from(step)),
        kv_int(b"limit", i64::from(limit)),
      ],
    ),
    KeyFind::KeyNum {
      key_num_idx,
      first_key,
      step,
    } => map_type_spec(
      b"keynum",
      vec![
        kv_int(b"keynumidx", i64::from(key_num_idx)),
        kv_int(b"firstkey", i64::from(first_key)),
        kv_int(b"keystep", i64::from(step)),
      ],
    ),
    KeyFind::Unknown => map_type_spec(b"unknown", Vec::new()),
  };
  Reply::Map(vec![
    kv_reply(b"flags", flags),
    kv_reply(b"begin_search", begin_search),
    kv_reply(b"find_keys", find_keys),
  ])
}

fn info_entry(spec: &CommandSpec, subs: &[SpecPair]) -> Reply {
  let (first_key, last_key, step) = legacy_key_range(spec.key_spec_li);
  let key_specs = Reply::Array(spec.key_spec_li.iter().map(key_spec_reply).collect());
  let sub_entries = Reply::Array(
    subs
      .iter()
      .map(|(_desc, sub_spec)| info_entry(sub_spec, &[]))
      .collect(),
  );
  Reply::Array(vec![
    Reply::Bulk(lower_bytes(spec.name)),
    Reply::Integer(i64::from(spec.arity)),
    info_flags(spec.command_flag),
    Reply::Integer(first_key),
    Reply::Integer(last_key),
    Reply::Integer(step),
    info_acl_cats(spec.acl_cat),
    info_tips(spec.tip_li),
    key_specs,
    sub_entries,
  ])
}

fn group_for(cats: AclCatFlags) -> &'static [u8] {
  GROUP_MAP
    .iter()
    .find_map(|&(bit, name)| cats.contains(bit).then_some(name))
    .unwrap_or(b"generic")
}

fn summary_for(spec: &CommandSpec, is_container: bool) -> Vec<u8> {
  if is_container {
    return b"A container for executable subcommands.".to_vec();
  }
  let access = if spec.command_flag.contains(CmdFlags::CMD_WRITE) {
    "Write"
  } else if spec.command_flag.contains(CmdFlags::CMD_READONLY) {
    "Read-only"
  } else {
    "Executable"
  };
  let group = group_for(spec.acl_cat);
  let mut out = Vec::with_capacity(access.len() + group.len() + 10);
  out.extend_from_slice(access.as_bytes());
  out.push(b' ');
  out.extend_from_slice(group);
  out.extend_from_slice(b" command.");
  out
}

fn doc_entry(spec: &CommandSpec, subs: &[SpecPair]) -> Reply {
  // `CommandSpec` omits offline prose (`since`/`complexity`/`arguments`),
  // so only compact metadata synthesized from flags and categories is emitted.
  let complexity: &[u8] = if spec.command_flag.contains(CmdFlags::CMD_FAST) {
    b"O(1)"
  } else {
    b"Depends on arguments"
  };
  let mut pairs = vec![
    kv_reply(b"summary", Reply::Bulk(summary_for(spec, !subs.is_empty()))),
    kv_bulk(b"since", b"1.0.0"),
    kv_bulk(b"group", group_for(spec.acl_cat)),
    kv_bulk(b"complexity", complexity),
  ];
  if !subs.is_empty() {
    let sub_pairs = subs
      .iter()
      .map(|(_desc, s)| (Reply::Bulk(lower_bytes(s.name)), doc_entry(s, &[])))
      .collect();
    pairs.push(kv_reply(b"subcommands", Reply::Map(sub_pairs)));
  }
  Reply::Map(pairs)
}
