//! Executable-only `COMMAND` introspection handlers derived from `cmd::commands()`.

#[path = "info_meta.rs"]
mod meta;

use core::cmp::Ordering;

use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{
  AclCatFlags, CmdArg, CommandSpec, KeyBeginSearch, KeyFind, KeySpec, KeySpecFlags, command_spec,
};
use byte_wild::glob_match;
use ihash::{HashSet, HashSetExt};
use meta::{SpecPair, doc_entry, info_entry, key_flag_names, lower_bytes};

use super::{CMD_TABLE, CmdDesc, CmdId, KeyExtract, commands, route::cmp_upper_ci};
use crate::{Failure, Result, storage};

const ERR_SYNTAX: Failure = Failure::Command("ERR syntax error");
const ERR_UNKNOWN_CAT: Failure = Failure::Command("ERR No such ACL category");
const ERR_INVALID_CMD: Failure = Failure::Command("ERR Invalid command specified");
const ERR_INVALID_ARITY: Failure =
  Failure::Command("ERR Invalid number of arguments specified for command");
const ERR_INVALID_ARGS: Failure = Failure::Command("ERR Invalid arguments specified for command");
const ERR_NO_KEYS: Failure = Failure::Command("ERR The command has no key arguments");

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

fn is_subcommand_of(full_name: &[u8], container: &[u8]) -> bool {
  full_name.len() > container.len() + 1
    && full_name[container.len()] == b'|'
    && full_name[..container.len()].eq_ignore_ascii_case(container)
}

fn pair_of(d: &'static CmdDesc) -> Option<SpecPair> {
  Some((d, d.spec()?))
}

fn cmp_container_pipe(table_name: &[u8], container: &[u8]) -> Ordering {
  let min_len = table_name.len().min(container.len());
  for idx in 0..min_len {
    let ord = table_name[idx].cmp(&container[idx].to_ascii_uppercase());
    if ord != Ordering::Equal {
      return ord;
    }
  }
  if table_name.len() <= container.len() {
    Ordering::Less
  } else {
    table_name[container.len()].cmp(&b'|')
  }
}

fn cmp_sub_ci(table_name: &[u8], container: &[u8], sub: &[u8]) -> Ordering {
  match cmp_container_pipe(table_name, container) {
    Ordering::Equal => cmp_upper_ci(&table_name[container.len() + 1..], sub),
    ord => ord,
  }
}

fn lookup_exec(name: &[u8]) -> Option<SpecPair> {
  CMD_TABLE
    .binary_search_by(|d| cmp_upper_ci(d.name, name))
    .ok()
    .and_then(|idx| pair_of(&CMD_TABLE[idx]))
}

fn lookup_exec_sub(container: &[u8], sub: &[u8]) -> Option<SpecPair> {
  if container.contains(&b'|') {
    return None;
  }
  CMD_TABLE
    .binary_search_by(|d| cmp_sub_ci(d.name, container, sub))
    .ok()
    .and_then(|idx| pair_of(&CMD_TABLE[idx]))
}

fn sub_start_idx(container: &[u8]) -> usize {
  CMD_TABLE.partition_point(|d| cmp_container_pipe(d.name, container) == Ordering::Less)
}

fn has_exec_subcommands(container: &[u8]) -> bool {
  !container.contains(&b'|')
    && CMD_TABLE
      .get(sub_start_idx(container))
      .is_some_and(|d| is_subcommand_of(d.name, container))
}

fn collect_exec_subcommands(container: &[u8]) -> Vec<SpecPair> {
  if container.contains(&b'|') {
    return Vec::new();
  }
  let start = sub_start_idx(container);
  let mut subs = Vec::new();
  for desc in &CMD_TABLE[start..] {
    if !is_subcommand_of(desc.name, container) {
      break;
    }
    if let Some(pair) = pair_of(desc) {
      subs.push(pair);
    }
  }
  subs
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
  let mut seen = HashSet::with_capacity(args.len());
  let mut pairs = Vec::with_capacity(args.len());
  for arg in args {
    let Some((spec, subs)) = lookup_exec_or_container(arg.as_bytes()) else {
      continue;
    };
    if !seen.insert(spec.name) {
      continue;
    }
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
  if has_exec_subcommands(name) {
    if let Some(second) = argv.get(1) {
      return lookup_exec_sub(name, second.as_bytes()).ok_or(ERR_INVALID_CMD);
    }
    return lookup_exec(name).ok_or(ERR_INVALID_ARGS);
  }
  lookup_exec(name).ok_or(ERR_INVALID_CMD)
}

#[derive(Clone, Copy)]
enum ArgvView<'a, 'b> {
  Full(&'a [CmdArg<'b>]),
  Rest {
    cmd_name: &'static [u8],
    rest: &'a [CmdArg<'b>],
  },
}

impl<'a, 'b> ArgvView<'a, 'b> {
  fn len(self) -> usize {
    match self {
      Self::Full(argv) => argv.len(),
      Self::Rest { rest, .. } => rest.len() + 1,
    }
  }

  fn get_bytes(self, idx: usize) -> Option<&'a [u8]> {
    match self {
      Self::Full(argv) => argv.get(idx).map(CmdArg::as_bytes),
      Self::Rest { cmd_name, rest } => {
        if idx == 0 {
          Some(cmd_name)
        } else {
          rest.get(idx - 1).map(CmdArg::as_bytes)
        }
      }
    }
  }
}

fn command_getkeys(argv: &[CmdArg<'_>], with_flags: bool) -> Result<Reply> {
  let (desc, spec) = resolve_target_for_keys(argv)?;
  if !spec.accepts_arg_cnt(argv.len()) {
    return Err(ERR_INVALID_ARITY);
  }
  let view = ArgvView::Full(argv);
  let keys = extract_keys_unified(desc, spec, view)?;
  let items = keys
    .into_iter()
    .map(|(idx, flags)| {
      let key = Reply::Bulk(view.get_bytes(idx).unwrap_or_default().to_vec());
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

/// Extracts logical keys referenced by `desc` and `args` (excluding the command name),
/// invoking `on_key(key_bytes, is_write)` for each key using the same single-source
/// key specifications as `COMMAND GETKEYS*`.
pub(crate) fn extract_cmd_keys<'a>(
  desc: &CmdDesc,
  args: &'a [CmdArg<'_>],
  mut on_key: impl FnMut(&'a [u8], bool),
) {
  let view = ArgvView::Rest {
    cmd_name: desc.name,
    rest: args,
  };
  let hits = match command_spec(desc.name) {
    Some(spec) if !spec.key_spec_li.is_empty() => extract_keys_unified(desc, spec, view),
    _ => extract_from_fallback(desc, view),
  };
  let Ok(hits) = hits else {
    return;
  };
  for (idx, flags) in hits {
    if let Some(key) = view.get_bytes(idx) {
      let is_write = flags
        .iter()
        .any(|&f| matches!(f, b"RW" | b"OW" | b"RM" | b"insert" | b"update" | b"delete"));
      on_key(key, is_write);
    }
  }
}

fn extract_keys_unified(
  desc: &CmdDesc,
  spec: &CommandSpec,
  argv: ArgvView<'_, '_>,
) -> Result<Vec<KeyHit>> {
  if matches!(desc.id, CmdId::Sort | CmdId::SortRo) {
    return extract_sort_keys(desc.id == CmdId::Sort, argv);
  }
  if !spec.key_spec_li.is_empty() {
    return extract_from_key_specs(spec.key_spec_li, argv);
  }
  extract_from_fallback(desc, argv)
}

fn extract_sort_keys(allow_store: bool, argv: ArgvView<'_, '_>) -> Result<Vec<KeyHit>> {
  if argv.len() < 2 {
    return Err(ERR_INVALID_ARGS);
  }
  let ro_flags = key_flag_names(KeySpecFlags::RO | KeySpecFlags::ACCESS);
  let mut out = vec![(1, ro_flags.clone())];
  let mut idx = 2_usize;
  while let Some(opt) = argv.get_bytes(idx) {
    if opt.eq_ignore_ascii_case(b"BY") {
      let pat = argv.get_bytes(idx + 1).ok_or(ERR_SYNTAX)?;
      if !pat.eq_ignore_ascii_case(b"NOSORT") {
        out.push((idx + 1, ro_flags.clone()));
      }
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"GET") {
      let pat = argv.get_bytes(idx + 1).ok_or(ERR_SYNTAX)?;
      if pat != b"#" {
        out.push((idx + 1, ro_flags.clone()));
      }
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"LIMIT") {
      if argv.get_bytes(idx + 2).is_none() {
        return Err(ERR_SYNTAX);
      }
      idx += 3;
    } else if opt.eq_ignore_ascii_case(b"ASC")
      || opt.eq_ignore_ascii_case(b"DESC")
      || opt.eq_ignore_ascii_case(b"ALPHA")
    {
      idx += 1;
    } else if allow_store && opt.eq_ignore_ascii_case(b"STORE") {
      if argv.get_bytes(idx + 1).is_none() {
        return Err(ERR_SYNTAX);
      }
      out.push((
        idx + 1,
        key_flag_names(KeySpecFlags::OW | KeySpecFlags::UPDATE),
      ));
      idx += 2;
    } else {
      return Err(ERR_SYNTAX);
    }
  }
  Ok(out)
}

fn to_usize(raw: i32) -> Result<usize> {
  usize::try_from(raw).map_err(|_| ERR_INVALID_ARGS)
}

fn parse_non_neg_usize(raw: &[u8]) -> Option<usize> {
  storage::number::<usize>(raw).ok()
}

fn find_begin_index(begin: KeyBeginSearch, argv: ArgvView<'_, '_>) -> Option<usize> {
  match begin {
    KeyBeginSearch::Index { pos } => usize::try_from(pos).ok().filter(|&i| i < argv.len()),
    KeyBeginSearch::Keyword {
      keyword,
      start_from,
    } => {
      let matched = if start_from >= 0 {
        let start = usize::try_from(start_from).ok()?;
        (start..argv.len()).find(|&i| {
          argv
            .get_bytes(i)
            .is_some_and(|a| a.eq_ignore_ascii_case(keyword))
        })?
      } else {
        let end = isize::try_from(argv.len())
          .ok()?
          .checked_add(isize::try_from(start_from).ok()?)?;
        let end_u = usize::try_from(end).ok()?;
        (1..=end_u).rev().find(|&i| {
          argv
            .get_bytes(i)
            .is_some_and(|a| a.eq_ignore_ascii_case(keyword))
        })?
      };
      matched.checked_add(1).filter(|&next| next < argv.len())
    }
    KeyBeginSearch::Unknown => None,
  }
}

fn extract_range_keys(
  spec: &KeySpec,
  begin: usize,
  argv: ArgvView<'_, '_>,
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
    let span = end - begin + 1;
    let limit_u = to_usize(limit)?;
    if !span.is_multiple_of(limit_u) {
      return Err(ERR_INVALID_ARGS);
    }
    let keep = span / limit_u;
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
  argv: ArgvView<'_, '_>,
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
  let num_raw = argv.get_bytes(num_pos).ok_or(ERR_INVALID_ARGS)?;
  let num_keys = parse_non_neg_usize(num_raw).ok_or(ERR_INVALID_ARGS)?;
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

fn extract_from_key_specs(specs: &[KeySpec], argv: ArgvView<'_, '_>) -> Result<Vec<KeyHit>> {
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

fn extract_from_fallback(desc: &CmdDesc, argv: ArgvView<'_, '_>) -> Result<Vec<KeyHit>> {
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
      let count_raw = argv.get_bytes(count_pos).ok_or(ERR_INVALID_ARGS)?;
      let count = parse_non_neg_usize(count_raw).ok_or(ERR_INVALID_ARGS)?;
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
