//! Reply builders and protocol metadata formatters for `COMMAND` subcommands.

use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{
  AclCatFlags, CmdFlags, CommandSpec, KeyBeginSearch, KeyFind, KeySpec, KeySpecFlags,
};

use super::super::CmdDesc;

pub(super) type SpecPair = (&'static CmdDesc, &'static CommandSpec);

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

pub(super) fn lower_bytes(raw: &[u8]) -> Vec<u8> {
  raw.iter().map(u8::to_ascii_lowercase).collect()
}

pub(super) fn key_flag_names(flags: KeySpecFlags) -> Vec<&'static [u8]> {
  KEY_FLAG_NAMES
    .iter()
    .filter_map(|&(bit, name)| flags.contains(bit).then_some(name))
    .collect()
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

pub(super) fn info_entry(spec: &CommandSpec, subs: &[SpecPair]) -> Reply {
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

pub(super) fn doc_entry(spec: &CommandSpec, subs: &[SpecPair]) -> Reply {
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
