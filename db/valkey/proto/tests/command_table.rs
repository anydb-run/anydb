//! Static command catalogue coverage, ordering and lookup behavior.

use anydb_valkey_proto::{
  AclCatFlags, COMMAND_SPEC_TABLE, ChannelFlags, CmdFlags, DbIdArgs, KeyBeginSearch, KeyFind,
  KeySpecFlags, command_spec, command_spec_sub,
};

fn spec(name: &[u8]) -> &'static anydb_valkey_proto::CommandSpec {
  command_spec(name).unwrap_or_else(|| panic!("missing command {name:?}"))
}

#[test]
fn table_covers_the_upstream_catalogue() {
  assert_eq!(COMMAND_SPEC_TABLE.len(), 451);
}

#[test]
fn table_is_sorted_unique_and_normalized() {
  for pair in COMMAND_SPEC_TABLE.windows(2) {
    assert!(
      pair[0].name < pair[1].name,
      "unsorted or duplicate: {:?} / {:?}",
      pair[0].name,
      pair[1].name
    );
  }
  for spec in COMMAND_SPEC_TABLE {
    assert!(!spec.name.is_empty());
    assert!(
      spec.name.iter().all(|&byte| byte.is_ascii_uppercase()
        || byte.is_ascii_digit()
        || matches!(byte, b'|' | b'-' | b'_')),
      "non-normalized name: {:?}",
      spec.name
    );
  }
}

#[test]
fn every_table_entry_is_reachable_by_lookup() {
  for spec in COMMAND_SPEC_TABLE {
    assert_eq!(
      command_spec(spec.name).map(|found| found.name),
      Some(spec.name)
    );
  }
}

#[test]
fn acl_category_name_round_trip() {
  for (name, flag) in AclCatFlags::CATEGORY_LI {
    assert_eq!(AclCatFlags::from_name(name.as_bytes()), Some(flag));
    assert_eq!(flag.name(), Some(name));
  }
  assert_eq!(AclCatFlags::from_name(b"not-a-category"), None);
}

#[test]
fn lookup_is_case_insensitive() {
  let upper = spec(b"GET");
  assert_eq!(upper.name, b"GET");
  assert_eq!(command_spec(b"get").unwrap().name, b"GET");
  assert_eq!(command_spec(b"GeT").unwrap().name, b"GET");
  assert!(command_spec(b"NOT-A-COMMAND").is_none());
}

#[test]
fn get_spec_matches_upstream_metadata() {
  let get = spec(b"GET");
  assert_eq!(get.arity, 2);
  assert!(get.accepts_arg_cnt(2));
  assert!(!get.accepts_arg_cnt(1));
  assert!(!get.accepts_arg_cnt(3));
  assert!(
    get
      .command_flags
      .contains(CmdFlags::CMD_READONLY | CmdFlags::CMD_FAST)
  );
  assert!(
    get
      .acl_cat
      .contains(AclCatFlags::READ | AclCatFlags::STRING | AclCatFlags::FAST)
  );
  let [key_spec] = get.key_spec_li else {
    panic!("GET must have one key spec");
  };
  assert_eq!(key_spec.flags, KeySpecFlags::RO | KeySpecFlags::ACCESS);
  assert_eq!(key_spec.begin_search, KeyBeginSearch::Index { pos: 1 });
  assert_eq!(
    key_spec.key_find,
    KeyFind::Range {
      last_key: 0,
      step: 1,
      limit: 0,
    }
  );
}

#[test]
fn every_subcommand_entry_is_reachable_by_container_lookup() {
  for spec in COMMAND_SPEC_TABLE {
    if let Some(pos) = spec.name.iter().position(|&byte| byte == b'|') {
      let (container, sub) = (&spec.name[..pos], &spec.name[pos + 1..]);
      assert_eq!(
        command_spec_sub(container, sub).map(|found| found.name),
        Some(spec.name)
      );
    }
  }
}

#[test]
fn subcommand_lookup_uses_the_container() {
  let help = spec(b"ACL|HELP");
  assert_eq!(command_spec_sub(b"acl", b"help").unwrap().name, help.name);
  assert_eq!(command_spec_sub(b"ACL", b"HELP").unwrap().arity, 2);
  assert!(command_spec_sub(b"ACL", b"NOT-A-SUBCOMMAND").is_none());
  assert!(command_spec(b"HELP").is_none());
}

#[test]
fn all_dbs_flag_is_exposed() {
  assert!(
    spec(b"FLUSHALL")
      .command_flags
      .contains(CmdFlags::CMD_ALL_DBS)
  );
  assert!(
    spec(b"CLUSTER|MIGRATESLOTS")
      .command_flags
      .contains(CmdFlags::CMD_ALL_DBS)
  );
  assert!(!spec(b"GET").command_flags.contains(CmdFlags::CMD_ALL_DBS));
}

#[test]
fn db_id_arg_covers_database_command() {
  assert_eq!(spec(b"SELECT").db_id_args, DbIdArgs::Position(&[1]));
  assert_eq!(spec(b"SWAPDB").db_id_args, DbIdArgs::Position(&[1, 2]));
  assert_eq!(spec(b"MOVE").db_id_args, DbIdArgs::Position(&[2]));
  assert_eq!(
    spec(b"COPY").db_id_args,
    DbIdArgs::Keyword {
      keyword: b"DB",
      from: 3,
    }
  );
  assert_eq!(spec(b"GET").db_id_args, DbIdArgs::None);
}

#[test]
fn channel_spec_records_pubsub_access() {
  let [subscribe] = spec(b"SUBSCRIBE").channel_spec_li else {
    panic!("SUBSCRIBE must have one channel spec");
  };
  assert!(subscribe.flags.contains(ChannelFlags::SUBSCRIBE));
  assert_eq!((subscribe.start, subscribe.count), (1, -1));

  let [publish] = spec(b"PUBLISH").channel_spec_li else {
    panic!("PUBLISH must have one channel spec");
  };
  assert_eq!(publish.flags, ChannelFlags::PUBLISH);
  assert_eq!((publish.start, publish.count), (1, 1));

  let [pattern] = spec(b"PSUBSCRIBE").channel_spec_li else {
    panic!("PSUBSCRIBE must have one channel spec");
  };
  assert!(
    pattern
      .flags
      .contains(ChannelFlags::PATTERN | ChannelFlags::SUBSCRIBE)
  );
  assert!(spec(b"GET").channel_spec_li.is_empty());
}

#[test]
fn key_spec_keyword_and_unknown_are_preserved() {
  let [read_spec] = spec(b"XREAD").key_spec_li else {
    panic!("XREAD must have one key spec");
  };
  assert_eq!(
    read_spec.begin_search,
    KeyBeginSearch::Keyword {
      keyword: b"STREAMS",
      start_from: 1,
    }
  );
  assert_eq!(
    read_spec.key_find,
    KeyFind::Range {
      last_key: -1,
      step: 1,
      limit: 2,
    }
  );

  let sort = spec(b"SORT");
  assert_eq!(sort.key_spec_li.len(), 3);
  assert!(
    sort
      .key_spec_li
      .iter()
      .any(|key_spec| key_spec.begin_search == KeyBeginSearch::Unknown
        && key_spec.key_find == KeyFind::Unknown)
  );
}

#[test]
fn key_num_key_find_is_preserved() {
  let key_spec = spec(b"LMPOP")
    .key_spec_li
    .first()
    .expect("LMPOP must have a key spec");
  assert_eq!(
    key_spec.key_find,
    KeyFind::KeyNum {
      key_num_idx: 0,
      first_key: 1,
      step: 1,
    }
  );
}

#[test]
fn every_acl_category_is_used() {
  for (name, flag) in AclCatFlags::CATEGORY_LI {
    assert!(
      COMMAND_SPEC_TABLE
        .iter()
        .any(|spec| spec.acl_cat.contains(flag)),
      "category {name} is not assigned to any command"
    );
  }
}

#[test]
fn no_command_carries_an_unknown_acl_bit() {
  let known_mask = AclCatFlags::CATEGORY_LI
    .iter()
    .fold(AclCatFlags::EMPTY, |acc, (_, flag)| acc | *flag);
  assert_eq!(known_mask, AclCatFlags::ALL);
  for spec in COMMAND_SPEC_TABLE {
    assert_eq!(
      spec.acl_cat.bits() & !known_mask.bits(),
      0,
      "{:?}",
      spec.name
    );
  }
}

#[test]
fn arity_negative_means_a_minimum() {
  let subscribe = spec(b"SUBSCRIBE");
  assert_eq!(subscribe.arity, -2);
  assert!(subscribe.accepts_arg_cnt(2));
  assert!(subscribe.accepts_arg_cnt(7));
  assert!(!subscribe.accepts_arg_cnt(1));
}
