//! Integration tests for `VK3_41`: executable-only `COMMAND` introspection.

use std::{collections::BTreeSet, error::Error, str::from_utf8};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, Meter, Session, cmd::commands};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

fn session(version: RespVersion) -> Session {
  Session {
    org: OrgId::new(41),
    resource: DatabaseId::new(4101),
    user: UserId::new(1),
    generation: 4101,
    db: 0,
    access: Access {
      prefix: Vec::new(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version,
  }
}

fn resp_cmd(part_li: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", part_li.len()).into_bytes();
  for part in part_li {
    out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
    out.extend_from_slice(part);
    out.extend_from_slice(b"\r\n");
  }
  out
}

async fn run<K: KvStore>(
  store: &K,
  sess: &mut Session,
  part_li: &[&[u8]],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let raw = resp_cmd(part_li);
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let used = sess
    .pipeline(store, &meter, &raw, &mut out, &abort.token())
    .await?;
  if used != raw.len() {
    return Err("pipeline did not consume full request".into());
  }
  Ok(out.as_slice().to_vec())
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Frame {
  Null,
  Simple(Vec<u8>),
  Error(Vec<u8>),
  Int(i64),
  Bulk(Vec<u8>),
  Array(Vec<Frame>),
  Map(Vec<(Frame, Frame)>),
}

fn take_crlf<'a>(raw: &'a [u8], at: &mut usize) -> Result<&'a [u8], Box<dyn Error>> {
  let rest = raw.get(*at..).ok_or("truncated RESP frame")?;
  let end = rest
    .windows(2)
    .position(|pair| pair == b"\r\n")
    .ok_or("missing CRLF in RESP frame")?;
  let line = &rest[..end];
  *at += end + 2;
  Ok(line)
}

fn decode_frame(raw: &[u8], at: &mut usize) -> Result<Frame, Box<dyn Error>> {
  let head = take_crlf(raw, at)?;
  let (&tag, rest) = head.split_first().ok_or("empty RESP line")?;
  match tag {
    b'_' => Ok(Frame::Null),
    b'+' => Ok(Frame::Simple(rest.to_vec())),
    b'-' => Ok(Frame::Error(rest.to_vec())),
    b':' => Ok(Frame::Int(from_utf8(rest)?.parse()?)),
    b'$' => {
      if rest == b"-1" {
        return Ok(Frame::Null);
      }
      let len: usize = from_utf8(rest)?.parse()?;
      let end = (*at).checked_add(len).ok_or("bulk length overflow")?;
      let body = raw.get(*at..end).ok_or("truncated bulk body")?.to_vec();
      if raw.get(end..end + 2) != Some(b"\r\n") {
        return Err("missing trailing CRLF".into());
      }
      *at = end + 2;
      Ok(Frame::Bulk(body))
    }
    b'*' => {
      let count: usize = from_utf8(rest)?.parse()?;
      let mut items = Vec::with_capacity(count);
      for _ in 0..count {
        items.push(decode_frame(raw, at)?);
      }
      Ok(Frame::Array(items))
    }
    b'%' => {
      let count: usize = from_utf8(rest)?.parse()?;
      let mut pairs = Vec::with_capacity(count);
      for _ in 0..count {
        let key = decode_frame(raw, at)?;
        let val = decode_frame(raw, at)?;
        pairs.push((key, val));
      }
      Ok(Frame::Map(pairs))
    }
    _ => Err("unexpected RESP frame type".into()),
  }
}

fn parse(raw: &[u8]) -> Result<Frame, Box<dyn Error>> {
  let mut at = 0;
  let frame = decode_frame(raw, &mut at)?;
  if at != raw.len() {
    return Err("unexpected trailing bytes".into());
  }
  Ok(frame)
}

fn bulk_strings(frame: &Frame) -> Result<Vec<String>, Box<dyn Error>> {
  let Frame::Array(items) = frame else {
    return Err("expected array reply".into());
  };
  let mut out = Vec::with_capacity(items.len());
  for item in items {
    let Frame::Bulk(raw) = item else {
      return Err("expected bulk string element".into());
    };
    out.push(String::from_utf8(raw.clone())?);
  }
  Ok(out)
}

fn map_lookup<'a>(frame: &'a Frame, target: &[u8]) -> Option<&'a Frame> {
  match frame {
    Frame::Map(pairs) => pairs.iter().find_map(|(k, v)| match k {
      Frame::Bulk(raw) if raw.as_slice() == target => Some(v),
      _ => None,
    }),
    Frame::Array(items) if items.len() % 2 == 0 => {
      let mut i = 0;
      while i < items.len() {
        if let Frame::Bulk(raw) = &items[i]
          && raw.as_slice() == target
        {
          return Some(&items[i + 1]);
        }
        i += 2;
      }
      None
    }
    _ => None,
  }
}

fn map_keys(frame: &Frame) -> Result<Vec<String>, Box<dyn Error>> {
  match frame {
    Frame::Map(pairs) => {
      let mut keys = Vec::with_capacity(pairs.len());
      for (k, _) in pairs {
        let Frame::Bulk(raw) = k else {
          return Err("expected bulk map key".into());
        };
        keys.push(String::from_utf8(raw.clone())?);
      }
      Ok(keys)
    }
    _ => Err("expected RESP3 map".into()),
  }
}

fn assert_err_prefix(frame: &Frame, prefix: &[u8]) -> TestResult {
  let Frame::Error(msg) = frame else {
    return Err(format!("expected error reply, got {frame:?}").into());
  };
  assert!(
    msg.starts_with(prefix),
    "expected error starting with {:?}, got {:?}",
    from_utf8(prefix),
    from_utf8(msg)
  );
  Ok(())
}

#[test]
fn vk3_41_count_list_and_command_match_executable_table() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(RespVersion::Resp2);
    let expected_cnt = commands().len();

    let count = parse(&run(&store, &mut sess, &[b"COMMAND", b"COUNT"]).await?)?;
    assert_eq!(count, Frame::Int(i64::try_from(expected_cnt)?));

    let list_frame = parse(&run(&store, &mut sess, &[b"COMMAND", b"LIST"]).await?)?;
    let list_names = bulk_strings(&list_frame)?;
    assert_eq!(list_names.len(), expected_cnt);

    let all_frame = parse(&run(&store, &mut sess, &[b"COMMAND"]).await?)?;
    let Frame::Array(all_entries) = all_frame else {
      return Err("COMMAND must return an array".into());
    };
    assert_eq!(all_entries.len(), expected_cnt);

    let name_set: BTreeSet<&str> = list_names.iter().map(String::as_str).collect();
    assert_eq!(name_set.len(), expected_cnt);
    for forbidden in [
      "flushall",
      "config",
      "config|get",
      "commandlog",
      "acl|list",
      "acl",
    ] {
      assert!(
        !name_set.contains(forbidden),
        "unimplemented command leaked: {forbidden}"
      );
    }
    for required in [
      "get",
      "set",
      "mset",
      "command",
      "command|count",
      "command|docs",
      "command|getkeys",
      "command|getkeysandflags",
      "command|help",
      "command|info",
      "command|list",
      "script|load",
      "function|list",
    ] {
      assert!(
        name_set.contains(required),
        "missing executable command: {required}"
      );
    }

    // Extra args rejected for bare COMMAND and COMMAND COUNT.
    assert_err_prefix(
      &parse(&run(&store, &mut sess, &[b"COMMAND", b"COUNT", b"extra"]).await?)?,
      b"ERR",
    )?;
    assert_err_prefix(
      &parse(&run(&store, &mut sess, &[b"COMMAND", b"UNKNOWN_SUB"]).await?)?,
      b"ERR",
    )?;
    TestResult::Ok(())
  })
}

#[test]
fn vk3_41_command_list_filters_and_invalid_combinations() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(RespVersion::Resp2);

    // FILTERBY PATTERN is case-insensitive and supports glob wildcards.
    let pat_lower = bulk_strings(&parse(
      &run(
        &store,
        &mut sess,
        &[b"command", b"list", b"filterby", b"pattern", b"get*"],
      )
      .await?,
    )?)?;
    let pat_upper = bulk_strings(&parse(
      &run(
        &store,
        &mut sess,
        &[b"COMMAND", b"LIST", b"FILTERBY", b"PATTERN", b"GET*"],
      )
      .await?,
    )?)?;
    assert_eq!(pat_lower, pat_upper);
    assert!(pat_lower.contains(&"get".to_owned()));
    assert!(pat_lower.contains(&"getrange".to_owned()));
    assert!(!pat_lower.contains(&"set".to_owned()));

    let sub_pat = bulk_strings(&parse(
      &run(
        &store,
        &mut sess,
        &[b"COMMAND", b"LIST", b"FILTERBY", b"PATTERN", b"SCRIPT|*"],
      )
      .await?,
    )?)?;
    assert!(sub_pat.contains(&"script|load".to_owned()));
    assert!(sub_pat.contains(&"script|kill".to_owned()));
    assert!(!sub_pat.contains(&"script|unknown".to_owned()));

    // FILTERBY ACLCAT returns only executable members of that category.
    let scripting = bulk_strings(&parse(
      &run(
        &store,
        &mut sess,
        &[b"COMMAND", b"LIST", b"FILTERBY", b"ACLCAT", b"SCRIPTING"],
      )
      .await?,
    )?)?;
    assert!(scripting.contains(&"eval".to_owned()));
    assert!(scripting.contains(&"script|load".to_owned()));
    assert!(scripting.contains(&"script|kill".to_owned()));
    assert!(scripting.contains(&"function|dump".to_owned()));

    // FILTERBY MODULE returns empty array because no module commands are exposed.
    let mod_res = parse(
      &run(
        &store,
        &mut sess,
        &[b"COMMAND", b"LIST", b"FILTERBY", b"MODULE", b"json"],
      )
      .await?,
    )?;
    assert_eq!(mod_res, Frame::Array(Vec::new()));

    // Invalid filter combinations.
    assert_err_prefix(
      &parse(&run(&store, &mut sess, &[b"COMMAND", b"LIST", b"FILTERBY"]).await?)?,
      b"ERR",
    )?;
    assert_err_prefix(
      &parse(
        &run(
          &store,
          &mut sess,
          &[b"COMMAND", b"LIST", b"FILTERBY", b"ACLCAT"],
        )
        .await?,
      )?,
      b"ERR",
    )?;
    assert_err_prefix(
      &parse(
        &run(
          &store,
          &mut sess,
          &[b"COMMAND", b"LIST", b"FILTERBY", b"ACLCAT", b"nosuchcat"],
        )
        .await?,
      )?,
      b"ERR",
    )?;
    assert_err_prefix(
      &parse(
        &run(
          &store,
          &mut sess,
          &[b"COMMAND", b"LIST", b"FILTERBY", b"BOGUS", b"x"],
        )
        .await?,
      )?,
      b"ERR",
    )?;
    assert_err_prefix(
      &parse(
        &run(
          &store,
          &mut sess,
          &[
            b"COMMAND",
            b"LIST",
            b"FILTERBY",
            b"ACLCAT",
            b"read",
            b"PATTERN",
            b"get*",
          ],
        )
        .await?,
      )?,
      b"ERR",
    )?;
    TestResult::Ok(())
  })
}

#[test]
fn vk3_41_command_info_nested_subcommands_and_null_for_missing() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(RespVersion::Resp2);

    // No names returns empty array.
    assert_eq!(
      parse(&run(&store, &mut sess, &[b"COMMAND", b"INFO"]).await?)?,
      Frame::Array(Vec::new())
    );

    let info_frame = parse(
      &run(
        &store,
        &mut sess,
        &[
          b"COMMAND",
          b"INFO",
          b"get",
          b"MSET",
          b"flushall",
          b"script",
          b"acl|list",
          b"script|load",
        ],
      )
      .await?,
    )?;
    let Frame::Array(entries) = info_frame else {
      return Err("COMMAND INFO must return array".into());
    };
    assert_eq!(entries.len(), 6);

    // GET: [name, arity, flags, first, last, step, acl, tips, key_specs, subs]
    let Frame::Array(get_row) = &entries[0] else {
      return Err("expected GET info entry".into());
    };
    assert_eq!(get_row.len(), 10);
    assert_eq!(get_row[0], Frame::Bulk(b"get".to_vec()));
    assert_eq!(get_row[1], Frame::Int(2));
    assert_eq!(get_row[3], Frame::Int(1));
    assert_eq!(get_row[4], Frame::Int(1));
    assert_eq!(get_row[5], Frame::Int(1));

    // MSET: step=2 repeating key-value pairs.
    let Frame::Array(mset_row) = &entries[1] else {
      return Err("expected MSET info entry".into());
    };
    assert_eq!(mset_row[0], Frame::Bulk(b"mset".to_vec()));
    assert_eq!(mset_row[3], Frame::Int(1));
    assert_eq!(mset_row[4], Frame::Int(-1));
    assert_eq!(mset_row[5], Frame::Int(2));

    // Unimplemented command returns null.
    assert_eq!(entries[2], Frame::Null);

    // Container SCRIPT includes implemented subcommands (including script|kill).
    let Frame::Array(script_row) = &entries[3] else {
      return Err("expected SCRIPT container info entry".into());
    };
    assert_eq!(script_row[0], Frame::Bulk(b"script".to_vec()));
    let Frame::Array(script_subs) = &script_row[9] else {
      return Err("expected SCRIPT subcommands array".into());
    };
    let mut sub_names = Vec::new();
    for sub in script_subs {
      if let Frame::Array(row) = sub
        && let Frame::Bulk(raw) = &row[0]
      {
        sub_names.push(String::from_utf8(raw.clone())?);
      }
    }
    assert!(sub_names.contains(&"script|load".to_owned()));
    assert!(sub_names.contains(&"script|kill".to_owned()));

    // Unimplemented subcommand returns null; implemented subcommand returns row.
    assert_eq!(entries[4], Frame::Null);
    let Frame::Array(load_row) = &entries[5] else {
      return Err("expected SCRIPT|LOAD info entry".into());
    };
    assert_eq!(load_row[0], Frame::Bulk(b"script|load".to_vec()));

    // RESP3 encodes missing command as `_`.
    let mut sess3 = session(RespVersion::Resp3);
    assert_eq!(
      run(&store, &mut sess3, &[b"COMMAND", b"INFO", b"flushall"]).await?,
      b"*1\r\n_\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn vk3_41_command_getkeys_and_flags_groups_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(RespVersion::Resp2);

    // Repeating key-value pairs (2+ groups).
    assert_eq!(
      bulk_strings(&parse(
        &run(
          &store,
          &mut sess,
          &[b"COMMAND", b"GETKEYS", b"MSET", b"a", b"1", b"b", b"2"],
        )
        .await?,
      )?)?,
      vec!["a", "b"]
    );
    assert_eq!(
      bulk_strings(&parse(
        &run(
          &store,
          &mut sess,
          &[
            b"command", b"getkeys", b"mset", b"k1", b"v1", b"k2", b"v2", b"k3", b"v3"
          ],
        )
        .await?,
      )?)?,
      vec!["k1", "k2", "k3"]
    );

    // KeyNum with step=2 (MSETEX) and step=1 (EVAL).
    assert_eq!(
      bulk_strings(&parse(
        &run(
          &store,
          &mut sess,
          &[
            b"COMMAND", b"GETKEYS", b"MSETEX", b"2", b"k1", b"v1", b"k2", b"v2", b"EX", b"60"
          ],
        )
        .await?,
      )?)?,
      vec!["k1", "k2"]
    );
    assert_eq!(
      bulk_strings(&parse(
        &run(
          &store,
          &mut sess,
          &[
            b"COMMAND",
            b"GETKEYS",
            b"EVAL",
            b"return 1",
            b"2",
            b"ek1",
            b"ek2",
            b"arg1"
          ],
        )
        .await?,
      )?)?,
      vec!["ek1", "ek2"]
    );
    assert_eq!(
      parse(
        &run(
          &store,
          &mut sess,
          &[b"COMMAND", b"GETKEYS", b"EVAL", b"return 1", b"0"],
        )
        .await?,
      )?,
      Frame::Array(Vec::new())
    );

    assert_eq!(
      bulk_strings(&parse(
        &run(
          &store,
          &mut sess,
          &[b"COMMAND", b"GETKEYS", b"PFMERGE", b"dst"]
        )
        .await?,
      )?)?,
      vec!["dst"]
    );

    // Multi-spec command with flags (BITOP).
    let flags_frame = parse(
      &run(
        &store,
        &mut sess,
        &[
          b"COMMAND",
          b"GETKEYSANDFLAGS",
          b"BITOP",
          b"AND",
          b"dst",
          b"s1",
          b"s2",
        ],
      )
      .await?,
    )?;
    assert_eq!(
      flags_frame,
      Frame::Array(vec![
        Frame::Array(vec![
          Frame::Bulk(b"dst".to_vec()),
          Frame::Array(vec![
            Frame::Simple(b"OW".to_vec()),
            Frame::Simple(b"update".to_vec()),
          ]),
        ]),
        Frame::Array(vec![
          Frame::Bulk(b"s1".to_vec()),
          Frame::Array(vec![
            Frame::Simple(b"RO".to_vec()),
            Frame::Simple(b"access".to_vec()),
          ]),
        ]),
        Frame::Array(vec![
          Frame::Bulk(b"s2".to_vec()),
          Frame::Array(vec![
            Frame::Simple(b"RO".to_vec()),
            Frame::Simple(b"access".to_vec()),
          ]),
        ]),
      ])
    );

    // Wrong key counts, odd MSET pair, missing key spec, and unimplemented commands.
    for bad in [
      &[b"COMMAND".as_slice(), b"GETKEYS", b"MSET", b"a", b"1", b"b"][..],
      &[b"COMMAND".as_slice(), b"GETKEYS", b"MSET"][..],
      &[
        b"COMMAND".as_slice(),
        b"GETKEYS",
        b"MSETEX",
        b"2",
        b"k1",
        b"v1",
        b"k2",
      ][..],
      &[
        b"COMMAND".as_slice(),
        b"GETKEYS",
        b"EVAL",
        b"return 1",
        b"3",
        b"k1",
        b"k2",
      ][..],
      &[
        b"COMMAND".as_slice(),
        b"GETKEYS",
        b"EVAL",
        b"return 1",
        b"-1",
      ][..],
      &[b"COMMAND".as_slice(), b"GETKEYS", b"PING"][..],
      &[
        b"COMMAND".as_slice(),
        b"GETKEYS",
        b"SCRIPT",
        b"LOAD",
        b"return 1",
      ][..],
      &[b"COMMAND".as_slice(), b"GETKEYS", b"SCRIPT", b"KILL"][..],
      &[b"COMMAND".as_slice(), b"GETKEYS", b"FLUSHALL"][..],
      &[b"COMMAND".as_slice(), b"GETKEYSANDFLAGS", b"FLUSHALL"][..],
      &[b"COMMAND".as_slice(), b"GETKEYS"][..],
      &[b"COMMAND".as_slice(), b"GETKEYSANDFLAGS"][..],
    ] {
      assert_err_prefix(&parse(&run(&store, &mut sess, bad).await?)?, b"ERR")?;
    }
    TestResult::Ok(())
  })
}

#[test]
fn vk3_41_command_docs_and_help() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(RespVersion::Resp3);

    // DOCS with no args matches executable count.
    let all_docs = parse(&run(&store, &mut sess, &[b"COMMAND", b"DOCS"]).await?)?;
    assert_eq!(map_keys(&all_docs)?.len(), commands().len());

    // DOCS deduplicates names, omits unknown/unimplemented commands, and nests containers.
    let docs = parse(
      &run(
        &store,
        &mut sess,
        &[
          b"COMMAND",
          b"DOCS",
          b"get",
          b"GET",
          b"flushall",
          b"script",
          b"acl|list",
        ],
      )
      .await?,
    )?;
    assert_eq!(map_keys(&docs)?, vec!["get", "script"]);
    let get_doc = map_lookup(&docs, b"get").ok_or("missing get doc")?;
    assert!(map_lookup(get_doc, b"summary").is_some());
    assert!(map_lookup(get_doc, b"since").is_some());
    assert_eq!(
      map_lookup(get_doc, b"group"),
      Some(&Frame::Bulk(b"string".to_vec()))
    );
    assert_eq!(
      map_lookup(get_doc, b"complexity"),
      Some(&Frame::Bulk(b"O(1)".to_vec()))
    );
    let script_doc = map_lookup(&docs, b"script").ok_or("missing script doc")?;
    let sub_map = map_lookup(script_doc, b"subcommands").ok_or("missing script subcommands")?;
    let sub_keys = map_keys(sub_map)?;
    assert!(sub_keys.contains(&"script|load".to_owned()));
    assert!(sub_keys.contains(&"script|kill".to_owned()));

    // HELP lists all implemented COMMAND subcommands and rejects extra args.
    let help = bulk_strings(&parse(
      &run(&store, &mut sess, &[b"COMMAND", b"HELP"]).await?,
    )?)?;
    assert_eq!(help.len(), 7);
    assert!(help.iter().any(|line| line.starts_with("COMMAND COUNT ")));
    assert!(help.iter().any(|line| line.starts_with("COMMAND DOCS ")));
    assert!(help.iter().any(|line| line.starts_with("COMMAND GETKEYS ")));
    assert!(
      help
        .iter()
        .any(|line| line.starts_with("COMMAND GETKEYSANDFLAGS "))
    );
    assert!(help.iter().any(|line| line.starts_with("COMMAND HELP ")));
    assert!(help.iter().any(|line| line.starts_with("COMMAND INFO ")));
    assert!(help.iter().any(|line| line.starts_with("COMMAND LIST ")));
    assert_err_prefix(
      &parse(&run(&store, &mut sess, &[b"COMMAND", b"HELP", b"extra"]).await?)?,
      b"ERR",
    )?;
    TestResult::Ok(())
  })
}
