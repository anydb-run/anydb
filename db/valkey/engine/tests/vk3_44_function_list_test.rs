//! Integration tests for `VK3_44`: byte glob filtering and simple-string flags
//! in `FUNCTION LIST` across RESP2 and RESP3.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, Meter, Session};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const DEMO_SRC: &str = "#!lua name=demo\n\
  redis.register_function{function_name='ro', callback=function() return 'ok' end, flags={'no-writes'}}\n";

const DAMO_SRC: &str = "#!lua name=damo\n\
  redis.register_function{function_name='alt', callback=function() return 'alt' end, flags={'no-writes'}}\n";

const UPPER_SRC: &str = "#!lua name=Demo\n\
  redis.register_function('up', function() return 'up' end)\n";

const STAR_SRC: &str = "#!lua name=d*mo\n\
  redis.register_function('star', function() return 'star' end)\n";

const QMARK_SRC: &str = "#!lua name=d?mo\n\
  redis.register_function('qmark', function() return 'qmark' end)\n";

const BRACKET_SRC: &str = "#!lua name=d[ae]mo\n\
  redis.register_function('bracket', function() return 'bracket' end)\n";

fn session(org: u64, resource: u64, version: RespVersion) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(resource),
    user: UserId::new(1),
    generation: resource,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version,
  }
}

fn resp_cmd(part_li: &[&str]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", part_li.len()).into_bytes();
  for part in part_li {
    out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
    out.extend_from_slice(part.as_bytes());
    out.extend_from_slice(b"\r\n");
  }
  out
}

fn bulk(raw: &str) -> String {
  format!("${}\r\n{raw}\r\n", raw.len())
}

fn expected_demo_reply(version: RespVersion, with_code: bool) -> Vec<u8> {
  let (lib_head, fn_head) = match version {
    RespVersion::Resp2 => (if with_code { "*8\r\n" } else { "*6\r\n" }, "*6\r\n"),
    RespVersion::Resp3 => (if with_code { "%4\r\n" } else { "%3\r\n" }, "%3\r\n"),
  };
  let mut out = format!(
    "*1\r\n{lib_head}{}{}{}{}{}*1\r\n{fn_head}{}{}{}{}{}*1\r\n+no-writes\r\n",
    bulk("library_name"),
    bulk("demo"),
    bulk("engine"),
    bulk("LUA"),
    bulk("functions"),
    bulk("name"),
    bulk("ro"),
    bulk("description"),
    "$-1\r\n",
    bulk("flags"),
  );
  if with_code {
    out.push_str(&format!("{}{}", bulk("library_code"), bulk(DEMO_SRC)));
  }
  out.into_bytes()
}

fn expected_single_name_reply(name: &str, func: &str) -> Vec<u8> {
  format!(
    "*1\r\n*6\r\n{}{}{}{}{}*1\r\n*6\r\n{}{}{}{}{}*0\r\n",
    bulk("library_name"),
    bulk(name),
    bulk("engine"),
    bulk("LUA"),
    bulk("functions"),
    bulk("name"),
    bulk(func),
    bulk("description"),
    "$-1\r\n",
    bulk("flags"),
  )
  .into_bytes()
}

async fn run<K: KvStore>(
  store: &K,
  sess: &mut Session,
  raw: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let used = sess
    .pipeline(store, &meter, raw, &mut out, &abort.token())
    .await?;
  if used != raw.len() {
    return Err("pipeline did not consume full command".into());
  }
  Ok(out.as_slice().to_vec())
}

async fn load_fixtures<K: KvStore>(store: &K, sess: &mut Session) -> TestResult {
  for (name, src) in [
    ("demo", DEMO_SRC),
    ("damo", DAMO_SRC),
    ("Demo", UPPER_SRC),
    ("d*mo", STAR_SRC),
    ("d?mo", QMARK_SRC),
    ("d[ae]mo", BRACKET_SRC),
  ] {
    let reply = run(store, sess, &resp_cmd(&["FUNCTION", "LOAD", src])).await?;
    assert_eq!(reply, bulk(name).into_bytes());
  }
  Ok(())
}

async fn list_names<K: KvStore>(
  store: &K,
  sess: &mut Session,
  pattern: &str,
) -> Result<Vec<String>, Box<dyn Error>> {
  let raw = run(
    store,
    sess,
    &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", pattern]),
  )
  .await?;
  let text = str::from_utf8(&raw)?;
  let mut found = Vec::new();
  for name in ["demo", "damo", "Demo", "d*mo", "d?mo", "d[ae]mo"] {
    let needle = format!("{}{}", bulk("library_name"), bulk(name));
    if text.contains(&needle) {
      found.push(name.to_owned());
    }
  }
  Ok(found)
}

#[test]
fn vk3_44_glob_classes_negation_ranges_escapes_and_case() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(44, 4401, RespVersion::Resp2);
    load_fixtures(&store, &mut sess).await?;

    // Character class matches `demo` and `damo` only.
    let mut class_hits = list_names(&store, &mut sess, "d[ae]mo").await?;
    class_hits.sort();
    assert_eq!(class_hits, vec!["damo", "demo"]);

    // Negated class excludes `demo` while matching the remaining 4-byte `d_mo` names.
    let mut neg_hits = list_names(&store, &mut sess, "d[^e]mo").await?;
    neg_hits.sort();
    assert_eq!(neg_hits, vec!["d*mo", "d?mo", "damo"]);

    // Range matching respects ASCII bounds and reversed intervals.
    let mut range_hits = list_names(&store, &mut sess, "d[a-e]mo").await?;
    range_hits.sort();
    assert_eq!(range_hits, vec!["damo", "demo"]);

    let mut rev_range_hits = list_names(&store, &mut sess, "d[e-a]mo").await?;
    rev_range_hits.sort();
    assert_eq!(rev_range_hits, vec!["damo", "demo"]);

    assert!(list_names(&store, &mut sess, "d[f-z]mo").await?.is_empty());

    // Escaped metacharacters match only literal library names.
    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", r"d\*mo"]),
      )
      .await?,
      expected_single_name_reply("d*mo", "star")
    );
    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", r"d\?mo"]),
      )
      .await?,
      expected_single_name_reply("d?mo", "qmark")
    );
    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", r"d\[ae\]mo"]),
      )
      .await?,
      expected_single_name_reply("d[ae]mo", "bracket")
    );

    // Byte glob matching stays case-sensitive.
    assert_eq!(
      list_names(&store, &mut sess, "D[ae]mo").await?,
      vec!["Demo"]
    );
    let mut lower_hits = list_names(&store, &mut sess, "[a-z]*").await?;
    lower_hits.sort();
    assert_eq!(lower_hits, vec!["d*mo", "d?mo", "d[ae]mo", "damo", "demo"]);

    // Empty pattern and unmatched patterns return an empty array.
    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", ""]),
      )
      .await?,
      b"*0\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", "missing"]),
      )
      .await?,
      b"*0\r\n"
    );

    TestResult::Ok(())
  })
}

#[test]
fn vk3_44_flags_simple_string_withcode_and_resp_versions() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    for version in [RespVersion::Resp2, RespVersion::Resp3] {
      let mut sess = session(44, 4402, version);
      let loaded = run(
        &store,
        &mut sess,
        &resp_cmd(&["FUNCTION", "LOAD", DEMO_SRC]),
      )
      .await;
      if matches!(version, RespVersion::Resp2) {
        assert_eq!(loaded?, bulk("demo").into_bytes());
      } else {
        assert_eq!(loaded?, b"-ERR Library already exists\r\n");
      }

      let without_code = run(
        &store,
        &mut sess,
        &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", "d[e]mo"]),
      )
      .await?;
      assert_eq!(without_code, expected_demo_reply(version, false));
      assert!(
        !without_code
          .windows(15)
          .any(|w| w == b"$9\r\nno-writes\r\n")
      );

      let with_code = run(
        &store,
        &mut sess,
        &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", "d[e]mo", "WITHCODE"]),
      )
      .await?;
      assert_eq!(with_code, expected_demo_reply(version, true));

      // Reversed legal option order returns the identical library reply with raw source bytes.
      let reversed = run(
        &store,
        &mut sess,
        &resp_cmd(&["FUNCTION", "LIST", "WITHCODE", "LIBRARYNAME", "d[e]mo"]),
      )
      .await?;
      assert_eq!(reversed, with_code);
    }
    TestResult::Ok(())
  })
}

#[test]
fn vk3_44_missing_arguments_and_invalid_combinations() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(44, 4403, RespVersion::Resp2);
    run(
      &store,
      &mut sess,
      &resp_cmd(&["FUNCTION", "LOAD", DEMO_SRC]),
    )
    .await?;

    for bad_cmd in [
      &["FUNCTION"][..],
      &["FUNCTION", "LIST", "LIBRARYNAME"][..],
      &["FUNCTION", "LIST", "UNKNOWN"][..],
      &["FUNCTION", "LIST", "WITHCODE", "extra"][..],
      &["FUNCTION", "LIST", "LIBRARYNAME", "demo", "extra"][..],
    ] {
      assert_eq!(
        run(&store, &mut sess, &resp_cmd(bad_cmd)).await?,
        b"-ERR syntax error\r\n",
        "{bad_cmd:?}"
      );
    }

    // `WITHCODE` immediately after `LIBRARYNAME` is parsed as the pattern string.
    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", "WITHCODE"]),
      )
      .await?,
      b"*0\r\n"
    );

    TestResult::Ok(())
  })
}
