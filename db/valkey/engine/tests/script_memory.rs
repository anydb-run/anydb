//! Bounded resident memory across repeated `EVAL` invocations.

use std::error::Error;
#[cfg(target_os = "linux")]
use std::fs;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, Meter, Session};
use anydb_valkey_lua::ScriptStore;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

/// Maximum resident memory growth tolerated across the measured repetitions.
#[cfg(target_os = "linux")]
const MAX_RSS_GROWTH: u64 = 16 * 1024 * 1024;

fn session() -> Session {
  Session {
    org: OrgId::new(71),
    resource: DatabaseId::new(7101),
    user: UserId::new(1),
    generation: 7101,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
  }
}

struct Rig<'a> {
  store: &'a MemKvStore,
  meter: &'a Meter,
  session: &'a mut Session,
  abort: AbortSource,
  out: LocalBufMut,
}

impl Rig<'_> {
  async fn expect_reply(&mut self, raw: &[u8], expected: &[u8]) -> TestResult {
    self.out.clear();
    let token = self.abort.token();
    let used = self
      .session
      .pipeline(self.store, self.meter, raw, &mut self.out, &token)
      .await?;
    if used != raw.len() {
      return Err("pipeline did not consume the full request".into());
    }
    if self.out.as_slice() != expected {
      return Err(format!("unexpected reply: {:?}", self.out.as_slice()).into());
    }
    TestResult::Ok(())
  }
}

#[cfg(target_os = "linux")]
fn rss_snapshot() -> Result<u64, Box<dyn Error>> {
  let text = fs::read_to_string("/proc/self/status")?;
  for line in text.lines() {
    let Some(rest) = line.strip_prefix("VmRSS:") else {
      continue;
    };
    let kb = rest
      .split_whitespace()
      .next()
      .ok_or("missing VmRSS value")?
      .parse::<u64>()?;
    return Ok(kb.saturating_mul(1024));
  }
  Err("VmRSS is not reported".into())
}

#[cfg(not(target_os = "linux"))]
fn rss_snapshot() -> Result<u64, Box<dyn Error>> {
  Ok(0)
}

#[cfg(target_os = "linux")]
fn assert_rss_growth(before: u64) -> TestResult {
  let after = rss_snapshot()?;
  let growth = after.saturating_sub(before);
  if growth > MAX_RSS_GROWTH {
    return Err(format!("resident memory grew by {growth} bytes").into());
  }
  TestResult::Ok(())
}

#[cfg(not(target_os = "linux"))]
fn assert_rss_growth(_before: u64) -> TestResult {
  TestResult::Ok(())
}

#[test]
fn repeated_read_only_eval_keeps_resident_memory_bounded() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut session = session();
    let (tx, _rx) = channel_pair(8);
    let meter = Meter::new(tx.sink());
    let mut rig = Rig {
      store: &store,
      meter: &meter,
      session: &mut session,
      abort: AbortSource::new(),
      out: LocalBufMut::new(),
    };
    rig.expect_reply(b"SET p:k0 v0\r\n", b"+OK\r\n").await?;
    let call = b"EVAL \"return redis.call('GET', KEYS[1])\" 1 p:k0\r\n";
    let cycle = b"EVAL \"rawset(_G, 'self', _G) return redis.call('GET', KEYS[1])\" 1 p:k0\r\n";
    let fail = b"EVAL \"error('boom')\" 0\r\n";
    let value = b"$2\r\nv0\r\n";
    let boom = format!("-ERR lua error value: Str({:?})\r\n", b"boom");
    for _ in 0..200 {
      rig.expect_reply(call, value).await?;
      rig.expect_reply(cycle, value).await?;
      rig.expect_reply(fail, boom.as_bytes()).await?;
    }
    let before = rss_snapshot()?;
    for _ in 0..5_000 {
      rig.expect_reply(call, value).await?;
    }
    for _ in 0..2_000 {
      rig.expect_reply(cycle, value).await?;
      rig.expect_reply(fail, boom.as_bytes()).await?;
    }
    assert_rss_growth(before)
  })
}
