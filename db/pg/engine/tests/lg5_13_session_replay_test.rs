//! Regression tests for LG5_13: unified session replay table, bridge refill,
//! and transactional named savepoint stack.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{error, rc::Rc, time::Instant};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{
  AnyDbConfig, DnsControlBridge, DnsControlFut, DnsControlSqlErr, DnsRecordRmReq, DnsRecordSetReq,
  DnsZoneRmReq, DnsZoneSetReq, EmbedSqlSession, PgModule, QueryOutcome, S3CredBridge, S3Result,
  S3ScopedKeyReq, S3SqlErr, TlsCertBridge, TlsCertFut, TlsCertSqlErr, TriggerBridge,
  TriggerEmitReq, TriggerFut, TriggerReplayReq, TriggerRuleSetReq, TriggerSqlErr,
  auth::try_auth_lookup, own_output,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_tenant::{CAP_TENANT_ADMIN, CapMask};
use anydb_spi_type::{PrincipalId, TenantId};
use hio::{MockRuntime, try_spawn_local};
use hio_exec::try_set_wall_clock_us;
use hio_sync::{AbortSource, Notify};

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "../src/engine/session_replay.rs"]
mod session_replay;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{TEST_MAIL_TABLE_LI, seed_mock_tenant_row};
use session_replay::{PendingTxn, SessionReplayMap, SessionTxnReplayMap};
use simple::{exec, try_exec};

type TestResult = Result<(), Box<dyn error::Error>>;

fn poll_once<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  fut.poll(&mut cx)
}

fn replay_plain(map: &SessionReplayMap<u32, u32>, key: u64, op: u32) -> Option<u32> {
  map.replay_or_stage_with(key, op, |val, _| val, |reply| *reply)
}

fn replay_txn(map: &SessionTxnReplayMap<u32, u32, u32>, key: u64, op: u32) -> Option<u32> {
  map.replay_or_stage(key, |reply| Some(*reply), || op)
}

#[test]
fn dual_session_nested_retry_cancel_and_final_release() {
  let plain = SessionReplayMap::<u32, u32>::default();
  let plain_clone = plain.clone();
  let txn = SessionTxnReplayMap::<u32, u32, u32>::default();
  let txn_clone = txn.clone();

  let key_a = 1_u64;
  let key_b = 2_u64;

  // Outer frames on both sessions.
  plain.begin_eval(key_a);
  plain.begin_eval(key_b);
  assert_eq!(replay_plain(&plain, key_a, 10), None);
  assert_eq!(plain.take_pending(key_a), Some(vec![10]));
  plain.push_replies(key_a, [100]);
  plain.reset_eval_cursor(key_a);
  assert_eq!(replay_plain(&plain, key_a, 10), Some(100));

  assert_eq!(replay_plain(&plain, key_b, 20), None);
  assert_eq!(plain.take_pending(key_b), Some(vec![20]));
  plain.push_replies(key_b, [200]);
  plain.reset_eval_cursor(key_b);
  assert_eq!(replay_plain(&plain, key_b, 20), Some(200));

  // Nested retry frames stay isolated across interleaved sessions.
  plain.begin_eval(key_a);
  plain.begin_eval(key_b);
  assert_eq!(replay_plain(&plain, key_a, 11), None);
  assert_eq!(plain.take_pending(key_a), Some(vec![11]));
  plain.push_replies(key_a, [101]);
  plain.rollback_eval_cursor(key_a);
  assert_eq!(replay_plain(&plain, key_a, 12), None);
  assert_eq!(plain.take_pending(key_a), Some(vec![12]));
  plain.push_replies(key_a, [102]);
  plain.reset_eval_cursor(key_a);
  assert_eq!(replay_plain(&plain, key_a, 12), Some(102));

  // Cancel session B while session A retains its outer and inner frames.
  plain.clear_session(key_b);
  assert!(!plain_clone.states.borrow().contains_key(&key_b));
  assert!(plain_clone.states.borrow().contains_key(&key_a));

  // Exit inner then outer frame for session A; map drains to empty.
  plain.finish_eval(key_a);
  assert!(plain_clone.states.borrow().contains_key(&key_a));
  plain.finish_eval(key_a);
  assert!(plain_clone.states.borrow().is_empty());

  // Mirror nested retry and cancellation on the transactional replay map.
  let guard_a = txn.bind_txn(key_a, 7);
  let guard_b = txn.bind_txn(key_b, 9);
  txn.begin_eval(key_a);
  txn.begin_eval(key_b);
  assert_eq!(replay_txn(&txn, key_a, 1), None);
  assert!(matches!(
    txn.take_pending_with_txn(key_a),
    PendingTxn::Ready(pending, 7) if pending == vec![1]
  ));
  txn.push_replies(key_a, [11]);
  txn.reset_eval_cursor(key_a);
  assert_eq!(replay_txn(&txn, key_a, 1), Some(11));

  txn.begin_eval(key_a);
  assert_eq!(replay_txn(&txn, key_a, 2), None);
  assert!(matches!(
    txn.take_pending_with_txn(key_a),
    PendingTxn::Ready(pending, 7) if pending == vec![2]
  ));
  txn.push_replies(key_a, [22]);
  txn.rollback_eval_cursor(key_a);
  assert_eq!(replay_txn(&txn, key_a, 3), None);
  assert!(matches!(
    txn.take_pending_with_txn(key_a),
    PendingTxn::Ready(pending, 7) if pending == vec![3]
  ));
  txn.push_replies(key_a, [33]);
  txn.reset_eval_cursor(key_a);
  assert_eq!(txn.cursor(key_a), 1);
  txn.advance_cursor(key_a, 1);
  assert_eq!(txn.cursor(key_a), 2);
  txn.reset_eval_cursor(key_a);
  assert_eq!(replay_txn(&txn, key_a, 3), Some(33));

  txn.clear_session(key_b);
  drop(guard_b);
  assert!(!txn_clone.states.borrow().contains_key(&key_b));

  txn.finish_eval(key_a);
  txn.finish_eval(key_a);
  assert!(txn_clone.states.borrow().contains_key(&key_a));
  drop(guard_a);
  assert!(txn_clone.states.borrow().is_empty());
}

#[test]
fn extra_state_keeps_session_until_default_or_clear() {
  let map = SessionReplayMap::<u32, u32, u32>::new();
  let key = 42_u64;

  map.set_extra(key, 5);
  map.begin_eval(key);
  let staged = map.replay_or_stage_with(key, 10, |op, extra| op + *extra, |reply| *reply);
  assert_eq!(staged, None);
  assert_eq!(map.take_pending(key), Some(vec![15]));
  map.push_replies(key, [150]);
  assert_eq!(map.cursor(key), 0);
  map.advance_cursor(key, 1);
  assert_eq!(map.cursor(key), 1);
  map.finish_eval(key);
  assert!(map.states.borrow().contains_key(&key));

  map.set_extra(key, 0);
  map.begin_eval(key);
  map.finish_eval(key);
  assert!(map.states.borrow().is_empty());
}

struct YieldOnce {
  yielded: Cell<bool>,
}

impl Future for YieldOnce {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
    if self.yielded.replace(true) {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  }
}

type BridgeLog = Rc<RefCell<Vec<u32>>>;

#[test]
fn bridge_refill_releases_borrow_before_await_and_preserves_order() {
  let map = SessionReplayMap::<u32, u32>::new();
  let bridge_slot: RefCell<Option<BridgeLog>> =
    RefCell::new(Some(Rc::new(RefCell::new(Vec::new()))));

  let key_a = 10_u64;
  let key_b = 20_u64;
  assert_eq!(map.take_pending(key_a), None);

  map.begin_eval(key_a);
  assert_eq!(replay_plain(&map, key_a, 10), None);
  let map_ref = &map;
  let slot_ref = &bridge_slot;
  let mut refill_fut = pin!(
    map_ref.refill_bridge(key_a, slot_ref, |op, bridge| async move {
      // Re-entrant borrows of both the state table and bridge slot must succeed across await.
      assert!(map_ref.states.try_borrow_mut().is_ok());
      assert!(slot_ref.try_borrow_mut().is_ok());
      map_ref.begin_eval(key_b);
      YieldOnce {
        yielded: Cell::new(false),
      }
      .await;
      if let Some(log) = bridge {
        log.borrow_mut().push(op);
      }
      op + 1
    })
  );
  assert_eq!(poll_once(refill_fut.as_mut()), Poll::Pending);
  assert_eq!(poll_once(refill_fut.as_mut()), Poll::Ready(()));

  // Replay order matches staged op order with zero deviation.
  map.reset_eval_cursor(key_a);
  assert_eq!(replay_plain(&map, key_a, 10), Some(11));

  assert_eq!(replay_plain(&map, key_a, 20), None);
  let mut second_fut = pin!(
    map.refill_bridge(key_a, &bridge_slot, |op, bridge| async move {
      if let Some(log) = bridge {
        log.borrow_mut().push(op);
      }
      op + 1
    })
  );
  assert_eq!(poll_once(second_fut.as_mut()), Poll::Ready(()));
  map.reset_eval_cursor(key_a);
  assert_eq!(replay_plain(&map, key_a, 10), Some(11));
  assert_eq!(replay_plain(&map, key_a, 20), Some(21));

  let logged = bridge_slot
    .borrow()
    .as_ref()
    .map(|log| log.borrow().clone())
    .unwrap_or_default();
  assert_eq!(logged, vec![10, 20]);

  map.finish_eval(key_b);
  map.finish_eval(key_a);
  assert!(map.states.borrow().is_empty());
}

#[test]
fn savepoint_duplicate_names_double_rollback_to_and_release() {
  let map = SessionTxnReplayMap::<u32, u32, u32>::new();
  let key = 77_u64;

  // Missing session and missing bound transaction paths.
  assert!(matches!(map.take_pending_with_txn(key), PendingTxn::Empty));
  map.begin_eval(key);
  assert_eq!(replay_txn(&map, key, 99), None);
  assert!(matches!(
    map.take_pending_with_txn(key),
    PendingTxn::MissingTxn
  ));
  assert!(matches!(map.take_pending_with_txn(key), PendingTxn::Empty));

  let guard = map.bind_txn(key, 1);
  // Baseline reply before any savepoint.
  map.push_replies(key, [1]);
  map.push_savepoint(key, "a");
  map.push_replies(key, [2]);
  map.push_savepoint(key, "a");
  map.push_replies(key, [3]);
  map.push_savepoint(key, "b");
  map.push_replies(key, [4]);

  // First rollback to "a" targets the second "a", dropping "b" and replies [3, 4].
  map.rollback_savepoint_to(key, "a");
  map.push_replies(key, [5]);
  // Second consecutive rollback to "a" must keep the second "a" open and drop [5].
  map.rollback_savepoint_to(key, "a");
  map.reset_eval_cursor(key);
  assert_eq!(replay_txn(&map, key, 10), Some(1));
  assert_eq!(replay_txn(&map, key, 20), Some(2));
  assert_eq!(replay_txn(&map, key, 30), None);
  assert!(matches!(
    map.take_pending_with_txn(key),
    PendingTxn::Ready(pending, 1) if pending == vec![30]
  ));

  // Push and fully roll back an inner "b" savepoint, then release both "a" layers.
  map.push_savepoint(key, "b");
  map.push_replies(key, [6]);
  map.rollback_savepoint(key, "b");
  map.release_savepoint(key, "a");
  map.release_savepoint(key, "a");

  map.finish_eval(key);
  drop(guard);
  assert!(map.states.borrow().is_empty());

  // Also verify clear_savepoints followed by frame exit and guard drop drains the table.
  let guard2 = map.bind_txn(key, 2);
  map.begin_eval(key);
  map.push_savepoint(key, "a");
  map.push_replies(key, [7]);
  map.clear_savepoints(key);
  map.finish_eval(key);
  drop(guard2);
  assert!(map.states.borrow().is_empty());
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

async fn assert_err_code(sess: &mut Sess, sql: &str, code: &str, abort_now: bool) {
  let abort = AbortSource::new();
  if abort_now {
    abort.abort();
  }
  let budget = sess.budget_at(Instant::now());
  let err = sess
    .execute_simple(sql, budget, &abort.token())
    .await
    .map(|v| {
      v.into_iter()
        .next()
        .map_or_else(QueryOutcome::default, own_output)
    })
    .expect_err("expected diagnostic error");
  assert_eq!(err.sqlstate, code, "{sql}");
}

type Sess = support::MockSession;
type RealFx = (
  Rc<support::MockEngine>,
  Sess,
  Sess,
  TenantId,
  TenantId,
  PrincipalId,
  PrincipalId,
);

async fn setup_real_engine(prefix: &str) -> Result<RealFx, Box<dyn error::Error>> {
  let base_ms: u64 = 1_750_000_000_000;
  let _ = try_set_wall_clock_us(base_ms * 1000);
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  let (oa, da, aa) = engine
    .seed(
      &format!("{prefix}_oa"),
      &format!("{prefix}_da"),
      "admin_a",
      TimeoutCeiling::default(),
    )
    .await?;
  let (ob, db, ab) = engine
    .seed(
      &format!("{prefix}_ob"),
      &format!("{prefix}_db"),
      "admin_b",
      TimeoutCeiling::default(),
    )
    .await?;
  seed_mock_tenant_row(&engine, &oa, base_ms).await?;
  seed_mock_tenant_row(&engine, &ob, base_ms).await?;
  let (ta, tb) = (
    TenantId::new(oa.tenant_id).ok_or("ta")?,
    TenantId::new(ob.tenant_id).ok_or("tb")?,
  );
  let (pa, pb) = (
    PrincipalId::new(aa.role_id.get()).ok_or("pa")?,
    PrincipalId::new(ab.role_id.get()).ok_or("pb")?,
  );
  let tp = engine.tenant_plane();
  tp.add_principal(
    ta,
    pa,
    "admin_a",
    CapMask::from_raw(CAP_TENANT_ADMIN),
    false,
  )?;
  tp.add_principal(
    tb,
    pb,
    "admin_b",
    CapMask::from_raw(CAP_TENANT_ADMIN),
    false,
  )?;
  let sa = EmbedSqlSession::new(Rc::clone(&engine), try_auth_lookup(oa, da, aa)?.identity);
  let sb = EmbedSqlSession::new(Rc::clone(&engine), try_auth_lookup(ob, db, ab)?.identity);
  Ok((engine, sa, sb, ta, tb, pa, pb))
}

type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

struct RecordingBridge {
  armed: Cell<bool>,
  entered: Notify,
  resume: Notify,
  log: RefCell<Vec<String>>,
  seq: Cell<u64>,
}

impl RecordingBridge {
  fn new() -> Rc<Self> {
    Rc::new(Self {
      armed: Cell::new(false),
      entered: Notify::new(),
      resume: Notify::new(),
      log: RefCell::new(Vec::new()),
      seq: Cell::new(0),
    })
  }

  fn reset(&self) {
    self.armed.set(false);
    self.log.borrow_mut().clear();
    self.seq.set(0);
  }

  async fn record<E>(
    &self,
    kind: &str,
    tid: TenantId,
    tag: &str,
    reject: bool,
    err: E,
  ) -> Result<String, E> {
    self
      .log
      .borrow_mut()
      .push(format!("{kind}:{}:{tag}", tid.get()));
    if self.armed.replace(false) {
      self.entered.notify_one();
      self.resume.notified().await;
    }
    let id = self.seq.get().saturating_add(1);
    self.seq.set(id);
    if reject {
      return Err(err);
    }
    Ok(format!(
      r#"{{"ok":true,"tenant_id":{},"seq":{id}}}"#,
      tid.get()
    ))
  }
}

fn unused_err<'a, T, E: 'static>(err: E) -> BoxFut<'a, Result<T, E>> {
  Box::pin(async move { Err(err) })
}

macro_rules! unused_fn {
  ($lt:lifetime, $m:ident($($a:ty),*) -> $r:ty, $e:expr) => {
    fn $m<$lt>(&$lt self, $(_: $a),*) -> $r {
      unused_err($e("0A000", "unused"))
    }
  };
}

impl S3CredBridge for RecordingBridge {
  fn create_key<'a>(
    &'a self,
    tid: TenantId,
    _: PrincipalId,
    _: u64,
    s: &'a str,
  ) -> BoxFut<'a, S3Result<String>> {
    Box::pin(self.record("s3", tid, s, s == "err", S3SqlErr::new("22023", "rejected")))
  }
  unused_fn!('a, create_scoped_key(TenantId, PrincipalId, S3ScopedKeyReq<'a>) -> BoxFut<'a, S3Result<String>>, S3SqlErr::new);
  unused_fn!('a, revoke_key(TenantId, PrincipalId, &'a str) -> BoxFut<'a, S3Result<String>>, S3SqlErr::new);
}

impl TlsCertBridge for RecordingBridge {
  fn upsert_cert<'a>(
    &'a self,
    tid: TenantId,
    _: PrincipalId,
    d: &'a str,
    _: &'a str,
    _: &'a str,
  ) -> TlsCertFut<'a> {
    Box::pin(self.record(
      "tls",
      tid,
      d,
      d == "err.example",
      TlsCertSqlErr::new("22023", "rejected"),
    ))
  }
}

impl TriggerBridge for RecordingBridge {
  fn emit_event<'a>(&'a self, r: TriggerEmitReq<'a>) -> TriggerFut<'a> {
    let rej = r.source_path.contains("reject");
    Box::pin(async move {
      self
        .record(
          "trigger",
          r.tenant_id,
          r.source_path,
          rej,
          TriggerSqlErr::new("22023", "rejected"),
        )
        .await
    })
  }
  unused_fn!('a, replay_error(TriggerReplayReq) -> TriggerFut<'a>, TriggerSqlErr::new);
  unused_fn!('a, set_rule(TenantId, PrincipalId, TriggerRuleSetReq<'a>) -> TriggerFut<'a>, TriggerSqlErr::new);
  unused_fn!('a, rm_rule(TenantId, PrincipalId, u64) -> TriggerFut<'a>, TriggerSqlErr::new);
}

impl DnsControlBridge for RecordingBridge {
  fn zone_set<'a>(
    &'a self,
    tid: TenantId,
    _: PrincipalId,
    r: DnsZoneSetReq<'a>,
  ) -> DnsControlFut<'a> {
    let rej = r.zone_name == "err.example";
    Box::pin(async move {
      self
        .record(
          "dns",
          tid,
          r.zone_name,
          rej,
          DnsControlSqlErr::new("22023", "rejected"),
        )
        .await
    })
  }
  unused_fn!('a, zone_rm(TenantId, PrincipalId, DnsZoneRmReq<'a>) -> DnsControlFut<'a>, DnsControlSqlErr::new);
  unused_fn!('a, record_set(TenantId, PrincipalId, DnsRecordSetReq<'a>) -> DnsControlFut<'a>, DnsControlSqlErr::new);
  unused_fn!('a, record_rm(TenantId, PrincipalId, DnsRecordRmReq) -> DnsControlFut<'a>, DnsControlSqlErr::new);
}

fn run_async<F: Future<Output = TestResult>>(fut: F) -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(fut))
}

fn col0(out: &QueryOutcome) -> Vec<String> {
  (0..out.row_li.len()).map(|i| cell(out, i, 0)).collect()
}

async fn run_txn_backend_case(
  (sa, sb): (&mut Sess, &mut Sess),
  name: impl Fn(&str) -> String,
  stmt: impl Fn(&str) -> String,
  (table, col, bad_stmt): (&str, &str, &str),
  expect_bad_state: Option<&str>,
) -> TestResult {
  let (a1, a2, b1, b2) = (name("a1"), name("a2"), name("b1"), name("b2"));
  let oa = exec(sa, &format!("SELECT {}, {}", stmt(&a1), stmt(&a2))).await?;
  let ob = exec(sb, &format!("SELECT {}, {}", stmt(&b1), stmt(&b2))).await?;
  assert_ne!(cell(&oa, 0, 0), cell(&oa, 0, 1));
  assert_ne!(cell(&ob, 0, 0), cell(&ob, 0, 1));
  let iso = format!(
    "SELECT {col} FROM {table} WHERE {col} IN ('{a1}','{a2}','{b1}','{b2}') ORDER BY {col}"
  );
  assert_eq!(col0(&exec(sb, &iso).await?), vec![b1, b2]);
  let bad = try_exec(sa, bad_stmt).await.expect_err("invalid");
  if let Some(code) = expect_bad_state {
    assert_eq!(bad.sqlstate, code);
  }
  let q = |t: &str| format!("SELECT {}", stmt(&name(t)));
  assert_err_code(sb, &q("cancel"), "57014", true).await;
  for s in [
    "BEGIN",
    "SAVEPOINT s",
    "T:base",
    "SAVEPOINT s",
    "T:drop1",
    "SAVEPOINT sp_inner",
    "T:drop2",
    "ROLLBACK TO SAVEPOINT s",
    "T:drop3",
    "ROLLBACK TO SAVEPOINT s",
    "T:keep",
    "RELEASE SAVEPOINT s",
    "RELEASE SAVEPOINT s",
    "COMMIT",
    "BEGIN",
    "T:rb",
    "ROLLBACK",
    "T:post",
  ] {
    let sql = s.strip_prefix("T:").map_or_else(|| s.to_owned(), q);
    exec(sa, &sql).await?;
  }
  let list = ["base", "drop1", "drop2", "drop3", "keep", "rb", "post"]
    .map(|t| format!("'{}'", name(t)))
    .join(",");
  let chk = format!("SELECT {col} FROM {table} WHERE {col} IN ({list}) ORDER BY {col}");
  assert_eq!(
    col0(&exec(sa, &chk).await?),
    vec![name("base"), name("keep"), name("post")]
  );
  Ok(())
}

fn check_seq(out: &QueryOutcome, tid: u64, s0: u64, s1: Option<u64>, kind: &str) {
  let c0 = cell(out, 0, 0);
  assert!(
    c0.contains(&format!("\"tenant_id\":{tid}")) && c0.contains(&format!("\"seq\":{s0}")),
    "{kind}"
  );
  if let Some(s) = s1 {
    assert!(cell(out, 0, 1).contains(&format!("\"seq\":{s}")), "{kind}");
  }
}

type BridgeCaseTag<'a> = (&'a str, &'a str, fn(&str) -> String);

async fn run_bridge_case(
  bridge: &RecordingBridge,
  (tid_a, tid_b): (TenantId, TenantId),
  mut sa: Sess,
  sb: &mut Sess,
  (kind, err_tag, log_tag): BridgeCaseTag<'_>,
  stmt: impl Fn(bool, &str) -> String,
) -> Result<Sess, Box<dyn error::Error>> {
  bridge.reset();
  bridge.armed.set(true);
  let sql_a = format!("SELECT {}, {}", stmt(true, "a1"), stmt(true, "a2"));
  let task_a = try_spawn_local(async move {
    let res = try_exec(&mut sa, &sql_a).await;
    (sa, res)
  })?;
  bridge.entered.notified().await;
  let (ta, tb) = (tid_a.get(), tid_b.get());
  let sql_b = format!("SELECT {}, {}", stmt(false, "b1"), stmt(false, "b2"));
  check_seq(&exec(sb, &sql_b).await?, tb, 1, Some(2), kind);
  bridge.resume.notify_one();
  let (mut sa, res_a) = task_a.await?;
  let out_a = res_a.map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
  check_seq(&out_a, ta, 3, Some(4), kind);
  let exp = [
    format!("{kind}:{ta}:{}", log_tag("a1")),
    format!("{kind}:{tb}:{}", log_tag("b1")),
    format!("{kind}:{tb}:{}", log_tag("b2")),
    format!("{kind}:{ta}:{}", log_tag("a2")),
  ];
  assert_eq!(*bridge.log.borrow(), exp, "{kind}");
  assert_err_code(
    &mut sa,
    &format!("SELECT {}", stmt(true, err_tag)),
    "22023",
    false,
  )
  .await;
  let ok_a = format!("SELECT {}", stmt(true, "ok"));
  check_seq(&exec(&mut sa, &ok_a).await?, ta, 6, None, kind);
  let ok_b = format!("SELECT {}", stmt(false, "after"));
  assert_err_code(sb, &ok_b, "57014", true).await;
  check_seq(&exec(sb, &ok_b).await?, tb, 7, None, kind);
  Ok(sa)
}

#[test]
fn real_bridge_backends_interleave_order_retry_and_cancel() -> TestResult {
  run_async(async {
    let (eng, mut sa, mut sb, ta, tb, pa, pb) = setup_real_engine("lg5_13_br").await?;
    let b = RecordingBridge::new();
    eng.set_s3_cred_bridge(Some(Rc::clone(&b) as Rc<dyn S3CredBridge>));
    eng.set_tls_cert_bridge(Some(Rc::clone(&b) as Rc<dyn TlsCertBridge>));
    eng.set_trigger_bridge(Some(Rc::clone(&b) as Rc<dyn TriggerBridge>));
    eng.set_dns_bridge(Some(Rc::clone(&b) as Rc<dyn DnsControlBridge>));
    let (pa, pb, t) = (pa.get(), pb.get(), (ta, tb));
    sa = run_bridge_case(&b, t, sa, &mut sb, ("s3", "err", |s| s.into()), |a, s| {
      format!(
        "anydb.s3_key_new({}::bigint, '{s}')::text",
        if a { pa } else { pb }
      )
    })
    .await?;
    sa = run_bridge_case(
      &b,
      t,
      sa,
      &mut sb,
      ("tls", "err", |s| format!("{s}.example")),
      |_, s| format!("anydb.tls_cert_set('{s}.example', 'c', 'k')::text"),
    )
    .await?;
    sa = run_bridge_case(
      &b,
      t,
      sa,
      &mut sb,
      ("trigger", "reject", |s| format!("sys/demo/{s}")),
      |_, s| format!(r#"anydb.trigger_emit('sys/demo/{s}#created', '{{"k":1}}'::jsonb)::text"#),
    )
    .await?;
    sa = run_bridge_case(
      &b,
      t,
      sa,
      &mut sb,
      ("dns", "err", |s| format!("{s}.example")),
      |_, s| format!("anydb.dns_zone_set('{s}.example')::text"),
    )
    .await?;
    // Verify `auth` backend dual-session order, isolation, retry and abort on the same engine.
    let oa = exec(
      &mut sa,
      "SELECT anydb.token_new('a1')::text, anydb.token_new('a2')::text",
    )
    .await?;
    let ob = exec(
      &mut sb,
      "SELECT anydb.token_new('b1')::text, anydb.token_new('b2')::text",
    )
    .await?;
    assert!(cell(&oa, 0, 0).contains("\"a1\"") && cell(&oa, 0, 1).contains("\"a2\""));
    assert!(cell(&ob, 0, 0).contains("\"b1\"") && cell(&ob, 0, 1).contains("\"b2\""));
    let la = cell(&exec(&mut sa, "SELECT anydb.token_ls()::text").await?, 0, 0);
    let lb = cell(&exec(&mut sb, "SELECT anydb.token_ls()::text").await?, 0, 0);
    assert!(la.contains("\"a1\"") && la.contains("\"a2\"") && !la.contains("\"b1\""));
    assert!(lb.contains("\"b1\"") && lb.contains("\"b2\"") && !lb.contains("\"a1\""));
    assert_err_code(
      &mut sa,
      "SELECT anydb.token_revoke(999999::bigint)::text",
      "42704",
      false,
    )
    .await;
    let a3 = exec(&mut sa, "SELECT anydb.token_new('a3')::text").await?;
    assert!(cell(&a3, 0, 0).contains("\"a3\""));
    assert_err_code(
      &mut sb,
      "SELECT anydb.token_new('cancel')::text",
      "57014",
      true,
    )
    .await;
    let lb2 = cell(&exec(&mut sb, "SELECT anydb.token_ls()::text").await?, 0, 0);
    assert!(!lb2.contains("\"cancel\""));
    Ok(())
  })
}

#[test]
fn real_mail_dual_session_and_duplicate_savepoint_double_rollback() -> TestResult {
  run_async(async {
    let (_, mut sa, mut sb, ..) = setup_real_engine("lg5_13_ml").await?;
    exec(&mut sa, "SELECT anydb.mail_enable()").await?;
    exec(&mut sb, "SELECT anydb.mail_enable()").await?;
    run_txn_backend_case(
      (&mut sa, &mut sb),
      |t| format!("lg5-13-{t}.example"),
      |d| format!("anydb.mail_domain_bind('{d}', 'recv_only', 'starter')::text"),
      (
        "anydb.mail_domain",
        "domain_norm",
        "SELECT anydb.mail_domain_bind('lg5_13_bad.example', 'recv_only', 'starter')::text",
      ),
      Some("22023"),
    )
    .await
  })
}

#[cfg(feature = "cron")]
#[test]
fn real_cron_dual_session_and_duplicate_savepoint_double_rollback() -> TestResult {
  run_async(async {
    let (_, mut sa, mut sb, ..) = setup_real_engine("lg5_13_cr").await?;
    run_txn_backend_case(
      (&mut sa, &mut sb),
      |t| format!("lg5_13_{t}"),
      |j| format!("cron.schedule('{j}', '*/5 * * * *', 'SELECT 1')"),
      (
        "cron.job",
        "jobname",
        "SELECT cron.schedule('lg5_13_bad', 'not-a-cron', 'SELECT 1')",
      ),
      None,
    )
    .await
  })
}
