//! FD1_13: two-instance publisher-to-subscriber truncate and cutoff linkage.

use core::{slice::from_ref, time::Duration};
use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, tso_physical_ms};
use anydb_pg_engine::engine::{SubscriptionSyncState, subscription_state_key};
use anydb_pg_repl::LsnTsoCodec;
use hio::{Either, select};
use hio_exec::sleep;

use super::{super::*, table_state_of};
use crate::support;

/// One captured truncate payload: `(rel_id_li, options, commit_lsn)`.
type TruncateCapture = (Vec<u32>, u8, u64);

/// Captured `pgoutput` truncate payloads and commit boundaries from one pump.
#[derive(Default)]
struct StreamCapture {
  truncate_li: Vec<TruncateCapture>,
  last_txn_raw_li: Vec<Vec<u8>>,
  last_commit_lsn: u64,
  last_end_lsn: u64,
}

/// Runs one SQL statement with an already expired budget to simulate timeout
/// before physical swap commit.
async fn run_sql_expired<
  B: KvStore + Clone + 'static,
  P: anydb_spi_tenant::TenantPlaneSpi + 'static,
>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<(), String> {
  let past = Instant::now().checked_sub(Duration::from_secs(1));
  let budget = TimeoutBudget::new(past, None, None);
  let abort = AbortSource::new().token();
  session
    .execute_simple(sql, budget, &abort)
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

/// Runs one SQL statement with an already aborted cancellation token.
async fn run_sql_aborted<
  B: KvStore + Clone + 'static,
  P: anydb_spi_tenant::TenantPlaneSpi + 'static,
>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<(), String> {
  let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
  let abort = AbortSource::new();
  abort.abort();
  session
    .execute_simple(sql, budget, &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

/// Two-instance replication fixture driving `PgReplStream` into `EmbedInboundSink`.
struct LinkFixture {
  source: Rc<MockEngine>,
  src_session: MockSession,
  src_org_id: u64,
  src_db_id: DatabaseId,
  tgt_session: MockSession,
  sink: MockSink,
  inbound: InboundState,
  slot_name: String,
  pub_name: String,
}

impl LinkFixture {
  async fn new(tag: &str, table: &str) -> Result<Self, Box<dyn error::Error>> {
    let source = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (src_org, src_db, src_role) = source
      .seed(
        &format!("src_{tag}"),
        &format!("src_db_{tag}"),
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let src_auth = try_auth_lookup(src_org.clone(), src_db.clone(), src_role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut src_session = EmbedSqlSession::new(Rc::clone(&source), src_auth);

    let target = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (tgt_org, tgt_db, tgt_role) = target
      .seed(
        &format!("tgt_{tag}"),
        &format!("tgt_db_{tag}"),
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let tgt_auth = try_auth_lookup(tgt_org.clone(), tgt_db.clone(), tgt_role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut tgt_session = EmbedSqlSession::new(Rc::clone(&target), tgt_auth.clone());

    let ddl = format!("CREATE TABLE {table} (id int8 PRIMARY KEY, v int8)");
    run_sql(&mut src_session, "CREATE ROLE bob LOGIN").await?;
    run_sql(&mut src_session, &ddl).await?;
    run_sql(&mut tgt_session, &ddl).await?;
    let pub_name = format!("pub_{tag}");
    run_sql(
      &mut src_session,
      &format!("CREATE PUBLICATION {pub_name} FOR ALL TABLES"),
    )
    .await?;

    let sync_key = subscription_state_key(OrgId::new(tgt_org.tenant_id), tgt_db.db_id, 9_001);
    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: target.backend.clone(),
        keyspace_id: target.probe().keyspace.id(),
      },
      Rc::clone(target.probe().dir),
      OrgId::new(tgt_org.tenant_id),
      tgt_db.db_id,
      Rc::clone(target.probe().auto_id),
    )
    .with_tier2(target.tier2.clone_repl_handle())
    .with_trigger_host(Rc::clone(&target), tgt_auth)
    .with_subscription_sync(sync_key, SubscriptionSyncState::default());
    sink.set_session_replication_role(true).await?;

    let slot_name = format!("slot_{tag}");
    let backend =
      source.repl_backend_with::<BackgroundCdcFeed>(src_org.tenant_id, src_db.db_id.get());
    let init_ts = backend.current_tso().await?;
    let mut slot = SlotState::try_new(&slot_name, "pgoutput", LsnTsoCodec::end_lsn(init_ts))?;
    let cfg = ReplConfig::try_new(OrgId::new(src_org.tenant_id), src_db.db_id, "src_db")
      .expect("ReplConfig::try_new must succeed");
    slot.acquire(cfg.owner_id, tso_physical_ms(init_ts), cfg.lease_ttl_ms)?;
    backend
      .put(
        &slot_key(src_org.tenant_id, src_db.db_id.get(), &slot_name),
        &slot.encode()?,
      )
      .await?;

    Ok(Self {
      source,
      src_session,
      src_org_id: src_org.tenant_id,
      src_db_id: src_db.db_id,
      tgt_session,
      sink,
      inbound: InboundState::with_applied_lsn(PgOutputVersion::V4, LsnTsoCodec::end_lsn(init_ts)),
      slot_name,
      pub_name,
    })
  }

  async fn current_src_tso(&self) -> Result<u64, Box<dyn error::Error>> {
    let backend = self
      .source
      .repl_backend_with::<BackgroundCdcFeed>(self.src_org_id, self.src_db_id.get());
    Ok(backend.current_tso().await?)
  }

  async fn open_stream(
    &self,
  ) -> Result<PgReplStream<impl ReplBackend + 'static>, Box<dyn error::Error>> {
    let cfg = ReplConfig::try_new(OrgId::new(self.src_org_id), self.src_db_id, "src_db")
      .expect("ReplConfig::try_new must succeed");
    let idle = Duration::from_millis((cfg.lease_ttl_ms / 3).max(1));
    let mut backend = self
      .source
      .repl_backend_with::<BackgroundCdcFeed>(self.src_org_id, self.src_db_id.get())
      .with_idle_poll(idle);
    backend
      .set_publication_name_li(from_ref(&self.pub_name))
      .await?;
    let key = slot_key(self.src_org_id, self.src_db_id.get(), &self.slot_name);
    let raw = backend.get(&key).await?.ok_or("missing replication slot")?;
    let mut slot = SlotState::decode(&raw)?;
    let now_ms = tso_physical_ms(backend.current_tso().await?);
    if slot.lease_owner == 0 {
      slot.acquire(cfg.owner_id, now_ms, cfg.lease_ttl_ms)?;
      let ok = backend
        .compare_and_put(&key, Some(&raw), &slot.encode()?)
        .await?;
      assert!(ok, "reopened slot lease acquire must succeed");
    }
    let setup = StreamSetup {
      version: PgOutputVersion::V4,
      origin: Origin::None,
      publication_oid_li: None,
      binary: false,
      streaming: StreamingMode::Off,
      two_phase: false,
      logical_message: false,
      start_lsn: 0,
    };
    Ok(PgReplStream::try_new(backend, cfg, slot, setup)?)
  }

  /// Pumps `pgoutput` frames until `min_commit_after_ts` has committed and the
  /// stream reaches a quiet idle window, confirming each commit back to the slot.
  async fn pump_after<B: ReplBackend + 'static>(
    &mut self,
    stream: &mut PgReplStream<B>,
    min_commit_after_ts: Option<u64>,
  ) -> Result<StreamCapture, Box<dyn error::Error>> {
    let abort = AbortSource::new().token();
    let mut out = StreamCapture::default();
    let mut current_txn_raw_li: Vec<Vec<u8>> = Vec::new();
    let mut current_commit_lsn = 0_u64;
    for _ in 0..128 {
      let satisfied = match min_commit_after_ts {
        Some(ts) => out.last_end_lsn > 0 && LsnTsoCodec::lsn_to_commit_ts(out.last_end_lsn)? > ts,
        None => true,
      };
      let wait = if satisfied {
        Duration::from_millis(250)
      } else {
        Duration::from_secs(2)
      };
      let polled = select(sleep(wait), stream.next_frame(&abort)).await;
      let Either::Right(res) = polled else {
        break;
      };
      let Some(frame) = res.map_err(|d| format!("{} ({})", d.message, d.sqlstate))? else {
        break;
      };
      let ack_lsn = match frame {
        ReplFrame::CopyBothStart => None,
        ReplFrame::CopyData(raw) => {
          let mut ack = None;
          if let ReplMsg::XLogData { data, .. } = ReplMsg::parse(raw)? {
            let owned = data.to_vec();
            let parsed = PgOutputMsg::parse(PgOutputVersion::V4, &owned)?;
            match &parsed {
              PgOutputMsg::Begin { final_lsn, .. } => {
                current_txn_raw_li.clear();
                current_commit_lsn = *final_lsn;
                current_txn_raw_li.push(owned.clone());
              }
              PgOutputMsg::Relation { .. } => {
                current_txn_raw_li.push(owned.clone());
              }
              PgOutputMsg::Truncate { rel_id_li, opt, .. } => {
                current_txn_raw_li.push(owned.clone());
                out
                  .truncate_li
                  .push((rel_id_li.clone(), *opt, current_commit_lsn));
              }
              PgOutputMsg::Commit {
                commit_lsn,
                end_lsn,
                ..
              } => {
                current_txn_raw_li.push(owned.clone());
                out.last_txn_raw_li = current_txn_raw_li.clone();
                out.last_commit_lsn = *commit_lsn;
                out.last_end_lsn = *end_lsn;
                ack = Some(*end_lsn);
              }
              _ => {}
            }
            self.inbound.apply(&owned, &mut self.sink).await?;
          }
          ack
        }
      };
      if let Some(end_lsn) = ack_lsn {
        let mut status = Vec::new();
        ReplMsg::StandbyStatusUpdate {
          write_lsn: end_lsn,
          flush_lsn: end_lsn,
          apply_lsn: end_lsn,
          reply_time: 0,
          reply_requested: false,
        }
        .encode(&mut status)?;
        stream
          .on_standby_status(&status, &abort)
          .await
          .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
      }
    }
    if let Some(ts) = min_commit_after_ts {
      assert!(
        out.last_end_lsn > 0 && LsnTsoCodec::lsn_to_commit_ts(out.last_end_lsn)? > ts,
        "stream did not advance past commit timestamp {ts}"
      );
    }
    Ok(out)
  }

  async fn rows(&mut self, table: &str) -> Result<Vec<(String, String)>, Box<dyn error::Error>> {
    let sql = format!("SELECT id, v FROM {table} ORDER BY id");
    let src_li = run_sql(&mut self.src_session, &sql).await?;
    let tgt_li = run_sql(&mut self.tgt_session, &sql).await?;
    let to_pairs = |rows: Vec<Vec<Option<Vec<u8>>>>| -> Vec<(String, String)> {
      rows
        .iter()
        .map(|row| (cell_txt(row, 0), cell_txt(row, 1)))
        .collect()
    };
    let src_pairs = to_pairs(src_li);
    let tgt_pairs = to_pairs(tgt_li);
    assert_eq!(
      tgt_pairs, src_pairs,
      "target rows must match source rows for {table}"
    );
    Ok(src_pairs)
  }
}

#[test]
fn fd1_13_aborted_truncate_and_owner_change_link_fixture() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut fx = LinkFixture::new("abort_owner", "t_fd1_13_link").await?;
    let mark_init = fx.current_src_tso().await?;
    run_sql(
      &mut fx.src_session,
      "INSERT INTO t_fd1_13_link (id, v) VALUES (1, 10), (2, 20)",
    )
    .await?;
    let mut stream = fx.open_stream().await?;
    let cap_init = fx.pump_after(&mut stream, Some(mark_init)).await?;
    assert!(cap_init.truncate_li.is_empty());
    assert_eq!(
      fx.rows("t_fd1_13_link").await?,
      vec![
        (String::from("1"), String::from("10")),
        (String::from("2"), String::from("20")),
      ]
    );

    let (oid_before, phys_before, ver_before) =
      table_state_of(&fx.source, fx.src_org_id, &fx.src_db_id, "t_fd1_13_link")?;
    let confirmed_before = stream.slot().confirmed_commit_ts;
    let sync_before = fx
      .sink
      .subscription_sync()
      .map_or(0, |state| state.applied_lsn);
    assert!(confirmed_before > 0);
    assert_eq!(sync_before, cap_init.last_end_lsn);

    // Pre-swap timeout and abort must leave both table identity and rows untouched.
    let _ = run_sql_expired(&mut fx.src_session, "TRUNCATE TABLE t_fd1_13_link")
      .await
      .expect_err("expired-budget TRUNCATE must abort before physical swap");
    let _ = run_sql_aborted(&mut fx.src_session, "TRUNCATE TABLE t_fd1_13_link")
      .await
      .expect_err("aborted TRUNCATE must abort before physical swap");
    assert_eq!(
      table_state_of(&fx.source, fx.src_org_id, &fx.src_db_id, "t_fd1_13_link")?,
      (oid_before, phys_before, ver_before),
      "aborted truncates must never alter physical table identity or version"
    );
    assert_eq!(
      fx.rows("t_fd1_13_link").await?,
      vec![
        (String::from("1"), String::from("10")),
        (String::from("2"), String::from("20")),
      ]
    );

    // Subsequent unrelated owner change must emit zero truncate frames.
    run_sql(
      &mut fx.src_session,
      "ALTER TABLE t_fd1_13_link OWNER TO bob",
    )
    .await?;
    let cap_owner = fx.pump_after(&mut stream, None).await?;
    assert!(
      cap_owner.truncate_li.is_empty(),
      "OWNER TO after aborted TRUNCATE must never emit a Truncate frame"
    );
    let mark_post = fx.current_src_tso().await?;
    run_sql(
      &mut fx.src_session,
      "INSERT INTO t_fd1_13_link (id, v) VALUES (3, 30)",
    )
    .await?;
    let cap_post = fx.pump_after(&mut stream, Some(mark_post)).await?;
    assert!(cap_post.truncate_li.is_empty());
    assert!(stream.slot().confirmed_commit_ts > confirmed_before);
    assert!(
      fx.sink
        .subscription_sync()
        .is_some_and(|state| state.applied_lsn > sync_before)
    );
    assert_eq!(
      fx.rows("t_fd1_13_link").await?,
      vec![
        (String::from("1"), String::from("10")),
        (String::from("2"), String::from("20")),
        (String::from("3"), String::from("30")),
      ]
    );
    stream
      .finish(&AbortSource::new().token())
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;

    // Negative control: owner change without prior aborted truncate behaves identically.
    let mut fx_neg = LinkFixture::new("neg_owner", "t_fd1_13_neg").await?;
    let mark_neg = fx_neg.current_src_tso().await?;
    run_sql(
      &mut fx_neg.src_session,
      "INSERT INTO t_fd1_13_neg (id, v) VALUES (1, 10)",
    )
    .await?;
    let mut neg_stream = fx_neg.open_stream().await?;
    let cap_neg_init = fx_neg.pump_after(&mut neg_stream, Some(mark_neg)).await?;
    assert!(cap_neg_init.truncate_li.is_empty());
    run_sql(
      &mut fx_neg.src_session,
      "ALTER TABLE t_fd1_13_neg OWNER TO bob",
    )
    .await?;
    let mark_neg_post = fx_neg.current_src_tso().await?;
    run_sql(
      &mut fx_neg.src_session,
      "INSERT INTO t_fd1_13_neg (id, v) VALUES (2, 20)",
    )
    .await?;
    let cap_neg_post = fx_neg
      .pump_after(&mut neg_stream, Some(mark_neg_post))
      .await?;
    assert!(cap_neg_post.truncate_li.is_empty());
    assert_eq!(
      fx_neg.rows("t_fd1_13_neg").await?,
      vec![
        (String::from("1"), String::from("10")),
        (String::from("2"), String::from("20")),
      ]
    );
    neg_stream
      .finish(&AbortSource::new().token())
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn fd1_13_reopen_duplicate_delivery_and_lag_past_four_versions_e2e() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut fx = LinkFixture::new("e2e", "t_fd1_13_e2e").await?;
    let mark_init = fx.current_src_tso().await?;
    run_sql(
      &mut fx.src_session,
      "INSERT INTO t_fd1_13_e2e (id, v) VALUES (1, 100), (2, 200)",
    )
    .await?;
    let mut stream = fx.open_stream().await?;
    let cap_init = fx.pump_after(&mut stream, Some(mark_init)).await?;
    assert!(cap_init.truncate_li.is_empty());
    assert_eq!(
      fx.rows("t_fd1_13_e2e").await?,
      vec![
        (String::from("1"), String::from("100")),
        (String::from("2"), String::from("200")),
      ]
    );

    // 1) Normal plain TRUNCATE must clear both sides and advance confirmed position.
    let mark_trunc = fx.current_src_tso().await?;
    run_sql(&mut fx.src_session, "TRUNCATE TABLE t_fd1_13_e2e").await?;
    let cap_trunc = fx.pump_after(&mut stream, Some(mark_trunc)).await?;
    let (oid, ..) = table_state_of(&fx.source, fx.src_org_id, &fx.src_db_id, "t_fd1_13_e2e")?;
    assert_eq!(cap_trunc.truncate_li.len(), 1);
    assert_eq!(cap_trunc.truncate_li[0].0, vec![oid]);
    assert_eq!(cap_trunc.truncate_li[0].1, 0, "plain TRUNCATE flags must be 0");
    assert!(fx.rows("t_fd1_13_e2e").await?.is_empty());

    // 2) Duplicate delivery of the exact TRUNCATE frames stays idempotent.
    for raw in &cap_trunc.last_txn_raw_li {
      fx.inbound.apply(raw, &mut fx.sink).await?;
    }
    assert!(fx.rows("t_fd1_13_e2e").await?.is_empty());
    assert_eq!(
      fx.sink
        .subscription_sync()
        .map(|state| state.applied_lsn),
      Some(cap_trunc.last_end_lsn)
    );

    let mark_mid = fx.current_src_tso().await?;
    run_sql(
      &mut fx.src_session,
      "INSERT INTO t_fd1_13_e2e (id, v) VALUES (3, 300)",
    )
    .await?;
    let cap_mid = fx.pump_after(&mut stream, Some(mark_mid)).await?;
    assert!(cap_mid.truncate_li.is_empty());
    assert_eq!(
      fx.rows("t_fd1_13_e2e").await?,
      vec![(String::from("3"), String::from("300"))]
    );

    // 3) Close publisher, fail a pre-swap TRUNCATE, and advance >4 catalog versions while lagging.
    stream
      .finish(&AbortSource::new().token())
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    drop(stream);

    let _ = run_sql_expired(&mut fx.src_session, "TRUNCATE TABLE t_fd1_13_e2e")
      .await
      .expect_err("expired-budget TRUNCATE must abort cleanly");
    run_sql(
      &mut fx.src_session,
      "INSERT INTO t_fd1_13_e2e (id, v) VALUES (4, 400)",
    )
    .await?;
    run_sql(&mut fx.src_session, "TRUNCATE TABLE t_fd1_13_e2e").await?;
    run_sql(
      &mut fx.src_session,
      "INSERT INTO t_fd1_13_e2e (id, v) VALUES (5, 500)",
    )
    .await?;
    run_sql(&mut fx.src_session, "TRUNCATE TABLE t_fd1_13_e2e").await?;
    run_sql(&mut fx.src_session, "ALTER TABLE t_fd1_13_e2e OWNER TO bob").await?;
    run_sql(&mut fx.src_session, "TRUNCATE TABLE t_fd1_13_e2e").await?;
    run_sql(
      &mut fx.src_session,
      "INSERT INTO t_fd1_13_e2e (id, v) VALUES (6, 600)",
    )
    .await?;
    run_sql(&mut fx.src_session, "TRUNCATE TABLE t_fd1_13_e2e").await?;
    run_sql(
      &mut fx.src_session,
      "INSERT INTO t_fd1_13_e2e (id, v) VALUES (7, 700)",
    )
    .await?;
    run_sql(&mut fx.src_session, "TRUNCATE TABLE t_fd1_13_e2e").await?;
    let mark_final = fx.current_src_tso().await?;
    run_sql(
      &mut fx.src_session,
      "INSERT INTO t_fd1_13_e2e (id, v) VALUES (8, 800)",
    )
    .await?;

    let mut reopened = fx.open_stream().await?;
    let cap_lag = fx.pump_after(&mut reopened, Some(mark_final)).await?;
    assert_eq!(
      cap_lag.truncate_li.len(),
      5,
      "reopened lagging stream must replay all 5 committed truncates without replaying old ones or OWNER TO"
    );
    for (idx, (rel_id_li, opt, commit_lsn)) in cap_lag.truncate_li.iter().enumerate() {
      assert_eq!(rel_id_li.as_slice(), &[oid]);
      assert_eq!(*opt, 0, "truncate #{idx} flags must remain 0");
      if idx > 0 {
        assert!(
          *commit_lsn >= cap_lag.truncate_li[idx - 1].2,
          "replayed truncates must stay in commit order"
        );
      }
    }
    assert_eq!(
      fx.rows("t_fd1_13_e2e").await?,
      vec![(String::from("8"), String::from("800"))]
    );
    reopened
      .finish(&AbortSource::new().token())
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
