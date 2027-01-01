//! Regression tests for `GV2_34`: bounded paged usage folding (`<= 256` rows/txn without full
//! colocated domain scan), single-snapshot subtree usage queries, and zero extra KV transactions
//! on hot-path mail usage settlement.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  hint::spin_loop,
  mem,
  net::Ipv4Addr,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{net::SocketAddr, rc::Rc};

use anydb_mail_core::{
  ACTION_FORWARD, CreateAccountReq, DkimKeyring, MailPlane, QUOTA_MEMBER_DOMAIN, ROUTE_EXACT,
  RouteRuleReq, UpsertQuotaGroupReq,
};
use anydb_mail_route::{AttemptOutcome, MailOutboxScheduler, SchedulerCfg};
use anydb_mail_server::{
  Error, InboundTxReq, MAIL_USAGE_HOUR_MS, MailServer, MailServerConfig, MailUsageBatch,
  MailUsageDelta, MailUsagePoint, MailUsageSink, OutboxAttemptCompleteReq, RouteOutcome,
  SubmitTxReq, flush_mail_usage_batch, fold_delta_into_batch, fold_mail_usage_to_rollup,
  query_mail_usage_scoped, query_mail_usage_subtree, resolve_quota_group_id,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus,
  ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{DecodedKey, RowBuilder, RowKeyAad, decode_kv_key, ordkey, row_key};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{ColId, Datum, DeadlineMs, Epoch, HlcTs, KeyspaceId, TableId, TenantId};

mod support;
use support::TestNoopEmitter;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

#[derive(Default, Clone, Copy, Debug)]
struct KvStats {
  begin_cnt: usize,
  get_versioned_cnt: usize,
  txn_batch_get_cnt: usize,
  kv_scan_rows: usize,
  max_scan_rows_per_txn: usize,
  non_delta_txn_rows: usize,
}

#[derive(Clone)]
struct CountingKv<B> {
  inner: B,
  stats: Rc<RefCell<KvStats>>,
}

impl<B> CountingKv<B> {
  fn new(inner: B) -> Self {
    Self {
      inner,
      stats: Rc::new(RefCell::new(KvStats::default())),
    }
  }

  fn take_stats(&self) -> KvStats {
    let cur = *self.stats.borrow();
    *self.stats.borrow_mut() = KvStats::default();
    cur
  }
}

struct CountingTxn<T> {
  inner: T,
  stats: Rc<RefCell<KvStats>>,
  rows_this_txn: Cell<usize>,
}

impl<T: KvTxn> KvTxn for CountingTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.stats.borrow_mut().txn_batch_get_cnt += 1;
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let before = out.len();
    let status = self.inner.scan_into(range, out, deadline).await?;
    let mut added = 0usize;
    let mut non_delta = 0usize;
    for (k, _) in out.iter().skip(before) {
      added += 1;
      if matches!(
        decode_kv_key(k),
        Ok(Some(DecodedKey::Row { table, .. })) if table != sys_table_id::USAGE_DELTA
      ) {
        non_delta += 1;
      }
    }
    let next_total = self.rows_this_txn.get() + added;
    self.rows_this_txn.set(next_total);
    let mut stats = self.stats.borrow_mut();
    stats.max_scan_rows_per_txn = stats.max_scan_rows_per_txn.max(next_total);
    stats.non_delta_txn_rows += non_delta;
    Ok(status)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl<B: KvStore> KvStore for CountingKv<B> {
  type Txn = CountingTxn<B::Txn>;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.stats.borrow_mut().get_versioned_cnt += 1;
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let before = out.len();
    let status = self.inner.scan_into(range, read_ts, out, deadline).await?;
    let mut stats = self.stats.borrow_mut();
    stats.kv_scan_rows += out.len().saturating_sub(before);
    Ok(status)
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.stats.borrow_mut().begin_cnt += 1;
    let inner = self.inner.begin(deadline).await?;
    Ok(CountingTxn {
      inner,
      stats: Rc::clone(&self.stats),
      rows_this_txn: Cell::new(0),
    })
  }
}

#[derive(Clone, Default)]
struct RecordingSink {
  deltas: Rc<RefCell<Vec<MailUsageDelta>>>,
}

impl RecordingSink {
  fn take(&self) -> Vec<MailUsageDelta> {
    mem::take(&mut *self.deltas.borrow_mut())
  }
}

impl MailUsageSink for RecordingSink {
  fn record(&self, delta: MailUsageDelta) {
    self.deltas.borrow_mut().push(delta);
  }
}

async fn seed_filler_rows(kv: &CountingKv<MemKvStore>, tenant_id: TenantId, count: u64) {
  let shard = tenant_id.get().to_be_bytes();
  let filler_table = TableId::new(901);
  let mut txn = kv.begin(None).await.expect("begin filler");
  let mut fences = Vec::new();
  for i in 0..count {
    let key = row_key(true, &shard, filler_table, &ordkey::encode_u64_arr(i))
      .expect("filler key")
      .into_vec();
    let fence = kv.shard_fence(&key).expect("fence");
    if !fences.iter().any(|f: &ShardFence| f.shard == fence.shard) {
      fences.push(fence);
    }
    let mut val = Vec::new();
    let mut b = RowBuilder::new(&mut val);
    b.start_row(1);
    b.push_col(ColId::new(1), Datum::Uint8(i)).expect("col");
    txn.put_cond(key, val, WriteCond::IfAbsent).expect("put");
  }
  txn.commit(&fences, None).await.expect("commit filler");
}

async fn link_child_tenant(kv: &CountingKv<MemKvStore>, parent: TenantId, child: TenantId) {
  let shard = parent.get().to_be_bytes();
  let key = row_key(
    true,
    &shard,
    sys_table_id::TENANT_CHILD,
    &ordkey::encode_u64_arr(child.get()),
  )
  .expect("child key")
  .into_vec();
  let fence = kv.shard_fence(&key).expect("fence");
  let mut val = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &key);
  let mut b = RowBuilder::new_with_aad(&mut val, aad);
  b.start_row(3);
  b.push_col(ColId::new(1), Datum::Uint8(parent.get()))
    .expect("p");
  b.push_col(ColId::new(2), Datum::Text("child")).expect("n");
  b.push_col(ColId::new(3), Datum::Uint8(child.get()))
    .expect("c");
  let mut txn = kv.begin(None).await.expect("begin link");
  txn.put_cond(key, val, WriteCond::IfAbsent).expect("put");
  txn.commit(&[fence], None).await.expect("commit link");
}

#[test]
fn fold_probes_shards_and_bounds_pages_to_256_rows_per_txn() {
  block_on(Box::pin(async {
    let kv = CountingKv::new(MemKvStore::new());
    let t2 = TenantId::new(2).expect("t2");
    let t3 = TenantId::new(3).expect("t3");

    // Seed non-USAGE_DELTA filler rows in both tenant shards so any full shard scan is caught.
    seed_filler_rows(&kv, t2, 400).await;
    seed_filler_rows(&kv, t3, 400).await;

    // 280 hours * 2 subjects (tenant + domain) = 560 delta rows in shard 2;
    // 150 hours * 2 subjects (tenant + domain) = 300 delta rows in shard 3 (> 256 per shard).
    let mut batch = MailUsageBatch::default();
    for hr in 1..=280u64 {
      fold_delta_into_batch(
        &mut batch,
        &MailUsageDelta {
          tenant_id: t2,
          domain_id: 11,
          quota_group_id: 0,
          point: MailUsagePoint::InboundAccept,
          msg_cnt: 1,
          in_byte: 100,
          out_byte: 0,
          now_ms: hr * MAIL_USAGE_HOUR_MS + 5,
        },
      );
    }
    for hr in 1..=150u64 {
      fold_delta_into_batch(
        &mut batch,
        &MailUsageDelta {
          tenant_id: t3,
          domain_id: 12,
          quota_group_id: 0,
          point: MailUsagePoint::OutboundSuccess,
          msg_cnt: 1,
          in_byte: 0,
          out_byte: 200,
          now_ms: hr * MAIL_USAGE_HOUR_MS + 5,
        },
      );
    }
    let _ = kv.take_stats();
    flush_mail_usage_batch(&kv, &batch).await.expect("flush");
    let flush_stats = kv.take_stats();
    assert_eq!(flush_stats.get_versioned_cnt, 0);
    assert!(flush_stats.txn_batch_get_cnt > 0);

    let folded = fold_mail_usage_to_rollup(&kv, 1_000).await.expect("fold");
    let fold_stats = kv.take_stats();
    assert_eq!(folded, 860);
    assert_eq!(fold_stats.get_versioned_cnt, 0);
    assert_eq!(fold_stats.non_delta_txn_rows, 0);
    assert!(fold_stats.max_scan_rows_per_txn > 0);
    assert!(fold_stats.max_scan_rows_per_txn <= 256);
    // Two active shards contribute one discovery scan row and one
    // `mail_delta_visible` probe row each.
    assert!(fold_stats.kv_scan_rows <= 4);

    let rep2 = query_mail_usage_subtree(&kv, t2).await.expect("query t2");
    let q_stats = kv.take_stats();
    assert_eq!(q_stats.begin_cnt, 1);
    assert_eq!(rep2.total.req_cnt, 280);
    assert_eq!(rep2.total.in_byte, 28_000);
    assert_eq!(rep2.total.delta_req_cnt, 0);
    assert_eq!(rep2.total.rollup_req_cnt, 280);
    assert_eq!(rep2.by_domain.len(), 1);
    assert_eq!(rep2.by_domain[0].2.req_cnt, 280);
  }));
}

#[test]
fn query_mail_usage_scoped_uses_single_snapshot_txn() {
  block_on(Box::pin(async {
    let kv = CountingKv::new(MemKvStore::new());
    let t2 = TenantId::new(2).expect("t2");
    let t3 = TenantId::new(3).expect("t3");
    let t4 = TenantId::new(4).expect("t4");
    link_child_tenant(&kv, t2, t3).await;

    let mut batch = MailUsageBatch::default();
    fold_delta_into_batch(
      &mut batch,
      &MailUsageDelta {
        tenant_id: t3,
        domain_id: 21,
        quota_group_id: 0,
        point: MailUsagePoint::InboundAccept,
        msg_cnt: 3,
        in_byte: 300,
        out_byte: 0,
        now_ms: MAIL_USAGE_HOUR_MS * 10 + 1,
      },
    );
    fold_delta_into_batch(
      &mut batch,
      &MailUsageDelta {
        tenant_id: t4,
        domain_id: 22,
        quota_group_id: 0,
        point: MailUsagePoint::InboundAccept,
        msg_cnt: 5,
        in_byte: 500,
        out_byte: 0,
        now_ms: MAIL_USAGE_HOUR_MS * 10 + 1,
      },
    );
    flush_mail_usage_batch(&kv, &batch).await.expect("flush");
    let _ = kv.take_stats();

    let rep = query_mail_usage_scoped(&kv, t2, t3)
      .await
      .expect("scoped child");
    assert_eq!(kv.take_stats().begin_cnt, 1);
    assert_eq!(rep.total.req_cnt, 3);
    assert_eq!(rep.total.in_byte, 300);

    let err = query_mail_usage_scoped(&kv, t2, t4)
      .await
      .expect_err("sibling forbidden");
    assert!(matches!(err, Error::PermissionDenied));
    assert_eq!(kv.take_stats().begin_cnt, 1);
  }));
}

#[test]
fn hotpath_settlement_resolves_once_and_caches_with_zero_extra_kv_txns() {
  block_on(Box::pin(async {
    let kv = CountingKv::new(MemKvStore::new());
    let plane = MailPlane::new(kv.clone(), MemObjStore::new())
      .expect("plane")
      .with_dkim_keyring(DkimKeyring::with_key(1, [0x2a_u8; 32]));
    let tid = TenantId::new(2).expect("t2");
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = plane
      .create_domain(tid, "example.com", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(tid, dom.domain_id, 2)
      .await
      .expect("verify");
    plane
      .dkim_rotate_immediate(tid, dom.domain_id, 2)
      .await
      .expect("dkim");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "user",
        password: b"secret-pass",
        principal_id: Some(7),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("account");
    let grp = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id: tid,
        group_id: None,
        group_name: "g1",
        daily_send_limit: 0,
        daily_send_byte_limit: 0,
        daily_forward_limit: 0,
        burst_per_min: 0,
        reset_tz_offset_min: 0,
        enabled: true,
        now_ms: 4,
      })
      .await
      .expect("group");
    plane
      .assign_quota_group(tid, QUOTA_MEMBER_DOMAIN, dom.domain_id, grp.group_id, 5)
      .await
      .expect("bind");

    let _ = kv.take_stats();
    let resolved = resolve_quota_group_id(&plane, tid, dom.domain_id, Some(acct.account_id))
      .await
      .expect("resolve quota group");
    assert_eq!(resolved, grp.group_id);
    assert_eq!(kv.take_stats().begin_cnt, 1);

    let sink = RecordingSink::default();
    let server =
      MailServer::try_with_parts(plane.clone(), MailServerConfig::default(), TestNoopEmitter)
        .expect("server")
        .with_usage_sink(sink.clone())
        .with_bucket_resource_id(9);
    let peer = SocketAddr::from((Ipv4Addr::LOCALHOST, 2525));

    // Warmed route_recipient(PermFail): cold miss uses 1 resolution txn, warm repeat uses 0.
    let _ = kv.take_stats();
    let out1 = server
      .route_recipient("missing1@example.com", 100)
      .await
      .expect("route 1");
    assert!(matches!(out1, RouteOutcome::PermFail { .. }));
    let cold_perm_begins = kv.take_stats().begin_cnt;

    let out2 = server
      .route_recipient("missing2@example.com", 101)
      .await
      .expect("route 2");
    assert!(matches!(out2, RouteOutcome::PermFail { .. }));
    let warm_perm_begins = kv.take_stats().begin_cnt;
    assert_eq!(cold_perm_begins, warm_perm_begins + 1);

    // Warmed inbound deliver after route_recipient: inbound accept carries quota_group_id.
    let route_ctx = match server
      .route_recipient("user@example.com", 102)
      .await
      .expect("route user")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("unexpected route: {other:?}"),
    };
    let mut in_tx = server.begin_inbound_tx(InboundTxReq {
      peer,
      helo: "mx.remote.example",
      sender: "s@remote.example",
      rcpt_li: vec![("user@example.com".to_owned(), route_ctx)],
      tls_used: true,
    });
    let raw_in = b"From: s@remote.example\r\nTo: user@example.com\r\nSubject: in\r\nMessage-ID: <in1@remote.example>\r\n\r\nhi";
    server.append_chunk(&mut in_tx, raw_in).expect("append in");
    let _ = sink.take();
    server.commit_tx(in_tx).await.expect("commit in");
    let in_deltas = sink.take();
    assert_eq!(in_deltas.len(), 1);
    assert_eq!(in_deltas[0].point, MailUsagePoint::InboundAccept);
    assert_eq!(in_deltas[0].quota_group_id, grp.group_id);

    // Check send gate warms (tid, dom_id, Some(acct_id)); outbox completion uses 0 usage txns.
    let principal = server
      .authenticate("mail.example.com", "user@example.com", b"secret-pass")
      .await
      .expect("auth")
      .expect("principal");
    server.check_send_gate(&principal).await.expect("gate");
    let raw_out = b"From: user@example.com\r\nTo: dest@ext.example\r\nSubject: out\r\nMessage-ID: <out1@example.com>\r\n\r\nbye";
    let mut sub_tx = server.begin_submit_tx(SubmitTxReq {
      peer,
      helo: "client.example",
      sender: "user@example.com",
      rcpt_li: vec!["dest@ext.example".to_owned()],
      principal: principal.clone(),
      tls_used: true,
    });
    server
      .append_chunk(&mut sub_tx, raw_out)
      .expect("append out");
    let ob_id: u64 = server
      .commit_tx_at(sub_tx, 150)
      .await
      .expect("commit submit")
      .parse()
      .expect("ob id");

    let mut sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: (ob_id % 64) as u16,
      host_id: 1,
      lease_ms: 30_000,
      max_retry: 2,
      base_backoff_ms: 100,
      max_backoff_ms: 1_000,
    });
    let tick = server
      .tick_outbox_and_bounce(&mut sched, tid, 160)
      .await
      .expect("tick");
    let leased = tick
      .claimed
      .iter()
      .find(|c| c.record.outbox_id == ob_id)
      .expect("claimed");

    let _ = sink.take();
    let _ = kv.take_stats();
    let done = server
      .complete_outbox_attempt(
        &mut sched,
        &OutboxAttemptCompleteReq {
          tenant_id: tid,
          leased,
          outcome: AttemptOutcome::Delivered,
          smtp_code: Some(250),
          enhanced_code: None,
          diagnostic: "ok",
          err_code: 0,
          mx_host: Some("mx.ext.example"),
          src_ip: None,
          orig_headers: None,
          now_ms: 170,
        },
      )
      .await
      .expect("complete");
    let warm_complete_stats = kv.take_stats();
    assert_eq!(done.outbox.state, anydb_mail_core::OUTBOX_DELIVERED);
    // Warmed by check_send_gate: only get_outbox + scheduler CAS completion run (0 usage txns).
    assert_eq!(warm_complete_stats.begin_cnt, 2);
    let out_deltas = sink.take();
    assert_eq!(out_deltas.len(), 1);
    assert_eq!(out_deltas[0].point, MailUsagePoint::OutboundSuccess);
    assert_eq!(out_deltas[0].quota_group_id, grp.group_id);

    // Cold MailServer without check_send_gate: single-txn fallback (1 extra txn) + cached reuse (0).
    let cold_sink = RecordingSink::default();
    let cold_srv = MailServer::try_with_parts(plane, MailServerConfig::default(), TestNoopEmitter)
      .expect("cold server")
      .with_usage_sink(cold_sink.clone())
      .with_bucket_resource_id(9);
    for (idx, expected_begins) in [3usize, 2usize].into_iter().enumerate() {
      let mut sub = cold_srv.begin_submit_tx(SubmitTxReq {
        peer,
        helo: "client.example",
        sender: "user@example.com",
        rcpt_li: vec!["dest@ext.example".to_owned()],
        principal: principal.clone(),
        tls_used: true,
      });
      cold_srv
        .append_chunk(&mut sub, raw_out)
        .expect("append cold");
      let t_ms = 200 + (idx as u64) * 10;
      let cid: u64 = cold_srv
        .commit_tx_at(sub, t_ms)
        .await
        .expect("commit cold")
        .parse()
        .expect("cid");
      let mut c_sched = MailOutboxScheduler::new(SchedulerCfg {
        shard_bucket: (cid % 64) as u16,
        host_id: 1,
        lease_ms: 30_000,
        max_retry: 2,
        base_backoff_ms: 100,
        max_backoff_ms: 1_000,
      });
      let t_res = cold_srv
        .tick_outbox_and_bounce(&mut c_sched, tid, t_ms + 1)
        .await
        .expect("tick cold");
      let c_leased = t_res
        .claimed
        .iter()
        .find(|c| c.record.outbox_id == cid)
        .expect("c_claimed");
      let _ = cold_sink.take();
      let _ = kv.take_stats();
      let _ = cold_srv
        .complete_outbox_attempt(
          &mut c_sched,
          &OutboxAttemptCompleteReq {
            tenant_id: tid,
            leased: c_leased,
            outcome: AttemptOutcome::Delivered,
            smtp_code: Some(250),
            enhanced_code: None,
            diagnostic: "ok",
            err_code: 0,
            mx_host: Some("mx.ext.example"),
            src_ip: None,
            orig_headers: None,
            now_ms: t_ms + 5,
          },
        )
        .await
        .expect("complete cold");
      assert_eq!(kv.take_stats().begin_cnt, expected_begins);
      let ds = cold_sink.take();
      assert_eq!(ds.len(), 1);
      assert_eq!(ds[0].quota_group_id, grp.group_id);
    }

    // Warmed forward route resolves quota_group_id from cache and passes it into the
    // settlement point with zero duplicate KV lookup transactions.
    cold_srv
      .plane()
      .allow_forward_dest(tid, "fwd@outside.example", false, 300)
      .await
      .expect("allow fwd");
    cold_srv
      .plane()
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "fwd",
        action: ACTION_FORWARD,
        action_target: "fwd@outside.example",
        stop_on_match: true,
      })
      .await
      .expect("fwd rule");
    let fwd_route = match cold_srv
      .route_recipient("fwd@example.com", 301)
      .await
      .expect("route fwd")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("unexpected fwd route: {other:?}"),
    };
    let mut fwd_tx = cold_srv.begin_inbound_tx(InboundTxReq {
      peer,
      helo: "mx.remote.example",
      sender: "s@remote.example",
      rcpt_li: vec![("fwd@example.com".to_owned(), fwd_route)],
      tls_used: true,
    });
    let raw_fwd = b"From: s@remote.example\r\nTo: fwd@example.com\r\nSubject: fwd\r\nMessage-ID: <fwd1@remote.example>\r\n\r\nfwd";
    cold_srv
      .append_chunk(&mut fwd_tx, raw_fwd)
      .expect("append fwd");
    let _ = cold_sink.take();
    cold_srv.commit_tx(fwd_tx).await.expect("commit fwd");
    let fwd_deltas = cold_sink.take();
    assert_eq!(fwd_deltas.len(), 1);
    assert_eq!(fwd_deltas[0].point, MailUsagePoint::ForwardSuccess);
    assert_eq!(fwd_deltas[0].quota_group_id, grp.group_id);
  }));
}
