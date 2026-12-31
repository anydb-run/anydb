//! Integration tests for crash-safe mail object reclamation (`IF177`).

use core::{
  cell::Cell,
  future::{Future, poll_fn},
  hint::spin_loop,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_mail_core::{
  AttachmentInput, CreateAccountReq, Error, InboundMessageInput, MAIL_EVENT_PAYLOAD_MAGIC,
  MAIL_EVENT_PAYLOAD_VERSION, MailAllocCategory, MailAllocRow, MailAllocRowKey, MailEmailBinding,
  MailEventPayload, MailPlane, OUTBOX_DELIVERED, ObjBlobRef, OutboundMessageInput, Placement,
  ReclaimReport, attachment_object_key, blob_ref, current_ms, placement_for_size, raw_object_key,
};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_rel_sys::{OUTBOX_SCHEMA, OutboxEntry, OutboxEnvelope};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec,
};
use anydb_spi_rel::{PutMode, RelKey, RelRow, RelStaticTable, RelTxn, RowBytes, StaticTable};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, DeadlineMs, EngineId, Epoch, HlcTs, SchemaId, SqlType, TenantId};
use anydb_spi_worker::{EmailBinding, EmailBlobRef};
use anydb_store::KvRelEngine;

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

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

fn raw_mail(subject: &str, body: &[u8]) -> Vec<u8> {
  let mut out = format!(
    "From: sender@example.com\r\nTo: user@example.com\r\nSubject: {subject}\r\nMessage-ID: <{subject}@example.com>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\n"
  )
  .into_bytes();
  out.extend_from_slice(body);
  out
}

#[derive(Clone, Default)]
struct FaultObjCtrl {
  put_cnt: Cell<usize>,
  fail_put_at: Cell<Option<usize>>,
  pause_on_put_at: Cell<Option<usize>>,
  delete_cnt: Cell<usize>,
  fail_delete_at: Cell<Option<usize>>,
}

#[derive(Clone)]
struct FaultObjStore {
  inner: MemObjStore,
  ctrl: Rc<FaultObjCtrl>,
}

impl FaultObjStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      ctrl: Rc::new(FaultObjCtrl {
        put_cnt: Cell::new(0),
        fail_put_at: Cell::new(None),
        pause_on_put_at: Cell::new(None),
        delete_cnt: Cell::new(0),
        fail_delete_at: Cell::new(None),
      }),
    }
  }
}

impl ObjStore for FaultObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let call_idx = self.ctrl.put_cnt.get() + 1;
    self.ctrl.put_cnt.set(call_idx);
    if self.ctrl.fail_put_at.get() == Some(call_idx) {
      return Err(ObjErr::Backend(Box::from("injected object put failure")));
    }
    let meta = self.inner.put(key, data, cond).await?;
    poll_fn(|_cx| {
      if self.ctrl.pause_on_put_at.get() == Some(call_idx) {
        Poll::Pending
      } else {
        Poll::Ready(())
      }
    })
    .await;
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let call_idx = self.ctrl.delete_cnt.get() + 1;
    self.ctrl.delete_cnt.set(call_idx);
    if self.ctrl.fail_delete_at.get() == Some(call_idx) {
      return Err(ObjErr::Backend(Box::from("injected object delete failure")));
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn count_tenant_objects(obj: &MemObjStore, tenant_id: TenantId) -> usize {
  obj
    .list_page(&ListPageReq {
      prefix: Box::from(format!("mail/{}/", tenant_id.get())),
      start_after: None,
      limit: 1024,
    })
    .await
    .expect("list objects")
    .item_li
    .len()
}

async fn count_msg_objects(
  obj: &MemObjStore,
  tenant_id: TenantId,
  account_id: u64,
  msg_id: u64,
) -> usize {
  obj
    .list_page(&ListPageReq {
      prefix: Box::from(format!("mail/{}/{account_id}/{msg_id}/", tenant_id.get())),
      start_after: None,
      limit: 128,
    })
    .await
    .expect("list message objects")
    .item_li
    .len()
}

fn reclaim_prefix_for(tenant_id: TenantId) -> Vec<u8> {
  let mut out = Vec::with_capacity(19);
  out.push(b's');
  out.push(8);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&sys_table_id::MAIL_MESSAGE.get().to_be_bytes());
  out.push(b'g');
  out
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CommitFault {
  LostCommitted,
  LostRolledBack,
  PausePublishCommit,
}

#[derive(Clone, Default)]
struct FaultKvCtrl {
  commit_fault: Cell<Option<CommitFault>>,
  paused_commit: Cell<bool>,
}

#[derive(Clone)]
struct FaultKvStore {
  inner: MemKvStore,
  ctrl: Rc<FaultKvCtrl>,
}

impl FaultKvStore {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      ctrl: Rc::new(FaultKvCtrl::default()),
    }
  }
}

struct FaultKvTxn {
  inner: MemKvTxn,
  ctrl: Rc<FaultKvCtrl>,
  publishes: bool,
}

impl KvStore for FaultKvStore {
  type Txn = FaultKvTxn;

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

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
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
    Ok(FaultKvTxn {
      inner: self.inner.begin(deadline).await?,
      ctrl: Rc::clone(&self.ctrl),
      publishes: false,
    })
  }
}

impl KvTxn for FaultKvTxn {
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
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if matches!(cond, WriteCond::IfVersion(_)) {
      self.publishes = true;
    }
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
    if self.publishes
      && let Some(fault) = self.ctrl.commit_fault.take()
    {
      match fault {
        CommitFault::LostCommitted => {
          let _ = self.inner.commit(fence_li, deadline).await?;
          return Err(KvErr::Undetermined);
        }
        CommitFault::LostRolledBack => {
          self.inner.rollback().await?;
          return Err(KvErr::Undetermined);
        }
        CommitFault::PausePublishCommit => {
          self.ctrl.paused_commit.set(true);
          poll_fn(|_cx| {
            if self.ctrl.paused_commit.get() {
              Poll::Pending
            } else {
              Poll::Ready(())
            }
          })
          .await;
        }
      }
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

#[path = "if177_obj_reclaim_test/part1.rs"]
mod part1;
#[path = "if177_obj_reclaim_test/part2.rs"]
mod part2;
#[path = "if177_obj_reclaim_test/part3.rs"]
mod part3;

async fn create_mailbox<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  tid: TenantId,
  domain_name: &str,
  local_part: &str,
) -> (u64, u64) {
  let (domain, _) = plane
    .create_domain(tid, domain_name, 1, 1, 1)
    .await
    .expect("create domain");
  let acct = plane
    .create_account(&CreateAccountReq {
      tenant_id: tid,
      domain_id: domain.domain_id,
      local_part,
      password: b"pw",
      principal_id: None,
      storage_quota_byte: 10 * 1024 * 1024,
      now_ms: 1,
    })
    .await
    .expect("create account");
  (acct.account_id, domain.domain_id)
}

fn inbound_input<'a>(
  rcpt_li: &'a [String],
  raw_eml: &'a [u8],
  rfc_message_id: &'a str,
  now_ms: u64,
) -> InboundMessageInput<'a> {
  InboundMessageInput {
    bucket_resource_id: 1,
    envelope_from: "s@remote.example",
    envelope_to_li: rcpt_li,
    rfc_message_id,
    subject: rfc_message_id,
    snippet: rfc_message_id,
    auth_result_mask: 0,
    raw_eml,
    now_ms,
  }
}

fn attachment_input<'a>(file_name: &'a str, data: &'a [u8]) -> AttachmentInput<'a> {
  AttachmentInput {
    file_name,
    content_type_code: 3,
    content_type_raw: None,
    disposition: 2,
    data,
  }
}

#[test]
fn if177_regress_dual_instance_interleaved_publish_keeps_completed_objects() {
  block_on(Box::pin(async {
    let tid = tenant(201);
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let fault_obj = FaultObjStore::new(obj.clone());
    let plane_a = MailPlane::new(kv.clone(), fault_obj.clone()).expect("plane_a");
    let plane_b = MailPlane::new(kv.clone(), obj.clone()).expect("plane_b");
    let (account_id, _) = create_mailbox(&plane_a, tid, "dual201.example", "dana").await;
    let rcpt_li = vec!["dana@dual201.example".to_owned()];
    let raw = raw_mail("dual-201", b"interleaved-publish-body");
    let att = vec![0x2Au8; 96];
    let input = inbound_input(&rcpt_li, &raw, "<dual-201@remote>", 10);
    let att_li = [attachment_input("dual.bin", &att)];

    // Instance A wrote raw.eml but has not committed catalog rows yet.
    fault_obj.ctrl.put_cnt.set(0);
    fault_obj.ctrl.pause_on_put_at.set(Some(1));
    let mut fut_a = Box::pin(plane_a.store_inbound_message(tid, account_id, &input, &att_li));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut_a.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(count_tenant_objects(&obj, tid).await, 1);

    // Instance B shares storage but not memory: it must defer on the persistent publish record.
    let deferred = plane_b
      .reclaim_all_unreferenced_objects(16)
      .await
      .expect("peer reclaim");
    assert_eq!(deferred.deleted_obj_cnt, 0);
    assert_eq!(deferred.deferred_entry_cnt, 1);
    assert_eq!(count_tenant_objects(&obj, tid).await, 1);

    fault_obj.ctrl.pause_on_put_at.set(None);
    let msg = fut_a.await.expect("publish completes after peer reclaim");
    assert_eq!(count_tenant_objects(&obj, tid).await, 2);
    assert_eq!(
      plane_b
        .read_message_raw(tid, account_id, msg.message_id)
        .await
        .expect("peer reads published raw"),
      raw
    );
    assert_eq!(
      plane_b
        .read_attachment(tid, account_id, msg.message_id, 0)
        .await
        .expect("peer reads published attachment"),
      att
    );
    assert_eq!(
      plane_b
        .reclaim_all_unreferenced_objects(16)
        .await
        .expect("repeat peer reclaim"),
      ReclaimReport::default()
    );
  }));
}

#[test]
fn if177_regress_second_attachment_failure_reclaims_after_restart() {
  block_on(Box::pin(async {
    let tid = tenant(202);
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let fault_obj = FaultObjStore::new(obj.clone());
    let plane = MailPlane::new(kv.clone(), fault_obj.clone()).expect("plane");
    let (account_id, _) = create_mailbox(&plane, tid, "fail202.example", "erin").await;
    let rcpt_li = vec!["erin@fail202.example".to_owned()];
    let raw = raw_mail("fail-202", b"second-attachment-body");
    let att_a = vec![0x61u8; 64];
    let att_b = vec![0x62u8; 64];
    let input = inbound_input(&rcpt_li, &raw, "<fail-202@remote>", 20);
    let att_li = [
      attachment_input("a.bin", &att_a),
      attachment_input("b.bin", &att_b),
    ];

    // Call 3 is the second attachment put, failing after raw.eml and part/0 landed.
    fault_obj.ctrl.put_cnt.set(0);
    fault_obj.ctrl.fail_put_at.set(Some(3));
    let err = plane
      .store_inbound_message(tid, account_id, &input, &att_li)
      .await
      .expect_err("second attachment put must fail");
    assert!(matches!(err, Error::Obj(_)));
    fault_obj.ctrl.fail_put_at.set(None);
    assert_eq!(count_tenant_objects(&obj, tid).await, 2);

    let restarted = MailPlane::new(kv.clone(), obj.clone()).expect("restart");
    let first = restarted
      .reclaim_all_unreferenced_objects(16)
      .await
      .expect("reclaim after restart");
    assert_eq!(first.deleted_obj_cnt, 2);
    assert_eq!(first.resolved_entry_cnt, 1);
    assert_eq!(count_tenant_objects(&obj, tid).await, 0);
    assert_eq!(
      restarted
        .reclaim_all_unreferenced_objects(16)
        .await
        .expect("repeat reclaim"),
      ReclaimReport::default()
    );
  }));
}

#[test]
fn if177_regress_lost_commit_ack_preserves_committed_objects_after_restart() {
  block_on(Box::pin(async {
    let tid = tenant(203);
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = MailPlane::new(kv.clone(), obj.clone()).expect("plane");
    let (account_id, _) = create_mailbox(&plane, tid, "ack203.example", "finn").await;
    let rcpt_li = vec!["finn@ack203.example".to_owned()];
    let raw = raw_mail("ack-203", b"lost-ack-body");
    let att = vec![0x73u8; 64];
    let input = inbound_input(&rcpt_li, &raw, "<ack-203@remote>", 40);
    let att_li = [attachment_input("ack.bin", &att)];

    let fault_kv = FaultKvStore::new(kv.clone());
    fault_kv
      .ctrl
      .commit_fault
      .set(Some(CommitFault::LostCommitted));
    let plane_ack = MailPlane::new(fault_kv, obj.clone()).expect("plane_ack");
    let captured_id = Cell::new(0u64);
    let ack_err = plane_ack
      .store_inbound_message_with(tid, account_id, &input, &att_li, |_, rec| {
        captured_id.set(rec.message_id);
        Ok::<(), Error>(())
      })
      .await
      .expect_err("lost commit ack surfaces undetermined");
    assert!(matches!(ack_err, Error::Kv(KvErr::Undetermined)));
    let msg_id = captured_id.get();
    assert!(msg_id > 0);

    let restarted = MailPlane::new(kv.clone(), obj.clone()).expect("restart");
    let rep = restarted
      .reclaim_all_unreferenced_objects(16)
      .await
      .expect("reclaim after lost ack");
    assert_eq!(rep.deleted_obj_cnt, 0);
    assert_eq!(rep.resolved_entry_cnt, 1);
    assert_eq!(count_tenant_objects(&obj, tid).await, 2);
    assert_eq!(
      restarted
        .read_message_raw(tid, account_id, msg_id)
        .await
        .expect("committed raw survives"),
      raw
    );
    assert_eq!(
      restarted
        .read_attachment(tid, account_id, msg_id, 0)
        .await
        .expect("committed attachment survives"),
      att
    );
    assert_eq!(
      restarted
        .reclaim_all_unreferenced_objects(16)
        .await
        .expect("repeat reclaim"),
      ReclaimReport::default()
    );
  }));
}

#[test]
fn if177_regress_deleted_message_defers_until_outbox_reference_releases() {
  block_on(Box::pin(async {
    let tid = tenant(204);
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = MailPlane::new(kv.clone(), obj.clone()).expect("plane");
    let (account_id, _) = create_mailbox(&plane, tid, "defer204.example", "gina").await;
    let rcpt_li = vec!["gina@defer204.example".to_owned()];
    let raw = raw_mail("defer-204", b"deferred-release-body");
    let (msg, mut outbox) = plane
      .store_outbound_message(
        tid,
        account_id,
        &OutboundMessageInput {
          envelope_from: "gina@defer204.example",
          envelope_to_li: &rcpt_li,
          rcpt_domain: "defer204.example",
          raw_eml: &raw,
          rfc_message_id: Some("<defer-204@defer204.example>"),
          subject: Some("defer-204"),
          bucket_resource_id: 1,
          trace_id: 91,
          hop_depth: 1,
          now_ms: 10,
        },
      )
      .await
      .expect("store outbound");
    assert!(
      plane
        .delete_message(tid, account_id, msg.message_id)
        .await
        .expect("delete outbound message")
    );
    assert_eq!(count_tenant_objects(&obj, tid).await, 1);

    // The pending outbox row still references raw.eml, so reclamation must defer it.
    let deferred = plane
      .reclaim_all_unreferenced_objects(16)
      .await
      .expect("reclaim while outbox pending");
    assert_eq!(deferred.deleted_obj_cnt, 0);
    assert_eq!(deferred.deferred_entry_cnt, 1);
    assert_eq!(
      plane
        .read_outbox_raw(tid, outbox.outbox_id)
        .await
        .expect("outbox reference still readable"),
      raw
    );

    // Releasing the last reference clears the object within two traversal passes.
    outbox.state = OUTBOX_DELIVERED;
    plane
      .put_outbox(tid, &outbox)
      .await
      .expect("mark outbox delivered");
    let mut deleted = 0usize;
    let mut resolved = 0usize;
    for _ in 0..2 {
      let rep = plane
        .reclaim_all_unreferenced_objects(16)
        .await
        .expect("reclaim after release");
      deleted += rep.deleted_obj_cnt;
      resolved += rep.resolved_entry_cnt;
    }
    assert_eq!(deleted, 1);
    assert_eq!(resolved, 1);
    assert_eq!(count_tenant_objects(&obj, tid).await, 0);
    assert_eq!(
      plane
        .reclaim_all_unreferenced_objects(16)
        .await
        .expect("repeat reclaim"),
      ReclaimReport::default()
    );
  }));
}

#[test]
fn if177_regress_corrupt_reference_decode_preserves_objects_until_repaired() {
  block_on(Box::pin(async {
    let tid = tenant(205);
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = MailPlane::new(kv.clone(), obj.clone()).expect("plane");
    let (account_id, domain_id) = create_mailbox(&plane, tid, "ref205.example", "hugo").await;
    let rcpt_li = vec!["hugo@ref205.example".to_owned()];
    let raw = raw_mail("ref-205", b"corrupt-reference-body");
    let att = vec![0x3Cu8; 48];
    let input = inbound_input(&rcpt_li, &raw, "<ref-205@remote>", 30);
    let att_li = [attachment_input("ref.bin", &att)];
    let msg = plane
      .store_inbound_message(tid, account_id, &input, &att_li)
      .await
      .expect("store message");
    let msg_id = msg.message_id;
    assert!(
      plane
        .delete_message(tid, account_id, msg_id)
        .await
        .expect("delete message")
    );
    assert_eq!(count_msg_objects(&obj, tid, account_id, msg_id).await, 2);

    // An undecodable outbox reference must keep the reclaim entry and delete nothing.
    let mut outbox = plane
      .create_outbox(&anydb_mail_core::OutboxReq {
        tenant_id: tid,
        domain_id,
        account_id: Some(account_id),
        message_id: msg_id,
        envelope_from: "hugo@ref205.example",
        rcpt_domain: "remote.example",
        rcpt_to_li: &rcpt_li,
        raw_blob_ref: ObjBlobRef::default(),
        trace_id: 1,
        hop_depth: 1,
        now_ms: 20,
      })
      .await
      .expect("create corrupt outbox");
    outbox.raw_blob_raw = vec![0xFF, 0xFE, 0x01];
    plane
      .put_outbox(tid, &outbox)
      .await
      .expect("corrupt outbox");

    let decode_err = plane
      .reclaim_all_unreferenced_objects(16)
      .await
      .expect_err("corrupt reference decode must be reported");
    assert!(matches!(decode_err, Error::InvalidRow(_)));
    assert_eq!(count_msg_objects(&obj, tid, account_id, msg_id).await, 2);

    // Repairing the reference lets a restarted pass reclaim both objects exactly once.
    outbox.state = OUTBOX_DELIVERED;
    plane
      .put_outbox(tid, &outbox)
      .await
      .expect("deliver outbox");
    let rep = plane
      .reclaim_all_unreferenced_objects(16)
      .await
      .expect("reclaim after repair");
    assert_eq!(rep.deleted_obj_cnt, 2);
    assert_eq!(rep.resolved_entry_cnt, 1);
    assert_eq!(count_msg_objects(&obj, tid, account_id, msg_id).await, 0);
    assert_eq!(
      plane
        .reclaim_all_unreferenced_objects(16)
        .await
        .expect("repeat reclaim"),
      ReclaimReport::default()
    );
  }));
}
