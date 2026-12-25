//! Integration tests for crash-safe mail object reclamation (`IF177`).

use core::{
  cell::Cell,
  future::{Future, poll_fn},
  hint::spin_loop,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_mail_core::{
  AttachmentInput, CreateAccountReq, Error, InboundMessageInput, MailEmailBinding, MailPlane,
  OUTBOX_DELIVERED, ObjBlobRef, OutboundMessageInput, ReclaimReport, attachment_object_key,
  blob_ref, placement_for_size, raw_object_key,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_rel_sys::{OUTBOX_SCHEMA, OutboxEntry, OutboxEnvelope};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, LockMode, LockWaitPolicy};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_rel::{PutMode, RelKey, RelRow, RelStaticTable, RelTxn, RowBytes};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, EngineId, Epoch, SchemaId, TenantId};
use anydb_spi_worker::{EmailBinding, EmailBlobRef};
use anydb_store::KvRelEngine;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = core::pin::pin!(fut);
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
      ctrl: Rc::new(FaultObjCtrl::default()),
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Debug, Clone, icode::Encode, icode::Decode)]
struct MailEventPayloadMirror {
  message_id: u64,
  outbox_id: u64,
  account_id: u64,
  raw_blob_ref: ObjBlobRef,
  total_size_byte: u64,
  trace_id: u64,
  hop_depth: u8,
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

#[path = "if177_obj_reclaim_test/part1.rs"]
mod part1;
#[path = "if177_obj_reclaim_test/part2.rs"]
mod part2;
