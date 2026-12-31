//! Integration tests for the mail control plane.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::net::Ipv6Addr;

use anydb_mail_core::{
  AttachmentInput, DKIM_ACTIVE, DKIM_EMPTY, DKIM_RETIRING, DKIM_REVOKED, DKIM_WARMUP, DkimKeyring,
  DnsRecordCols, Error, FOLDER_INBOX, FOLDER_SENT, HostIpRecord, InboundMessageInput,
  MAIL_SCHEMA_LI, MailEmailBinding, MailEngineAdapter, MailPlane, ObjBlobRef, ParsedInboundReq,
  Placement, RSA_PQ_SECRET_LEN, SCOPE_PLATFORM_DEFAULT, SCOPE_TENANT_GLOBAL, SECRET_OVERHEAD_LEN,
  V6LeaseRecord, VERIFY_PENDING, VERIFY_VERIFIED, decrypt_rsa_secret, decrypt_secret, dkim_aad,
  encrypt_secret, placement_for_size, raw_object_key, read_dns_records_for_owner,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_rel_sys::TriggerErrorRecord;
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_rel::{
  Handle, PutMode, RelCatalog, RelRow, RelStaticTable, RelTxn, RowBuilder, RowBytes, RowKeyAad,
  ShardKey, StaticTable, TableSchema, static_row_aad_key,
};
use anydb_spi_tenant::{EngineAdapterSpi, EngineHub, TriggerCtx, sys_table_id};
use anydb_spi_type::{DatabaseId, Datum, EngineId, KeyspaceId, SchemaId, TableId, TenantId};
use anydb_spi_worker::{EmailBinding, EmailBindingSpec, OutboundEmailReq, WorkerErr};
use anydb_worker_host::EmailHostAdapter;
use rel_derive::RelTable;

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

fn tenant(raw: u64) -> anydb_spi_type::TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

fn plane() -> MailPlane<MemKvStore, MemObjStore> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("mail plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x5a_u8; 32]))
}

fn raw_mail(subject: &str, body: &[u8]) -> Vec<u8> {
  let mut out = format!(
    "From: sender@example.com\r\nTo: user@example.com\r\nSubject: {subject}\r\nMessage-ID: <{subject}@example.com>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\n"
  )
  .into_bytes();
  out.extend_from_slice(body);
  out
}

#[path = "mail_core/part1.rs"]
mod part1;
#[path = "mail_core/part2.rs"]
mod part2;
#[path = "mail_core/part3.rs"]
mod part3;
