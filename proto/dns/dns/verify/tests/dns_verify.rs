//! Integration tests for the domain verification and IPv6 patrol service.

mod common;

use core::{
  cell::Cell,
  task::{Context, Poll, Waker},
};

use anydb_dns_verify::{
  DIAG_DKIM, DIAG_DMARC, DIAG_SPF, DkimKeyring, Error, MailVerifyCols, NoopVerifyEmitter,
  VERIFY_DEGRADED, VERIFY_PENDING, VERIFY_SUSPENDED, VERIFY_VERIFIED, VerifyConfig,
  VerifyDomainCheck, VerifyReq, parse_verify_config, patrol_nodes, verify_domain,
};
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_proto::{MockEventEmit, MockTriggerRule};
use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use anydb_store::KvRelEngine;
use common::{
  EpochBumpEmitter, RecordingEmitter, TestDomainCheckRow, TestDomainCheckRowKey, TestHostHealthRow,
  TestHostHealthRowKey, TestHostIpRow, block_on, fixture, register_test_mail_schemas,
};
use v6pool::Prefix64;

fn register_global_name_only(_: &GlobalNameRow) {}

async fn read_persisted_state(
  rel: &KvRelEngine<MemKvStore>,
  tenant_id: TenantId,
  domain_id: u64,
) -> Option<u8> {
  let txn = rel
    .begin(
      tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestDomainCheckRow::TABLE,
    )
    .await
    .expect("begin read check");
  let row = TestDomainCheckRow::get(
    &txn,
    &TestDomainCheckRowKey {
      tenant_id: tenant_id.get(),
      domain_id,
    },
  )
  .await
  .expect("read check");
  row.map(|r| r.send_verify_state)
}

async fn count_persisted_outbox_keys(kv: &MemKvStore) -> usize {
  kv.scan(&KeyRange::forward(vec![b'o'], vec![b'p'], 128), None, None)
    .await
    .expect("scan outbox keys")
    .len()
}

fn exact_degraded_emitter(tenant_id: TenantId, prefix: &'static str) -> MockEventEmit {
  let mut emitter = MockEventEmit::new();
  emitter.add_rule(
    tenant_id,
    EngineId::MAIL,
    false,
    MockTriggerRule::new(tenant_id, 2).with_source_prefix(prefix),
  );
  emitter
}

#[path = "dns_verify/cname_base_scope.rs"]
mod cname_base_scope;
#[path = "dns_verify/em1_01_dual_gate.rs"]
mod em1_01_dual_gate;
#[path = "dns_verify/em1_08_verify_queue_test.rs"]
mod em1_08_verify_queue_test;
#[path = "dns_verify/fail_closed_test.rs"]
mod fail_closed_test;
#[path = "dns_verify/part1.rs"]
mod part1;
#[path = "dns_verify/part2.rs"]
mod part2;
#[path = "dns_verify/rl10_05_verify_txn_boundary.rs"]
mod rl10_05_verify_txn_boundary;
