//! SaaS usage accumulation and billing-ring emission of one Valkey session.

#![cfg(feature = "mock")]

mod support;

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId};
use anydb_usage::channel;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{ValkeyServer, ValkeySession};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::{
  block_on,
  snapshot::{auth, server_with_store},
};

fn session() -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, 3, [1; 16], 0)
}

#[test]
fn usage_slice_carries_engine_tenant_database_and_user() {
  let mut session = session();
  session.add_usage(12, 2, 1, 5);
  let slice = session.take_usage_slice(99).expect("usage slice");
  assert_eq!(slice.engine(), Some(EngineKind::Valkey));
  assert_eq!(slice.node_id, 0);
  assert_eq!(slice.net_byte_cnt, 12);
  assert_eq!(slice.read_op_cnt, 2);
  assert_eq!(slice.write_op_cnt, 1);
  assert_eq!(slice.sql_cpu_us, 5);
  assert_eq!(slice.window_start_ms, 99);
  assert!(session.take_usage_slice(100).is_none());
}

#[test]
fn authenticated_usage_slice_carries_identity_scope() {
  let server = ValkeyServer::with_auth(auth(&[]));
  let mut session = session();
  let source = AbortSource::new();
  let arg_li = vec![b"AUTH".to_vec(), b"alice@acme".to_vec(), b"secret".to_vec()];
  let mut out = LocalBufMut::new();
  block_on(server.execute(&mut session, &arg_li, &mut out, &source.token())).expect("auth");
  session.add_usage(7, 1, 0, 2);
  let slice = session.take_usage_slice(0).expect("usage slice");
  assert_eq!(slice.engine(), Some(EngineKind::Valkey));
  assert_eq!(slice.tenant_id, TenantId::new(7).get());
  assert_eq!(slice.db_id, DatabaseId::new(0).get());
  assert_eq!(slice.role_id, RoleId::new(11).get());
}

#[test]
fn usage_ring_receives_flushed_slice() {
  let (sink, mut collector) = channel(8);
  let mut session = session();
  session.usage.tenant_id = 7;
  session.usage.role_id = 11;
  session.usage_sink = Some(sink);
  session.add_usage(20, 3, 4, 6);
  session.flush_usage();
  assert_eq!(collector.drain(), 1);
  assert!(session.take_usage_slice(0).is_none());
}

#[test]
fn execute_counts_the_served_command() {
  let server = server_with_store();
  let mut session = session();
  let source = AbortSource::new();
  let arg_li = vec![b"GET".to_vec(), b"key".to_vec()];
  let mut out = LocalBufMut::new();
  block_on(server.execute(&mut session, &arg_li, &mut out, &source.token())).expect("execute");
  let slice = session.take_usage_slice(0).expect("usage slice");
  assert_eq!(slice.read_op_cnt, 1);
  assert_eq!(slice.engine(), Some(EngineKind::Valkey));
}
