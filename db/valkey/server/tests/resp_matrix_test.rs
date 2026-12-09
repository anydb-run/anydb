//! 2x2 client/script RESP2 vs RESP3 negotiation and downgrade matrix tests.

#![cfg(feature = "mock")]

mod support;

use anydb_base::{AuthCredential, KeyspaceId};
use anydb_kv::{KeyspaceCodec, MockCluster, MockTiKvClient};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{SessionControl, ValkeyServer, ValkeySession};
use anydb_valkey_store::ValkeyKeyspace;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::snapshot::{DEFAULT_USER, TENANT, auth_plane, snapshot};

fn mock_server() -> ValkeyServer {
  let cluster = MockCluster::new();
  let keyspace_id = KeyspaceId::new(1).expect("ks");
  let client = MockTiKvClient::new(cluster, KeyspaceCodec::new(keyspace_id, "valkey"));
  let keyspace = ValkeyKeyspace::new(keyspace_id, "valkey");
  let auth = auth_plane(8).with_default_tenant(TENANT);
  let mut snap = snapshot(&[]);
  if let Some(role) = snap
    .role_li
    .iter_mut()
    .find(|role| role.name.as_str() == DEFAULT_USER)
  {
    role.credential = AuthCredential::None;
  }
  auth.install_snapshot(snap).expect("valid ACL snapshot");
  ValkeyServer::with_auth(auth).with_mock_store(client, keyspace)
}

async fn authed_session(server: &ValkeyServer, version: RespVersion, id: u64) -> ValkeySession {
  let mut session = ValkeySession::new(version, id, [7; 16], 0);
  assert_eq!(
    run_ok(server, &mut session, &["AUTH", "default@acme", ""]).await,
    b"+OK\r\n"
  );
  session
}

async fn run_ok(server: &ValkeyServer, session: &mut ValkeySession, arg_li: &[&str]) -> Vec<u8> {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control = server
    .execute(session, &owned, &mut out, &source.token())
    .await
    .expect("execute");
  assert_eq!(control, SessionControl::Continue);
  out.as_slice().to_vec()
}

#[hio::test]
async fn lua_eval_and_fcall_isolate_per_call_resp_version_for_resp2_and_resp3_clients() {
  let server = mock_server();
  let mut resp3 = authed_session(&server, RespVersion::Resp3, 1).await;
  let mut resp2 = authed_session(&server, RespVersion::Resp2, 2).await;

  let lib = concat!(
    "#!lua name=mat\n",
    "redis.register_function('def_bool', function(keys, args)\n",
    "  return { true, false }\n",
    "end)\n",
    "server.register_function{\n",
    "  function_name = 'r3_row',\n",
    "  callback = function(keys, args)\n",
    "    server.setresp(3)\n",
    "    local cur = server.call('HGET', keys[1], 'missing')\n",
    "    if not cur then\n",
    "      return { true, false, cjson.null, { map = { a = 1 } } }\n",
    "    end\n",
    "    return { cur }\n",
    "  end,\n",
    "  flags = { 'no-writes' },\n",
    "}\n",
  );
  assert_eq!(
    run_ok(&server, &mut resp3, &["FUNCTION", "LOAD", lib]).await,
    b"$3\r\nmat\r\n"
  );

  // 1. Default script runs in RESP2 even on a RESP3 session: true->:1, false->$-1.
  let out_def_on_r3 = run_ok(&server, &mut resp3, &["FCALL", "def_bool", "0"]).await;
  assert_eq!(out_def_on_r3, b"*2\r\n:1\r\n$-1\r\n");

  // 2. `server.setresp(3)` emits true/false/null/map natively on a RESP3 session.
  let out_r3_on_r3 = run_ok(&server, &mut resp3, &["FCALL_RO", "r3_row", "1", "h:1"]).await;
  assert_eq!(
    out_r3_on_r3,
    b"*4\r\n#t\r\n#f\r\n_\r\n%1\r\n$1\r\na\r\n:1\r\n"
  );

  // 3. Same RESP3 function downgraded cleanly for a RESP2 session.
  let out_r3_on_r2 = run_ok(&server, &mut resp2, &["FCALL_RO", "r3_row", "1", "h:1"]).await;
  assert_eq!(
    out_r3_on_r2,
    b"*4\r\n:1\r\n:0\r\n$-1\r\n*2\r\n$1\r\na\r\n:1\r\n"
  );

  // 4. Subsequent EVAL without setresp(3) must NOT inherit RESP3 from prior call.
  let isolated = run_ok(
    &server,
    &mut resp3,
    &[
      "EVAL",
      "return { redis.call('GET', 'missing_k'), true }",
      "0",
    ],
  )
  .await;
  assert_eq!(isolated, b"*2\r\n$-1\r\n:1\r\n");

  // 5. EVAL_RO rejects writes, allows reads with `redis.setresp(3)`.
  let ro_err = run_ok(
    &server,
    &mut resp3,
    &["EVAL_RO", "return redis.call('SET', 'k1', 'v1')", "1", "k1"],
  )
  .await;
  assert!(
    ro_err.starts_with(b"-ERR Write commands are not allowed from read-only scripts"),
    "unexpected EVAL_RO error: {:?}",
    String::from_utf8_lossy(&ro_err)
  );
  let ro_ok = run_ok(
    &server,
    &mut resp3,
    &[
      "EVAL_RO",
      "redis.setresp(3) local v = redis.call('GET', 'missing_k') return v == nil",
      "0",
    ],
  )
  .await;
  assert_eq!(ro_ok, b"#t\r\n");
}
