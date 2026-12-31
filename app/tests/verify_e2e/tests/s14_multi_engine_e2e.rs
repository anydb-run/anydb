#![recursion_limit = "256"]
//! S14 multi-engine control-plane, tenant isolation, bootstrap/recovery, and trigger E2E tests.

#[path = "s14_multi_engine_e2e/live_bootstrap_e2e.rs"]
mod live_bootstrap_e2e;
#[path = "s14_multi_engine_e2e/live_pg_s3.rs"]
mod live_pg_s3;
#[path = "s14_multi_engine_e2e/pg_s3_bucket.rs"]
mod pg_s3_bucket;
#[path = "s14_multi_engine_e2e/pg_wire.rs"]
mod pg_wire;
#[path = "s14_multi_engine_e2e/resource_and_trigger.rs"]
mod resource_and_trigger;
#[path = "s14_multi_engine_e2e/s3_http.rs"]
mod s3_http;
mod support;
#[path = "s14_multi_engine_e2e/worker_host_e2e.rs"]
mod worker_host_e2e;
#[path = "s14_multi_engine_e2e/worker_host_support.rs"]
mod worker_host_support;
#[path = "s14_multi_engine_e2e/worker_loop_e2e.rs"]
mod worker_loop_e2e;
#[path = "s14_multi_engine_e2e/worker_payload_e2e.rs"]
mod worker_payload_e2e;

use core::{str::from_utf8, time::Duration};
use std::{
  env,
  fs::{self, DirBuilder},
  io::{ErrorKind, Read, Write},
  os::unix::{
    fs::{DirBuilderExt, PermissionsExt},
    net::{SocketAddr as UnixSocketAddr, UnixListener, UnixStream},
  },
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_admin_proto::{
  AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, UDS_FRAME_LEN_PREFIX_BYTE,
  decode_uds_frame_len, decode_uds_payload, encode_uds_frame, sign_recover_request,
};
use anydb_base::{OrgId, RoleId, TimeoutCeiling};
use anydb_mock_kv::spi::{MemKvStore, MockKvCluster};
use anydb_net::Shutdown;
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EngineCtx, PgEngineAdapter, PgOrgAuth, SharedEngineCfg,
};
use anydb_spi_kv::{CdcCursor, CdcSource};
use anydb_spi_tenant::{
  AuthSession, CapMask, EngineAuthSpi, EngineHub, EngineLoginReq, TenantErr, TriggerCtx,
};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, ResourceId, TenantId};
use anydb_srv::server::admin_uds::{BootGate, ensure_startup_bootstrap, spawn_admin_uds_task};
use anydb_tenant::{ResourceArgs, TenantPlane};
use anydb_verify_e2e::{TestResult, VerifyError, message, mock_runtime};
use hio::{Runtime, spawn_blocking};
use hio_exec::{cold_pin, sleep};
use hio_sync::AbortSource;

const NODE_KEY_BYTES: &[u8] = b"s14-e2e-node-private-key-material-012345";
const TEST_STACK_BYTE: usize = 16 * 1024 * 1024;

fn assert_pg_scram_secret(secret: &[u8], raw_pass: &[u8]) -> Result<(), VerifyError> {
  let pass = from_utf8(raw_pass).map_err(|err| message(format!("raw pass utf8: {err}")))?;
  pg_wire::assert_scram_verifier(secret, "root", pass, &["wrong-password"]).map_err(message)
}

async fn assert_root_pg_scram(
  engine: &Rc<support::MockEngine>,
  req: &EngineLoginReq<'_>,
  tok: &hio_sync::AbortToken,
  good_pass: &str,
  bad_passes: &[&str],
) -> Result<Vec<u8>, String> {
  let creds = engine
    .tenant_plane()
    .credentials_of(TenantId::ROOT, 1, EngineId::PG)
    .await
    .map_err(|err| err.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(engine), None);
  let lookup = auth
    .resolve_auth(req, None, tok)
    .await
    .map_err(|err| err.to_string())?;
  let verifier = lookup
    .scram_verifier()
    .ok_or_else(|| String::from("missing PG scram verifier"))?
    .to_vec();
  assert!(creds.len() == 1 && creds[0].secret == verifier);
  pg_wire::assert_scram_verifier(&verifier, "root", good_pass, bad_passes)?;
  Ok(verifier)
}

fn run_with_stack<F>(name: &str, f: F) -> TestResult
where
  F: FnOnce() -> Result<(), String> + Send + 'static,
{
  thread::Builder::new()
    .name(String::from(name))
    .stack_size(TEST_STACK_BYTE)
    .spawn(f)
    .map_err(|err| message(format!("spawn test thread {name}: {err}")))?
    .join()
    .map_err(|_| message(format!("test thread {name} panicked")))?
    .map_err(message)
}

pub(crate) fn split_engine() -> Result<(Rc<support::MockEngine>, MockKvCluster), VerifyError> {
  let cluster = MockKvCluster::new();
  let sys_ks = cluster
    .register_keyspace("anydb_sys_s14")
    .map_err(|err| message(err.to_string()))?;
  let pg_ks = cluster
    .register_keyspace("anydb_pg_s14")
    .map_err(|err| message(err.to_string()))?;
  let pg_cfg = AnyDbConfig {
    shared: SharedEngineCfg {
      keyspace: String::from("anydb_pg_s14"),
      ..SharedEngineCfg::default()
    },
    ..AnyDbConfig::default()
  };
  let sys_store = cluster.scoped(sys_ks.clone());
  let plane = Rc::new(TenantPlane::new(sys_store.clone()).map_err(|err| message(err.to_string()))?);
  let engine = EngineCtx::from_backends_with_keyspace_and_plane(
    cluster.scoped(pg_ks.clone()),
    pg_ks,
    sys_store,
    sys_ks,
    plane,
    &pg_cfg,
  )
  .map_err(|err| message(err.to_string()))?;
  Ok((Rc::new(engine), cluster))
}

pub(crate) fn uds_temp_dir(tag: &str) -> Result<PathBuf, VerifyError> {
  let pid = process::id();
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  // The admin socket must fit `sockaddr_un`, so long temp roots fall back to `/tmp`.
  for seq in 0..64_u32 {
    let name = format!("s14_{tag}_{pid}_{nonce:x}_{seq}");
    let mut dir = env::temp_dir().join(&name);
    if UnixSocketAddr::from_pathname(dir.join("admin.sock")).is_err() {
      dir = PathBuf::from("/tmp").join(&name);
    }
    match DirBuilder::new().mode(0o700).create(&dir) {
      Ok(()) => return Ok(dir),
      Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
      Err(err) => return Err(message(err.to_string())),
    }
  }
  Err(message(format!("cannot reserve UDS directory for {tag}")))
}

fn read_uds_frame_sync(stream: &mut UnixStream) -> Result<Vec<u8>, String> {
  let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr).map_err(|err| err.to_string())?;
  let len = decode_uds_frame_len(hdr).map_err(|err| err.to_string())?;
  let mut body = vec![0_u8; len];
  stream
    .read_exact(&mut body)
    .map_err(|err| err.to_string())?;
  Ok(body)
}

async fn exchange_uds(
  sock_path: &Path,
  build: impl FnOnce(AdminUdsChallenge) -> Result<AdminUdsRequest, String> + Send + 'static,
) -> Result<AdminUdsResponse, VerifyError> {
  let path = sock_path.to_path_buf();
  spawn_blocking(move || {
    let mut stream = UnixStream::connect(&path).map_err(|err| err.to_string())?;
    stream
      .set_read_timeout(Some(Duration::from_secs(5)))
      .map_err(|err| err.to_string())?;
    stream
      .set_write_timeout(Some(Duration::from_secs(5)))
      .map_err(|err| err.to_string())?;
    let ch_raw = read_uds_frame_sync(&mut stream)?;
    let ch: AdminUdsChallenge = decode_uds_payload(&ch_raw).map_err(|err| err.to_string())?;
    let req = build(ch)?;
    let frame = encode_uds_frame(&req).map_err(|err| err.to_string())?;
    stream.write_all(&frame).map_err(|err| err.to_string())?;
    stream.flush().map_err(|err| err.to_string())?;
    let resp_raw = read_uds_frame_sync(&mut stream)?;
    decode_uds_payload(&resp_raw).map_err(|err| err.to_string())
  })
  .await
  .map_err(|err| message(err.to_string()))?
  .map_err(message)
}

#[test]
fn s14_bootstrap_gate_uds_init_recover_root_and_anti_self_lockout() -> TestResult {
  run_with_stack("s14_bootstrap_gate", || {
    let dir = uds_temp_dir("boot").map_err(|err| err.to_string())?;
    let uds_path = dir.join("admin.sock");
    let key_path = dir.join("node.key");
    fs::write(&key_path, NODE_KEY_BYTES).map_err(|err| err.to_string())?;
    fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))
      .map_err(|err| err.to_string())?;
    // Ensure the socket path does not conflict with a lingering file.
    let _ = UnixListener::bind(&uds_path).map(drop);
    let _ = fs::remove_file(&uds_path);

    let rt = Runtime::new().map_err(|err| err.to_string())?;
    let res = rt.block_on(cold_pin(|| async {
      let (engine, _cluster) = split_engine()?;
      let plane = engine.tenant_plane();
      let ready = ensure_startup_bootstrap(plane)
        .await
        .map_err(|err| message(err.to_string()))?;
      assert!(!ready, "fresh cluster must start uninitialized");

      let auth = PgOrgAuth::new(Rc::clone(&engine), None);
      let abort = AbortSource::new();
      match auth
        .resolve_auth(
          &EngineLoginReq {
            engine_id: EngineId::PG,
            principal_name: "root",
            database_name: "postgres",
            tenant_hint: None,
            sni_host: None,
            is_tls: false,
            default_tenant: None,
          },
          None,
          &abort.token(),
        )
        .await
      {
        Err(err) => assert_eq!(err, TenantErr::InvalidCredential),
        Ok(_) => return Err(message("uninitialized cluster must reject logins")),
      }

      let stop = Shutdown::new();
      let gate = BootGate::new(ready);
      cold_pin(|| {
        spawn_admin_uds_task(
          Rc::clone(plane),
          uds_path.clone(),
          Some(key_path.clone()),
          gate.clone(),
          &stop,
        )
      })
      .await
      .map_err(|err| message(err.to_string()))?;
      let no_key_uds_path = dir.join("nokey.sock");
      let _ = UnixListener::bind(&no_key_uds_path).map(drop);
      let _ = fs::remove_file(&no_key_uds_path);
      cold_pin(|| {
        spawn_admin_uds_task(
          Rc::clone(plane),
          no_key_uds_path.clone(),
          None,
          gate.clone(),
          &stop,
        )
      })
      .await
      .map_err(|err| message(err.to_string()))?;
      let uds_mode = fs::metadata(&uds_path)
        .map_err(|err| message(err.to_string()))?
        .permissions()
        .mode()
        & 0o777;
      assert_eq!(uds_mode, 0o600, "admin UDS socket must enforce 0600 mode");

      let init_resp = exchange_uds(&uds_path, |_| {
        Ok(AdminUdsRequest::Init {
          admin_user: String::from("root"),
          password: String::from("s14-init-pass-1"),
          engine_mask: u64::MAX,
        })
      })
      .await?;
      assert!(init_resp.ok, "init failed: {}", init_resp.message);
      assert!(gate.is_ready());
      assert!(
        plane
          .is_bootstrap_completed()
          .await
          .map_err(|err| message(err.to_string()))?
      );
      let pg_creds = plane
        .credentials_of(TenantId::ROOT, 1, EngineId::PG)
        .await
        .map_err(|err| message(format!("load PG init credentials: {err}")))?;
      assert_eq!(pg_creds.len(), 1);
      assert_pg_scram_secret(&pg_creds[0].secret, b"s14-init-pass-1")?;
      let s3_creds = plane
        .credentials_of(TenantId::ROOT, 1, EngineId::S3)
        .await
        .map_err(|err| message(format!("load S3 init credentials: {err}")))?;
      assert_eq!(s3_creds.len(), 1);
      assert_eq!(s3_creds[0].secret, b"s14-init-pass-1");
      assert!(s3_creds[0].credential_id > 0);

      // Second Init must fail idempotently without rotating password.
      let second_init = exchange_uds(&uds_path, |_| {
        Ok(AdminUdsRequest::Init {
          admin_user: String::from("root"),
          password: String::from("s14-overwrite-pass"),
          engine_mask: u64::MAX,
        })
      })
      .await?;
      assert!(!second_init.ok);
      assert!(second_init.message.contains("bootstrap_completed"));

      // Anti-self-lockout: root cannot be frozen, deleted, or stripped of its last admin.
      plane.confirm_cdc_sync();
      assert!(
        plane
          .set_suspended(TenantId::ROOT, TenantId::ROOT, true)
          .await
          .is_err()
      );
      assert!(
        plane
          .delete_tenant(TenantId::ROOT, TenantId::ROOT, false)
          .await
          .is_err()
      );
      assert!(
        plane
          .delete_tenant(TenantId::ROOT, TenantId::ROOT, true)
          .await
          .is_err()
      );
      let root_caller = AuthSession {
        tenant_id: TenantId::ROOT,
        principal_id: PrincipalId::new(1).ok_or_else(|| message("root pid"))?,
        engine_id: EngineId::PG,
        cap_mask: CapMask::ALL,
        trigger_ctx: TriggerCtx::new(0),
        is_system: false,
      };
      assert!(
        plane.disable_principal(&root_caller, 1).await.is_err(),
        "must refuse disabling the last active root admin"
      );

      // RecoverRoot without a configured node private key must be rejected.
      let no_key_rec = exchange_uds(&no_key_uds_path, |ch| {
        let sig = sign_recover_request(
          NODE_KEY_BYTES,
          &ch.nonce,
          ch.ts_ms,
          "root",
          "s14-nokey-pass",
        )
        .map_err(|err| err.to_string())?;
        Ok(AdminUdsRequest::RecoverRoot {
          nonce: ch.nonce,
          ts_ms: ch.ts_ms,
          admin_user: String::from("root"),
          new_password: String::from("s14-nokey-pass"),
          signature: sig,
        })
      })
      .await?;
      assert!(!no_key_rec.ok);
      assert!(
        no_key_rec
          .message
          .contains("node private key path is not configured"),
        "unexpected no-key message: {}",
        no_key_rec.message
      );

      // Wrong signature must be rejected on RecoverRoot.
      let bad_rec = exchange_uds(&uds_path, |ch| {
        Ok(AdminUdsRequest::RecoverRoot {
          nonce: ch.nonce,
          ts_ms: ch.ts_ms,
          admin_user: String::from("root"),
          new_password: String::from("s14-bad-pass"),
          signature: [0x55; 32],
        })
      })
      .await?;
      assert!(!bad_rec.ok);

      // Valid node-key signature rotates root credential.
      let ok_rec = exchange_uds(&uds_path, |ch| {
        let sig = sign_recover_request(
          NODE_KEY_BYTES,
          &ch.nonce,
          ch.ts_ms,
          "root",
          "s14-recovered-pass-2",
        )
        .map_err(|err| err.to_string())?;
        Ok(AdminUdsRequest::RecoverRoot {
          nonce: ch.nonce,
          ts_ms: ch.ts_ms,
          admin_user: String::from("root"),
          new_password: String::from("s14-recovered-pass-2"),
          signature: sig,
        })
      })
      .await?;
      assert!(ok_rec.ok, "recover failed: {}", ok_rec.message);
      assert!(
        ok_rec.message.contains("rotated root credential"),
        "unexpected recover audit message: {}",
        ok_rec.message
      );

      plane.confirm_cdc_sync();
      let lookup = plane
        .resolve_auth(
          &EngineLoginReq {
            engine_id: EngineId::PG,
            principal_name: "root@root",
            database_name: "postgres",
            tenant_hint: None,
            sni_host: None,
            is_tls: false,
            default_tenant: Some("root"),
          },
          None,
          &abort.token(),
        )
        .await
        .map_err(|err| message(err.to_string()))?;
      assert_pg_scram_secret(&lookup.cred_li[0].secret, b"s14-recovered-pass-2")?;

      stop.trigger();
      let dl = Instant::now() + Duration::from_secs(5);
      while (uds_path.exists() || no_key_uds_path.exists()) && Instant::now() < dl {
        sleep(Duration::from_millis(10)).await;
      }
      assert!(!uds_path.exists(), "admin UDS socket was not cleaned up");
      assert!(
        !no_key_uds_path.exists(),
        "no-key admin UDS socket was not cleaned up"
      );
      Ok::<(), VerifyError>(())
    }));
    let _ = fs::remove_dir_all(&dir);
    res.map_err(|err| err.to_string())
  })
}

async fn drain_cdc_writes(
  store: &MemKvStore,
  mut cur: CdcCursor,
) -> Result<(CdcCursor, usize), VerifyError> {
  let mut cnt = 0_usize;
  loop {
    let page = store
      .poll_cdc(cur, 256, None)
      .await
      .map_err(|err| message(err.to_string()))?;
    cnt = cnt.saturating_add(page.event_li.len());
    cur = page.next_cursor;
    if !page.has_more {
      return Ok((cur, cnt));
    }
  }
}

#[test]
fn s14_deep_nested_tenant_o1_freeze_engine_mask_move_and_cascade() -> TestResult {
  run_with_stack("s14_deep_nested_tenant", || {
    let rt = mock_runtime().map_err(|err| err.to_string())?;
    rt.block_on(cold_pin(|| async {
      let (engine, cluster) = split_engine()?;
      let kv_store = cluster.store();
      let plane = engine.tenant_plane();
      plane
        .bootstrap_root(EngineMask::ALL)
        .await
        .map_err(|err| message(err.to_string()))?;

      let mut parent = TenantId::ROOT;
      let mut chain = Vec::with_capacity(12);
      for depth in 0..12_usize {
        let row = plane
          .create_tenant(
            TenantId::ROOT,
            parent,
            &format!("nest_{depth}"),
            Some(&format!("nest-{depth}")),
          )
          .await
          .map_err(|err| message(err.to_string()))?;
        let tid = TenantId::new(row.tenant_id).ok_or_else(|| message("bad nested tid"))?;
        chain.push(tid);
        parent = tid;
      }
      let top_tid = chain[0];
      let leaf_tid = *chain.last().ok_or_else(|| message("missing leaf"))?;

      let leaf_db = engine
        .ensure_database(OrgId::new(leaf_tid.get()), "leaf_db", RoleId::new(1))
        .await?;
      let leaf_role = engine
        .create_role(CreateRoleSpec::login(
          OrgId::new(leaf_tid.get()),
          leaf_db.db_id,
          "leaf_user",
          false,
          CapMask::EMPTY,
          None,
        ))
        .await?;
      let leaf_adm = engine
        .create_role(CreateRoleSpec::login(
          OrgId::new(leaf_tid.get()),
          leaf_db.db_id,
          "leaf_adm",
          true,
          CapMask::ALL,
          None,
        ))
        .await?;
      let (sib_org, _sib_db, _sib_role) = engine
        .seed("s14_sib", "sib_db", "sib_user", TimeoutCeiling::default())
        .await?;
      let sib_tid = TenantId::new(sib_org.tenant_id).ok_or_else(|| message("bad sib tid"))?;

      let auth = PgOrgAuth::new(Rc::clone(&engine), None);
      let abort = AbortSource::new();
      let leaf_caller = AuthSession {
        tenant_id: leaf_tid,
        principal_id: PrincipalId::new(leaf_adm.role_id.get())
          .ok_or_else(|| message("bad leaf admin principal id"))?,
        engine_id: EngineId::PG,
        cap_mask: CapMask::ALL,
        trigger_ctx: TriggerCtx::new(0),
        is_system: false,
      };
      let hub = EngineHub::new(PgEngineAdapter);
      let leaf_rec = plane
        .provision_resource(
          &hub,
          &ResourceArgs {
            caller: &leaf_caller,
            namespace: "default",
            engine_id: EngineId::PG,
            name: "leaf-custody",
            config: b"{}",
            password: None,
          },
        )
        .await
        .map_err(|err| message(err.to_string()))?;
      let token = abort.token();
      let leaf_res =
        ResourceId::new(leaf_rec.resource_id).ok_or_else(|| message("bad leaf resource id"))?;
      let leaf_user_pid = PrincipalId::new(leaf_role.role_id.get())
        .ok_or_else(|| message("bad leaf principal id"))?;
      let sys_pid = PrincipalId::new(1).ok_or_else(|| message("bad sys principal id"))?;

      // Data-plane access is isolated by default unless parent switches to explicit system custody.
      assert!(
        !plane
          .authorize(
            &AuthSession {
              tenant_id: top_tid,
              principal_id: sys_pid,
              engine_id: EngineId::PG,
              cap_mask: CapMask::ALL,
              trigger_ctx: TriggerCtx::new(0),
              is_system: false,
            },
            leaf_res,
            CapMask::ALL,
            None,
            &token,
          )
          .await
          .map_err(|err| message(err.to_string()))?,
        "non-system parent session must remain isolated from descendant resource"
      );
      assert!(
        !plane
          .authorize(
            &AuthSession {
              tenant_id: leaf_tid,
              principal_id: leaf_user_pid,
              engine_id: EngineId::PG,
              cap_mask: CapMask::ALL,
              trigger_ctx: TriggerCtx::new(0),
              is_system: false,
            },
            leaf_res,
            CapMask::ALL,
            None,
            &token,
          )
          .await
          .map_err(|err| message(err.to_string()))?,
        "ungranted descendant principal must not access resource"
      );
      assert!(
        plane
          .authorize(
            &AuthSession {
              tenant_id: top_tid,
              principal_id: sys_pid,
              engine_id: EngineId::PG,
              cap_mask: CapMask::ALL,
              trigger_ctx: TriggerCtx::new(0),
              is_system: true,
            },
            leaf_res,
            CapMask::ALL,
            None,
            &token,
          )
          .await
          .map_err(|err| message(err.to_string()))?,
        "explicit parent system custody delegation must allow descendant access"
      );
      assert!(
        !plane
          .authorize(
            &AuthSession {
              tenant_id: sib_tid,
              principal_id: sys_pid,
              engine_id: EngineId::PG,
              cap_mask: CapMask::ALL,
              trigger_ctx: TriggerCtx::new(0),
              is_system: true,
            },
            leaf_res,
            CapMask::ALL,
            None,
            &token,
          )
          .await
          .map_err(|err| message(err.to_string()))?,
        "unrelated sibling system custody must stay isolated"
      );
      let leaf_req = EngineLoginReq {
        engine_id: EngineId::PG,
        principal_name: "leaf_user",
        database_name: "leaf_db",
        tenant_hint: Some("nest-11"),
        sni_host: None,
        is_tls: false,
        default_tenant: None,
      };
      let sib_req = EngineLoginReq {
        engine_id: EngineId::PG,
        principal_name: "sib_user",
        database_name: "sib_db",
        tenant_hint: Some("s14_sib"),
        sni_host: None,
        is_tls: false,
        default_tenant: None,
      };

      assert!(
        auth
          .resolve_auth(&leaf_req, None, &abort.token())
          .await
          .is_ok(),
        "leaf login must succeed before parent freeze"
      );

      // Single-row O(1) freeze on top ancestor immediately blocks depth-12 leaf login with 1 KV write.
      let (cur, _) = drain_cdc_writes(&kv_store, CdcCursor::ZERO).await?;
      plane
        .set_suspended(TenantId::ROOT, top_tid, true)
        .await
        .map_err(|err| message(err.to_string()))?;
      let (cur, freeze_writes) = drain_cdc_writes(&kv_store, cur).await?;
      assert_eq!(
        freeze_writes, 1,
        "parent freeze must write exactly 1 KV row"
      );
      match auth.resolve_auth(&leaf_req, None, &abort.token()).await {
        Err(err) => assert_eq!(err, TenantErr::GateBlocked),
        Ok(_) => return Err(message("frozen ancestor must block depth-12 leaf login")),
      }
      assert!(
        auth
          .resolve_auth(&sib_req, None, &abort.token())
          .await
          .is_ok(),
        "sibling tenant must stay unaffected"
      );

      plane
        .set_suspended(TenantId::ROOT, top_tid, false)
        .await
        .map_err(|err| message(err.to_string()))?;
      let (cur, unfreeze_writes) = drain_cdc_writes(&kv_store, cur).await?;
      assert_eq!(
        unfreeze_writes, 1,
        "parent unfreeze must write exactly 1 KV row"
      );
      assert!(
        auth
          .resolve_auth(&leaf_req, None, &abort.token())
          .await
          .is_ok()
      );

      // Single-row O(1) engine_mask toggle propagates down all 12 levels with 1 KV write.
      plane
        .mutate_tenant(TenantId::ROOT, top_tid, |m| {
          m.engine_mask = EngineMask::EMPTY.raw();
        })
        .await
        .map_err(|err| message(err.to_string()))?;
      let (cur, mask_off_writes) = drain_cdc_writes(&kv_store, cur).await?;
      assert_eq!(
        mask_off_writes, 1,
        "engine_mask disable must write exactly 1 KV row"
      );
      match auth.resolve_auth(&leaf_req, None, &abort.token()).await {
        Err(err) => assert_eq!(err, TenantErr::GateBlocked),
        Ok(_) => return Err(message("disabled engine_mask on parent must block leaf")),
      }
      plane
        .mutate_tenant(TenantId::ROOT, top_tid, |m| {
          m.engine_mask = EngineMask::ALL.raw();
        })
        .await
        .map_err(|err| message(err.to_string()))?;
      let (_, mask_on_writes) = drain_cdc_writes(&kv_store, cur).await?;
      assert_eq!(
        mask_on_writes, 1,
        "engine_mask restore must write exactly 1 KV row"
      );

      // Cross-parent move and non-cascade delete of non-empty subtree must be rejected.
      assert!(
        plane
          .move_tenant(TenantId::ROOT, chain[1], sib_tid)
          .await
          .is_err()
      );
      assert!(
        plane
          .delete_tenant(TenantId::ROOT, top_tid, false)
          .await
          .is_err()
      );

      // Cascade deletion retires all 12 levels while leaving sibling intact.
      assert!(
        !plane
          .delete_tenant(TenantId::ROOT, top_tid, true)
          .await
          .map_err(|err| message(err.to_string()))?
      );
      let steps = plane
        .drain_retire_with_hub(&hub)
        .await
        .map_err(|err| message(err.to_string()))?;
      assert!(steps >= 12);
      for tid in chain {
        assert!(
          plane
            .load_tenant(tid)
            .await
            .map_err(|err| message(err.to_string()))?
            .is_none()
        );
      }
      assert!(
        plane
          .load_tenant(sib_tid)
          .await
          .map_err(|err| message(err.to_string()))?
          .is_some()
      );
      Ok::<(), VerifyError>(())
    }))
    .map_err(|err| err.to_string())
  })
}
