#![cfg(feature = "role-sql")]

//! U04: env-driven startup bootstrap, lingering env ignore, multi-node cold
//! start convergence, and recover-root over the `0600` admin UDS.

mod support;

use core::{fmt::Display, str::from_utf8, time::Duration};
use std::{
  env,
  error::Error as StdError,
  ffi::{OsStr, OsString},
  fs,
  os::unix::{
    fs::{FileTypeExt, PermissionsExt},
    net::SocketAddr as UnixSocketAddr,
  },
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_admin_proto::{
  AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, UDS_FRAME_LEN_PREFIX_BYTE,
  decode_uds_frame_len, decode_uds_payload, encode_uds_frame, sign_recover_request,
};
use anydb_base::{OrgId, RoleId};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_net::Shutdown;
use anydb_pg_engine::{AnyDbConfig, PgOrgAuth};
use anydb_pg_proto::{ClientExchange, ScramError, ServerExchange, ServerSecret};
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, TenantErr};
use anydb_spi_type::{EngineId, TenantId};
use anydb_srv::server::admin_uds::{
  BootGate, ensure_startup_bootstrap, ensure_startup_bootstrap_wait_with, spawn_admin_uds_task,
};
use anydb_tenant::TenantPlane;
use hio::{Runtime, current_net_core, spawn_local, uds::UnixStream};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_exec::{sleep, timeout};
use hio_sync::AbortSource;
use hio_trait::AsyncWriteRent;

const INIT_ENV_VAR_LI: [&str; 5] = [
  "ANYDB_INIT_PASSWORD_FILE",
  "ANYDB_INIT_PASSWORD",
  "ANYDB_INIT_ADMIN_PASSWORD",
  "ANYDB_INIT_USER",
  "ANYDB_INIT_ADMIN_USER",
];

const NODE_KEY_BYTES: &[u8] = b"u04-node-key-material-admin-uds";

struct InitEnvGuard {
  saved: Vec<(&'static str, Option<OsString>)>,
}

impl InitEnvGuard {
  fn capture() -> Self {
    let saved = INIT_ENV_VAR_LI
      .iter()
      .map(|name| (*name, env::var_os(name)))
      .collect();
    let guard = Self { saved };
    guard.clear();
    guard
  }

  fn clear(&self) {
    // SAFETY: this binary runs every env-mutating case sequentially on one
    // test thread, and the guard restores the original values on drop.
    unsafe {
      for name in INIT_ENV_VAR_LI {
        env::remove_var(name);
      }
    }
  }

  fn set(&self, name: &str, value: impl AsRef<OsStr>) {
    // SAFETY: this binary runs every env-mutating case sequentially on one
    // test thread, so no concurrent reader observes the intermediate value.
    unsafe {
      env::set_var(name, value);
    }
  }
}

impl Drop for InitEnvGuard {
  fn drop(&mut self) {
    // SAFETY: the guard drops at the end of the single test after all cases
    // and helper tasks finished touching these variables.
    unsafe {
      for (name, value) in &self.saved {
        match value {
          Some(val) => env::set_var(name, val),
          None => env::remove_var(name),
        }
      }
    }
  }
}

fn temp_dir(tag: &str) -> Result<PathBuf, Box<dyn StdError>> {
  let pid = process::id();
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |dur| dur.as_nanos());
  let name = format!("u04_{tag}_{pid}_{nonce:x}");
  let mut dir = env::temp_dir().join(&name);
  if UnixSocketAddr::from_pathname(dir.join("admin.sock")).is_err() {
    dir = PathBuf::from("/tmp").join(&name);
  }
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn is_0600_unix_socket(path: &Path) -> bool {
  let Ok(meta) = fs::symlink_metadata(path) else {
    return false;
  };
  meta.file_type().is_socket() && (meta.permissions().mode() & 0o777) == 0o600
}

async fn read_uds_frame(stream: &mut UnixStream) -> Result<Vec<u8>, Box<dyn StdError>> {
  let (res, hdr_buf) = stream
    .read_exact(vec![0u8; UDS_FRAME_LEN_PREFIX_BYTE])
    .await;
  res.map_err(|err| err.to_string())?;
  let hdr: [u8; UDS_FRAME_LEN_PREFIX_BYTE] = hdr_buf
    .try_into()
    .map_err(|_| "admin uds header length mismatch")?;
  let len = decode_uds_frame_len(hdr)?;
  let (res, payload) = stream.read_exact(vec![0u8; len]).await;
  res.map_err(|err| err.to_string())?;
  Ok(payload)
}

async fn send_uds_req(
  sock: &Path,
  build: impl FnOnce(AdminUdsChallenge) -> Result<AdminUdsRequest, Box<dyn StdError>>,
) -> Result<AdminUdsResponse, Box<dyn StdError>> {
  let mut stream = UnixStream::connect(current_net_core(), sock)
    .await
    .map_err(|err| err.to_string())?;
  let challenge_buf = read_uds_frame(&mut stream).await?;
  let challenge: AdminUdsChallenge = decode_uds_payload(&challenge_buf)?;
  let req = build(challenge)?;
  let frame = encode_uds_frame(&req)?;
  let (res, _) = stream.write_all(frame).await;
  res.map_err(|err| err.to_string())?;
  stream.flush().await.map_err(|err| err.to_string())?;
  let resp_buf = read_uds_frame(&mut stream).await?;
  Ok(decode_uds_payload(&resp_buf)?)
}

async fn login_secret(
  auth: &PgOrgAuth<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>,
  principal: &str,
  database: &str,
  default_tenant: Option<&str>,
) -> Result<Vec<u8>, TenantErr> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: principal,
    database_name: database,
    tenant_hint: None,
    sni_host: None,
    is_tls: false,
    default_tenant,
  };
  let lookup = auth.resolve_auth(&req, None, &abort.token()).await?;
  Ok(
    lookup
      .scram_verifier()
      .expect("bootstrapped root must have a verifier")
      .to_vec(),
  )
}

fn err_text(err: impl Display) -> String {
  err.to_string()
}

fn assert_scram_verifier_matches(
  secret: &[u8],
  username: &str,
  password: &str,
) -> Result<(), Box<dyn StdError>> {
  let verifier = from_utf8(secret).map_err(|err| err.to_string())?;
  assert!(verifier.starts_with("SCRAM-SHA-256$"), "{verifier}");
  let parsed = ServerSecret::parse(verifier).map_err(|err| err.to_string())?;
  assert_eq!(parsed.encode(), verifier);
  let mut server = ServerExchange::random(&parsed).map_err(|err| err.to_string())?;
  let mut client = ClientExchange::new(username, password).map_err(|err| err.to_string())?;
  let client_first = client.first();
  let server_first = server
    .client_first(&client_first)
    .map_err(|err| err.to_string())?;
  let client_final = client
    .final_message(&server_first)
    .map_err(|err| err.to_string())?;
  let server_final = server
    .client_final(&client_final)
    .map_err(|err| err.to_string())?;
  client
    .verify_server_final(&server_final)
    .map_err(|err| err.to_string())?;
  let mut bad_server = ServerExchange::random(&parsed).map_err(|err| err.to_string())?;
  let mut bad_client =
    ClientExchange::new(username, "wrong-password").map_err(|err| err.to_string())?;
  let bad_first = bad_server
    .client_first(&bad_client.first())
    .map_err(|err| err.to_string())?;
  let bad_final = bad_client
    .final_message(&bad_first)
    .map_err(|err| err.to_string())?;
  assert_eq!(
    bad_server.client_final(&bad_final),
    Err(ScramError::AuthFailed)
  );
  Ok(())
}

async fn run_cases(guard: &InitEnvGuard) -> Result<(bool, Vec<u8>, bool), Box<dyn StdError>> {
  let work = temp_dir("env")?;
  let pass_path = work.join("init.pass");

  let (engine, _cluster) =
    support::engine_parts(AnyDbConfig::default()).map_err(|err| err.to_string())?;
  let engine = Rc::new(engine);
  let auth = PgOrgAuth::new(Rc::clone(&engine), None);
  let plane = Rc::clone(engine.tenant_plane());

  guard.clear();
  assert!(
    !ensure_startup_bootstrap(plane.as_ref())
      .await
      .map_err(err_text)?
  );
  assert_eq!(
    login_secret(&auth, "root", "postgres", None).await,
    Err(TenantErr::InvalidCredential),
    "uninitialized cluster must reject login"
  );

  // Missing password file.
  guard.set("ANYDB_INIT_PASSWORD_FILE", work.join("missing.pass"));
  let err = ensure_startup_bootstrap(plane.as_ref())
    .await
    .expect_err("missing password file must fail");
  assert!(err.to_string().contains("read failed"), "{err}");
  assert!(!plane.is_bootstrap_completed().await.map_err(err_text)?);
  assert_eq!(
    login_secret(&auth, "root", "postgres", None).await,
    Err(TenantErr::InvalidCredential)
  );

  // Empty password file.
  fs::write(&pass_path, b" \r\n\t\n")?;
  guard.set("ANYDB_INIT_PASSWORD_FILE", &pass_path);
  let err = ensure_startup_bootstrap(plane.as_ref())
    .await
    .expect_err("empty password file must fail");
  assert!(err.to_string().contains("is empty"), "{err}");
  assert!(!plane.is_bootstrap_completed().await.map_err(err_text)?);
  assert_eq!(
    login_secret(&auth, "root", "postgres", None).await,
    Err(TenantErr::InvalidCredential)
  );

  // Invalid UTF-8 password file.
  fs::write(&pass_path, [0xff_u8, 0xfe, 0x00, 0x80])?;
  let err = ensure_startup_bootstrap(plane.as_ref())
    .await
    .expect_err("non-UTF-8 password file must fail");
  assert!(err.to_string().contains("valid UTF-8"), "{err}");
  assert!(!plane.is_bootstrap_completed().await.map_err(err_text)?);
  assert_eq!(
    login_secret(&auth, "root", "postgres", None).await,
    Err(TenantErr::InvalidCredential)
  );

  // Valid password file initializes root, opens the boot gate and allows login.
  fs::write(&pass_path, b" init-pass-1 \t\r\n")?;
  guard.set("ANYDB_INIT_USER", "root");
  guard.set("ANYDB_INIT_PASSWORD_FILE", &pass_path);
  let gate = BootGate::new(false);
  let ready = ensure_startup_bootstrap(plane.as_ref())
    .await
    .map_err(err_text)?;
  assert!(ready);
  gate.mark_ready();
  assert!(gate.is_ready());
  let stop_probe = Shutdown::new();
  assert!(gate.wait_ready(&stop_probe).await);
  assert!(plane.is_bootstrap_completed().await.map_err(err_text)?);
  let root_principal = plane
    .get_principal(TenantId::ROOT, 1)
    .await
    .map_err(err_text)?
    .ok_or("missing bootstrap root principal")?;
  assert_eq!(root_principal.name, "root");
  // Control-plane initialization provisions the account, not a PG database.
  engine
    .ensure_database(
      OrgId::new(TenantId::ROOT.get()),
      "postgres",
      RoleId::new(root_principal.principal_id),
    )
    .await?;
  let secret = login_secret(&auth, "root@root", "postgres", Some("root"))
    .await
    .map_err(|err| format!("{err:?}"))?;
  assert_ne!(secret, b" init-pass-1 \t");
  assert_scram_verifier_matches(&secret, "root", " init-pass-1 \t")?;

  // Restart bootstrap with lingering env must return Ok(true) and keep the verifier.
  fs::write(&pass_path, b"file-overwrite-pass\n")?;
  guard.set("ANYDB_INIT_PASSWORD", OsStr::new("literal-overwrite-pass"));
  assert!(
    ensure_startup_bootstrap(plane.as_ref())
      .await
      .map_err(err_text)?
  );
  assert!(
    ensure_startup_bootstrap(plane.as_ref())
      .await
      .map_err(err_text)?
  );
  let secret_after = login_secret(&auth, "root@root", "postgres", Some("root"))
    .await
    .map_err(|err| format!("{err:?}"))?;
  assert_eq!(
    secret_after, secret,
    "lingering init env must never rotate the stored credential"
  );
  assert_scram_verifier_matches(&secret_after, "root", " init-pass-1 \t")?;

  // Three cold nodes sharing one MockKvCluster converge on a single bootstrap.
  let cluster = MockKvCluster::new();
  let store = cluster
    .scoped_by_name("u04_boot")
    .map_err(|err| err.to_string())?;
  guard.clear();
  fs::write(&pass_path, b"multi-pass-1\n")?;
  guard.set("ANYDB_INIT_USER", "boot_admin");
  guard.set("ANYDB_INIT_PASSWORD_FILE", &pass_path);
  let mut boot_tasks = Vec::with_capacity(3);
  for _ in 0..3 {
    let plane = TenantPlane::new(store.clone())?;
    boot_tasks.push(spawn_local(async move {
      let budget = Duration::from_secs(20);
      ensure_startup_bootstrap_wait_with(&plane, true, budget, &Shutdown::new()).await
    }));
  }
  for (idx, task) in boot_tasks.into_iter().enumerate() {
    let ready = timeout(Duration::from_secs(30), task)
      .await
      .map_err(|_| format!("node {idx} cold-start bootstrap timed out"))?
      .map_err(|err| format!("node {idx} bootstrap task failed: {err}"))?
      .map_err(|err| format!("node {idx} bootstrap failed: {err}"))?;
    assert!(ready, "node {idx} must observe the completed bootstrap");
  }
  let converge_plane = TenantPlane::new(store).map_err(|err| err.to_string())?;
  assert!(
    converge_plane
      .is_bootstrap_completed()
      .await
      .map_err(|err| err.to_string())?
  );
  let converge_root = converge_plane
    .get_principal(TenantId::ROOT, 1)
    .await
    .map_err(|err| err.to_string())?
    .ok_or("missing converged root principal")?;
  assert_eq!(converge_root.name, "boot_admin");
  let converge_meta = converge_plane
    .load_tenant(TenantId::ROOT)
    .await
    .map_err(|err| err.to_string())?
    .ok_or("missing converged root tenant")?;
  assert_eq!(
    converge_meta.epoch, 1,
    "concurrent nodes must commit exactly one bootstrap"
  );

  // Direct ANYDB_INIT_PASSWORD bootstrap encodes a valid PG SCRAM verifier.
  guard.clear();
  let (engine_env_pw, _cluster_env_pw) =
    support::engine_parts(AnyDbConfig::default()).map_err(|err| err.to_string())?;
  let engine_env_pw = Rc::new(engine_env_pw);
  let auth_env_pw = PgOrgAuth::new(Rc::clone(&engine_env_pw), None);
  let plane_env_pw = Rc::clone(engine_env_pw.tenant_plane());
  guard.set("ANYDB_INIT_USER", "anydb");
  guard.set("ANYDB_INIT_PASSWORD", "chaos-test-pw");
  assert!(
    ensure_startup_bootstrap(plane_env_pw.as_ref())
      .await
      .map_err(err_text)?
  );
  engine_env_pw
    .ensure_database(OrgId::new(TenantId::ROOT.get()), "postgres", RoleId::new(1))
    .await?;
  let env_pw_secret = login_secret(&auth_env_pw, "anydb@root", "postgres", Some("root"))
    .await
    .map_err(|err| format!("{err:?}"))?;
  assert_scram_verifier_matches(&env_pw_secret, "anydb", "chaos-test-pw")?;

  // Uninitialized cluster rejects login until initialized, and recover-root
  // over the 0600 admin UDS verifies the node-key signature.
  guard.clear();
  let (engine2, _cluster2) =
    support::engine_parts(AnyDbConfig::default()).map_err(|err| err.to_string())?;
  let engine2 = Rc::new(engine2);
  let auth2 = PgOrgAuth::new(Rc::clone(&engine2), None);
  let plane2 = Rc::clone(engine2.tenant_plane());
  assert_eq!(
    login_secret(&auth2, "root", "postgres", None).await,
    Err(TenantErr::InvalidCredential)
  );

  let uds_dir = temp_dir("uds")?;
  let uds_path = uds_dir.join("admin.sock");
  let key_path = uds_dir.join("node.key");
  fs::write(&key_path, NODE_KEY_BYTES)?;
  fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))?;
  let gate2 = BootGate::new(false);
  let stop2 = Shutdown::new();
  spawn_admin_uds_task(
    Rc::clone(&plane2),
    uds_path.clone(),
    Some(key_path.clone()),
    gate2.clone(),
    &stop2,
  )
  .await
  .map_err(|err| err.to_string())?;
  assert!(
    is_0600_unix_socket(&uds_path),
    "admin UDS must be bound with 0600 permissions"
  );

  let pre_recover = send_uds_req(&uds_path, |ch| {
    let sig = sign_recover_request(NODE_KEY_BYTES, &ch.nonce, ch.ts_ms, "root", "early-pass")
      .map_err(|err| err.to_string())?;
    Ok(AdminUdsRequest::RecoverRoot {
      nonce: ch.nonce,
      ts_ms: ch.ts_ms,
      admin_user: String::from("root"),
      new_password: String::from("early-pass"),
      signature: sig,
    })
  })
  .await?;
  assert!(!pre_recover.ok);
  assert!(
    pre_recover.message.contains("not initialized"),
    "{}",
    pre_recover.message
  );

  let init_resp = send_uds_req(&uds_path, |_| {
    Ok(AdminUdsRequest::Init {
      admin_user: String::from("root"),
      password: String::from("uds-init-pass"),
      engine_mask: u64::MAX,
    })
  })
  .await?;
  assert!(init_resp.ok, "init failed: {}", init_resp.message);
  engine2
    .ensure_database(OrgId::new(TenantId::ROOT.get()), "postgres", RoleId::new(1))
    .await?;

  let bad_recover = send_uds_req(&uds_path, |ch| {
    Ok(AdminUdsRequest::RecoverRoot {
      nonce: ch.nonce,
      ts_ms: ch.ts_ms,
      admin_user: String::from("root"),
      new_password: String::from("uds-bad-pass"),
      signature: [0x55; 32],
    })
  })
  .await?;
  assert!(!bad_recover.ok);
  assert!(
    bad_recover
      .message
      .contains("invalid node private key signature"),
    "{}",
    bad_recover.message
  );

  let good_recover = send_uds_req(&uds_path, |ch| {
    let sig = sign_recover_request(
      NODE_KEY_BYTES,
      &ch.nonce,
      ch.ts_ms,
      "root",
      "uds-recovered-pass",
    )
    .map_err(|err| err.to_string())?;
    Ok(AdminUdsRequest::RecoverRoot {
      nonce: ch.nonce,
      ts_ms: ch.ts_ms,
      admin_user: String::from("root"),
      new_password: String::from("uds-recovered-pass"),
      signature: sig,
    })
  })
  .await?;
  assert!(
    good_recover.ok,
    "recover-root failed: {}",
    good_recover.message
  );
  let secret = login_secret(&auth2, "root@root", "postgres", Some("root"))
    .await
    .map_err(|err| format!("{err:?}"))?;
  let verifier = from_utf8(&secret).map_err(|err| err.to_string())?;
  assert!(verifier.starts_with("SCRAM-SHA-256$"));
  assert_eq!(
    ServerSecret::parse(verifier)
      .map_err(|err| err.to_string())?
      .encode(),
    verifier
  );

  stop2.trigger();
  let deadline = Instant::now() + Duration::from_secs(5);
  while uds_path.exists() && Instant::now() < deadline {
    sleep(Duration::from_millis(10)).await;
  }
  assert!(!uds_path.exists(), "admin UDS socket was not cleaned up");
  let _ = fs::remove_dir_all(&uds_dir);
  let _ = fs::remove_dir_all(&work);
  Ok((good_recover.ok, secret, uds_path.exists()))
}

#[test]
fn u04_bootstrap_env_guard_lingering_ignore_multi_node_and_recover_root()
-> Result<(), Box<dyn StdError>> {
  let guard = InitEnvGuard::capture();
  let rt = Runtime::new()?;
  let (recovered, secret, uds_exists) = rt.block_on(Box::pin(run_cases(&guard)))?;
  assert!(recovered);
  let verifier = from_utf8(&secret)?;
  assert!(verifier.starts_with("SCRAM-SHA-256$"));
  assert!(!uds_exists);
  Ok(())
}
