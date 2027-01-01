//! Startup bootstrap gate and local `0600` Unix-socket admin handler.
//!
//! Serves `init` (atomic 5-item root bootstrap) and `recover-root`
//! (challenge/HMAC-SHA256 node-key signed root password reset) matching
//! `anydb_cli`'s local UDS protocol.

mod bootstrap;
#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
mod uds_io;
#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
pub(super) mod witness;
pub use anydb_admin_proto::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse};
#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
use anydb_net::Shutdown;
#[cfg(feature = "mail_send")]
pub use bootstrap::AdminMailInitCfg;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
pub use bootstrap::tenant_boot::{
  ensure_startup_bootstrap, ensure_startup_bootstrap_wait, ensure_startup_bootstrap_wait_with,
  spawn_bootstrap_poll_watcher,
};
pub use bootstrap::{BootGate, verify_recover_signature};

#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
#[doc(hidden)]
pub use self::uds_io::accept_uds_step;
#[cfg(feature = "role-kv")]
use crate::server::node_kv::NodeCacheCtrl;
#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
use crate::server::node_witness::WitnessCtrlTx;
#[cfg(feature = "role-sql")]
use crate::server::pg::PgAuthInvalCtrl;

/// Shared control handles and stop signal forwarded into admin UDS listeners.
#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
pub(in crate::server) struct AdminUdsCtrl<'a> {
  pub stop: &'a Shutdown,
  pub witness_tx: Option<WitnessCtrlTx>,
  #[cfg(feature = "role-kv")]
  pub cache_ctrl: Option<NodeCacheCtrl>,
  #[cfg(feature = "role-sql")]
  pub pg_auth_inval: Option<PgAuthInvalCtrl>,
}

#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
mod tenant_uds {
  #[cfg(feature = "role-sql")]
  use core::result::Result as CoreResult;
  use core::time::Duration;
  use std::{
    path::{Path, PathBuf},
    rc::Rc,
  };

  use anydb_admin_proto::{
    ADMIN_CHALLENGE_NONCE_LEN, current_epoch_ms, decode_uds_payload, encode_uds_frame,
    random_challenge_nonce,
  };
  #[cfg(feature = "role-sql")]
  use anydb_base::OrgId;
  use anydb_net::Shutdown;
  use anydb_spi_kv::KvStore;
  #[cfg(feature = "mail_send")]
  use anydb_spi_obj::ObjStore;
  #[cfg(feature = "role-sql")]
  use anydb_spi_tenant::{ApiTokenListReq, ApiTokenRevokeReq};
  #[cfg(feature = "role-sql")]
  use anydb_spi_type::{EngineId, PrincipalId};
  use anydb_spi_type::{EngineMask, TenantId};
  use anydb_tenant::TenantPlane;
  use hio_exec::{cold_pin, try_spawn_local_in};
  use hio_trait::Shutdown as IoShutdown;

  type UnixStream = hio_uds::UnixStream<hio::PlatDriver>;

  #[cfg(feature = "role-kv")]
  use super::super::node_kv::NodeCacheCtrl;
  #[cfg(feature = "role-sql")]
  use super::PgAuthInvalCtrl;
  #[cfg(feature = "role-sql")]
  use super::bootstrap::tenant_boot::encode_pg_verifier;
  #[cfg(feature = "mail_send")]
  use super::bootstrap::{AdminMailInitCfg, tenant_boot::MailPostInit};
  use super::{
    super::{bootstrap::WorkerHandle, sched::BACKGROUND_GROUP},
    AdminUdsChallenge, AdminUdsCtrl, AdminUdsRequest, AdminUdsResponse, BootGate,
    bootstrap::tenant_boot::{
      InitOutcome, NoPostInit, PostInitHook, init_cluster_bounded, issue_root_api_token_bounded,
      load_node_private_key,
    },
    uds_io::{
      bind_0600_admin_uds, handle_cache_resize_req, handle_cache_stats_req, read_uds_frame,
      run_admin_uds_listener, write_all_uds, write_response_frame,
    },
    verify_recover_signature,
  };
  use crate::{
    error::{Error, Result},
    server::node_witness::WitnessCtrlTx,
  };

  #[cfg(feature = "role-sql")]
  async fn revoke_root_api_tokens<B: KvStore + Clone>(
    plane: &TenantPlane<B>,
  ) -> CoreResult<(), String> {
    let caller_principal_id =
      PrincipalId::new(1).ok_or_else(|| String::from("root principal identifier is invalid"))?;
    let info_li = plane
      .list_api_tokens(ApiTokenListReq {
        tenant_id: TenantId::ROOT,
        caller_principal_id,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(caller_principal_id),
      })
      .await
      .map_err(|err| err.to_string())?;
    for info in info_li {
      if !info.enabled {
        continue;
      }
      plane
        .revoke_api_token(ApiTokenRevokeReq {
          tenant_id: TenantId::ROOT,
          caller_principal_id,
          caller_scope: None,
          caller_engine_mask: None,
          caller_resource_id: None,
          credential_id: info.credential_id,
        })
        .await
        .map_err(|err| err.to_string())?;
    }
    Ok(())
  }

  struct AdminClientCtx<'a, B: KvStore, P> {
    plane: &'a TenantPlane<B>,
    node_key_path: Option<&'a Path>,
    gate: &'a BootGate,
    post_init: &'a P,
    witness_tx: Option<&'a WitnessCtrlTx>,
    #[cfg(feature = "role-kv")]
    cache_ctrl: Option<&'a NodeCacheCtrl>,
    #[cfg(feature = "role-sql")]
    pg_auth_inval: Option<&'a PgAuthInvalCtrl>,
  }

  fn fail_resp(message: impl Into<String>) -> (AdminUdsResponse, bool) {
    (
      AdminUdsResponse {
        ok: false,
        message: message.into(),
        api_token: None,
      },
      false,
    )
  }

  async fn process_admin_request<B: KvStore + Clone, P: PostInitHook>(
    ctx: AdminClientCtx<'_, B, P>,
    expected_nonce: [u8; ADMIN_CHALLENGE_NONCE_LEN],
    expected_ts_ms: u64,
    req: AdminUdsRequest,
  ) -> (AdminUdsResponse, bool) {
    let AdminClientCtx {
      plane,
      node_key_path,
      gate: _,
      post_init,
      witness_tx,
      #[cfg(feature = "role-kv")]
      cache_ctrl,
      #[cfg(feature = "role-sql")]
      pg_auth_inval,
    } = ctx;
    match req {
      AdminUdsRequest::Init {
        admin_user,
        password,
        engine_mask,
      } => {
        if admin_user.is_empty() || password.is_empty() {
          return fail_resp("admin_user and password must be non-empty");
        }
        if let Err(err) = post_init.validate() {
          return fail_resp(err.to_string());
        }
        match init_cluster_bounded(
          plane,
          &admin_user,
          password.as_bytes(),
          EngineMask::from_raw(engine_mask),
          Duration::from_millis(30_000),
        )
        .await
        {
          InitOutcome::Initialized(message) => {
            let now_ms = match current_epoch_ms() {
              Ok(ms) => ms,
              Err(err) => {
                return fail_resp(format!(
                  "cluster initialized but system clock unavailable: {err}"
                ));
              }
            };
            if let Err(err) = post_init.run(now_ms).await {
              return fail_resp(format!(
                "cluster initialized but root mail base init failed: {err}"
              ));
            }
            let api_token = match issue_root_api_token_bounded(
              plane,
              EngineMask::from_raw(engine_mask),
              "bootstrap",
              Duration::from_millis(30_000),
            )
            .await
            {
              Ok(token) => token,
              Err(err) => {
                return fail_resp(format!(
                  "cluster initialized but root api token issuance failed: {err}; run `anydb recover-root` to issue a new root api token"
                ));
              }
            };
            (
              AdminUdsResponse {
                ok: true,
                message,
                api_token: Some(api_token),
              },
              true,
            )
          }
          InitOutcome::AlreadyInitialized => {
            let now_ms = match current_epoch_ms() {
              Ok(ms) => ms,
              Err(err) => {
                return fail_resp(format!(
                  "cluster initialized but system clock unavailable: {err}"
                ));
              }
            };
            match post_init.run(now_ms).await {
              Err(err) => fail_resp(format!(
                "cluster initialized but root mail base init failed: {err}"
              )),
              Ok(true) => (
                AdminUdsResponse {
                  ok: true,
                  message: String::from("completed pending root mail base initialization"),
                  api_token: None,
                },
                true,
              ),
              Ok(false) => (
                AdminUdsResponse {
                  ok: false,
                  message: String::from("cluster already initialized (bootstrap_completed)"),
                  api_token: None,
                },
                true,
              ),
            }
          }
          InitOutcome::Failed(message) => fail_resp(message),
        }
      }
      AdminUdsRequest::RecoverRoot {
        nonce,
        ts_ms,
        admin_user,
        new_password,
        signature,
      } => {
        if admin_user.is_empty() || new_password.is_empty() {
          log::warn!("anydbd audit: recover-root rejected empty principal or password");
          return fail_resp("admin_user and new_password must be non-empty");
        }
        match plane.is_bootstrap_completed().await {
          Ok(true) => {}
          Ok(false) => {
            log::warn!(
              "anydbd audit: recover-root rejected for `{admin_user}` before cluster initialization"
            );
            return fail_resp("cluster is not initialized yet");
          }
          Err(err) => {
            log::warn!(
              "anydbd audit: recover-root bootstrap check failed for `{admin_user}`: {err}"
            );
            return fail_resp(format!("bootstrap status check failed: {err}"));
          }
        }
        let Some(key_path) = node_key_path else {
          log::warn!("anydbd audit: recover-root rejected without configured node private key");
          return fail_resp("node private key path is not configured");
        };
        let node_key = match load_node_private_key(key_path).await {
          Ok(key) => key,
          Err(err) => {
            log::warn!("anydbd audit: recover-root failed reading node key: {err}");
            return fail_resp(err.to_string());
          }
        };
        let valid_nonce = nonce == expected_nonce && ts_ms == expected_ts_ms;
        let valid_sig = match verify_recover_signature(
          &node_key,
          &nonce,
          ts_ms,
          &admin_user,
          &new_password,
          &signature,
        ) {
          Ok(valid) => valid,
          Err(err) => {
            log::warn!(
              "anydbd audit: recover-root signature verification error for `{admin_user}`: {err}"
            );
            return fail_resp(format!("signature verification error: {err}"));
          }
        };
        if !valid_nonce || !valid_sig {
          log::warn!(
            "anydbd audit: recover-root rejected invalid node-key signature for `{admin_user}`"
          );
          return fail_resp("invalid node private key signature");
        }
        match plane.get_principal(TenantId::ROOT, 1).await {
          Ok(Some(root)) if root.name == admin_user => {}
          Ok(Some(_)) | Ok(None) => {
            log::warn!("anydbd audit: recover-root rejected unknown root principal `{admin_user}`");
            return fail_resp(format!("unknown root admin principal `{admin_user}`"));
          }
          Err(err) => {
            log::warn!(
              "anydbd audit: recover-root principal check failed for `{admin_user}`: {err}"
            );
            return fail_resp(format!("failed to verify root principal: {err}"));
          }
        }
        #[cfg(feature = "role-sql")]
        {
          let pg_verifier = match encode_pg_verifier(new_password.as_bytes()) {
            Ok(verifier) => verifier,
            Err(message) => {
              log::warn!(
                "anydbd audit: recover-root credential encode failed for `{admin_user}`: {message}"
              );
              return fail_resp(message);
            }
          };
          match plane
            .reset_root_credential(EngineId::PG, 1, &pg_verifier)
            .await
          {
            Ok(()) => {
              log::warn!(
                "anydbd audit: recover-root rotated root credential for `{admin_user}` at ts_ms={ts_ms}"
              );
              if let Err(err) = revoke_root_api_tokens(plane).await {
                return fail_resp(format!(
                  "root credential rotated but api token revocation failed: {err}"
                ));
              }
              let api_token = match issue_root_api_token_bounded(
                plane,
                EngineMask::ALL,
                "recover-root",
                Duration::from_millis(30_000),
              )
              .await
              {
                Ok(token) => token,
                Err(err) => {
                  return fail_resp(format!(
                    "root credential rotated but api token issuance failed: {err}"
                  ));
                }
              };
              if let Some(ctrl) = pg_auth_inval
                && let Err(err) = ctrl
                  .invalidate_org_auth(OrgId::new(TenantId::ROOT.get()))
                  .await
              {
                return fail_resp(format!(
                  "root credential rotated but pg auth cache invalidation failed: {err}"
                ));
              }
              (
                AdminUdsResponse {
                  ok: true,
                  message: format!("rotated root credential for `{admin_user}`"),
                  api_token: Some(api_token),
                },
                false,
              )
            }
            Err(err) => {
              log::warn!(
                "anydbd audit: recover-root storage update failed for `{admin_user}`: {err}"
              );
              fail_resp(format!("recover-root failed: {err}"))
            }
          }
        }
        #[cfg(not(feature = "role-sql"))]
        {
          // Never persist raw plaintext password bytes when the PG verifier encoder is absent.
          log::warn!(
            "anydbd audit: recover-root rejected for `{admin_user}`: PG verifier builder requires `role-sql`"
          );
          fail_resp("recover-root requires `role-sql` feature to encode PostgreSQL credentials")
        }
      }
      AdminUdsRequest::CacheStats => {
        #[cfg(feature = "role-kv")]
        let resp = handle_cache_stats_req(cache_ctrl).await;
        #[cfg(not(feature = "role-kv"))]
        let resp = handle_cache_stats_req().await;
        (resp, false)
      }
      AdminUdsRequest::CacheResize { mem_max_byte } => {
        #[cfg(feature = "role-kv")]
        let resp = handle_cache_resize_req(cache_ctrl, mem_max_byte).await;
        #[cfg(not(feature = "role-kv"))]
        let resp = handle_cache_resize_req(mem_max_byte).await;
        (resp, false)
      }
      other @ (AdminUdsRequest::WitnessStatus
      | AdminUdsRequest::WitnessAddCandidate { .. }
      | AdminUdsRequest::WitnessBeginReconfig { .. }
      | AdminUdsRequest::WitnessAddCandidateEndpoints { .. }
      | AdminUdsRequest::WitnessBeginReconfigEndpoints { .. }) => (
        super::witness::handle_witness_request(witness_tx, other).await,
        false,
      ),
    }
  }

  async fn handle_uds_client<B: KvStore + Clone, P: PostInitHook>(
    mut stream: UnixStream,
    ctx: AdminClientCtx<'_, B, P>,
  ) -> Result<()> {
    let nonce = random_challenge_nonce().map_err(|err| Error::Server(err.to_string()))?;
    let ts_ms = current_epoch_ms().map_err(|err| Error::Server(err.to_string()))?;
    let challenge = AdminUdsChallenge { nonce, ts_ms };
    let ch_frame = encode_uds_frame(&challenge)
      .map_err(|err| Error::Server(format!("challenge encode failed: {err}")))?;
    write_all_uds(&mut stream, ch_frame).await?;

    let req_buf = read_uds_frame(&mut stream).await?;
    let gate = ctx.gate.clone();
    let (init_guard, resp, should_mark_ready) =
      match decode_uds_payload::<AdminUdsRequest>(&req_buf) {
        Ok(req) => {
          let init_guard =
            matches!(&req, AdminUdsRequest::Init { .. }).then(|| gate.begin_local_init());
          let (resp, should_mark_ready) = process_admin_request(ctx, nonce, ts_ms, req).await;
          (init_guard, resp, should_mark_ready)
        }
        Err(err) => (
          None,
          AdminUdsResponse {
            ok: false,
            message: format!("invalid admin request: {err}"),
            api_token: None,
          },
          false,
        ),
      };
    let write_res = write_response_frame(&mut stream, &resp).await;
    if should_mark_ready {
      gate.mark_ready();
    }
    drop(init_guard);
    if write_res.is_ok() {
      let _ = stream.shutdown(IoShutdown::Both).await;
    }
    let _ = stream.close().await;
    write_res?;
    Ok(())
  }

  /// Binds the strict `0600` local admin Unix socket and serves `init` and `recover-root`.
  pub async fn spawn_admin_uds_task<B: KvStore + Clone + 'static>(
    plane: Rc<TenantPlane<B>>,
    socket_path: PathBuf,
    node_key_path: Option<PathBuf>,
    gate: BootGate,
    stop: &Shutdown,
  ) -> Result<()> {
    start_admin_uds_task(
      plane,
      socket_path,
      node_key_path,
      gate,
      AdminUdsCtrl {
        stop,
        witness_tx: None,
        #[cfg(feature = "role-kv")]
        cache_ctrl: None,
        #[cfg(feature = "role-sql")]
        pg_auth_inval: None,
      },
    )
    .await
    .map(drop)
  }

  /// Returns the listener task so the caller can wait for socket cleanup.
  pub(in crate::server) async fn start_admin_uds_task<B: KvStore + Clone + 'static>(
    plane: Rc<TenantPlane<B>>,
    socket_path: PathBuf,
    node_key_path: Option<PathBuf>,
    gate: BootGate,
    ctrl: AdminUdsCtrl<'_>,
  ) -> Result<WorkerHandle> {
    spawn_admin_uds_inner(
      plane,
      AdminUdsOpts {
        socket_path,
        node_key_path,
        gate,
        post_init: NoPostInit,
        witness_tx: ctrl.witness_tx,
        #[cfg(feature = "role-kv")]
        cache_ctrl: ctrl.cache_ctrl,
        #[cfg(feature = "role-sql")]
        pg_auth_inval: ctrl.pg_auth_inval,
      },
      ctrl.stop,
    )
    .await
  }

  /// Binds the strict `0600` local admin Unix socket with optional root `mail_cname_base` init (`ML10`).
  #[cfg(feature = "mail_send")]
  pub async fn spawn_admin_uds_task_with_mail<
    B: KvStore + Clone + 'static,
    O: ObjStore + Clone + 'static,
  >(
    plane: Rc<TenantPlane<B>>,
    socket_path: PathBuf,
    node_key_path: Option<PathBuf>,
    gate: BootGate,
    stop: &Shutdown,
    mail_init: AdminMailInitCfg<O>,
  ) -> Result<()> {
    start_admin_uds_task_with_mail(
      plane,
      socket_path,
      node_key_path,
      gate,
      mail_init,
      AdminUdsCtrl {
        stop,
        witness_tx: None,
        #[cfg(feature = "role-kv")]
        cache_ctrl: None,
        #[cfg(feature = "role-sql")]
        pg_auth_inval: None,
      },
    )
    .await
    .map(drop)
  }

  /// Returns the listener task so the caller can wait for socket cleanup.
  #[cfg(feature = "mail_send")]
  pub(in crate::server) async fn start_admin_uds_task_with_mail<
    B: KvStore + Clone + 'static,
    O: ObjStore + Clone + 'static,
  >(
    plane: Rc<TenantPlane<B>>,
    socket_path: PathBuf,
    node_key_path: Option<PathBuf>,
    gate: BootGate,
    mail_init: AdminMailInitCfg<O>,
    ctrl: AdminUdsCtrl<'_>,
  ) -> Result<WorkerHandle> {
    let post_init = MailPostInit {
      backend: plane.store().clone(),
      cfg: mail_init,
    };
    spawn_admin_uds_inner(
      plane,
      AdminUdsOpts {
        socket_path,
        node_key_path,
        gate,
        post_init,
        witness_tx: ctrl.witness_tx,
        #[cfg(feature = "role-kv")]
        cache_ctrl: ctrl.cache_ctrl,
        #[cfg(feature = "role-sql")]
        pg_auth_inval: ctrl.pg_auth_inval,
      },
      ctrl.stop,
    )
    .await
  }

  struct AdminUdsOpts<P> {
    socket_path: PathBuf,
    node_key_path: Option<PathBuf>,
    gate: BootGate,
    post_init: P,
    witness_tx: Option<WitnessCtrlTx>,
    #[cfg(feature = "role-kv")]
    cache_ctrl: Option<NodeCacheCtrl>,
    #[cfg(feature = "role-sql")]
    pg_auth_inval: Option<PgAuthInvalCtrl>,
  }

  async fn spawn_admin_uds_inner<
    B: KvStore + Clone + 'static,
    P: PostInitHook + Clone + 'static,
  >(
    plane: Rc<TenantPlane<B>>,
    opts: AdminUdsOpts<P>,
    stop: &Shutdown,
  ) -> Result<WorkerHandle> {
    let AdminUdsOpts {
      socket_path,
      node_key_path,
      gate,
      post_init,
      witness_tx,
      #[cfg(feature = "role-kv")]
      cache_ctrl,
      #[cfg(feature = "role-sql")]
      pg_auth_inval,
    } = opts;
    let listener = bind_0600_admin_uds(&socket_path).await?;
    let cleanup_path = socket_path.clone();
    let task_stop = stop.clone();
    let admin_handler = move |stream| {
      let client_plane = Rc::clone(&plane);
      let client_key = node_key_path.clone();
      let client_gate = gate.clone();
      let client_post_init = post_init.clone();
      let client_witness_tx = witness_tx.clone();
      #[cfg(feature = "role-kv")]
      let client_cache_ctrl = cache_ctrl.clone();
      #[cfg(feature = "role-sql")]
      let client_pg_auth_inval = pg_auth_inval.clone();
      async move {
        handle_uds_client(
          stream,
          AdminClientCtx {
            plane: &client_plane,
            node_key_path: client_key.as_deref(),
            gate: &client_gate,
            post_init: &client_post_init,
            witness_tx: client_witness_tx.as_ref(),
            #[cfg(feature = "role-kv")]
            cache_ctrl: client_cache_ctrl.as_ref(),
            #[cfg(feature = "role-sql")]
            pg_auth_inval: client_pg_auth_inval.as_ref(),
          },
        )
        .await
      }
    };
    match try_spawn_local_in(
      BACKGROUND_GROUP,
      cold_pin(move || async move {
        run_admin_uds_listener(listener, task_stop, socket_path, admin_handler).await;
      }),
    ) {
      Ok(handle) => Ok(handle),
      Err(err) => {
        let _ = hio_fs::remove_file(&*hio::current_driver(), &cleanup_path).await;
        Err(Error::Server(format!(
          "failed to spawn admin uds task: {err}"
        )))
      }
    }
  }
}

#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
pub use self::tenant_uds::spawn_admin_uds_task;
#[cfg(feature = "mail_send")]
pub use self::tenant_uds::spawn_admin_uds_task_with_mail;
#[cfg(all(feature = "role-sql", not(feature = "mail_send")))]
pub(super) use self::tenant_uds::start_admin_uds_task;
#[cfg(all(feature = "role-sql", feature = "mail_send"))]
pub(super) use self::tenant_uds::start_admin_uds_task_with_mail;
#[cfg(feature = "role-consensus")]
pub(super) use self::witness::start_witness_admin_uds_task;
