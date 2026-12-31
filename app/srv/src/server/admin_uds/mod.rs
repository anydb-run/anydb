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
use crate::server::node_witness::WitnessCtrlTx;

/// Shared control handles and stop signal forwarded into admin UDS listeners.
pub(in crate::server) struct AdminUdsCtrl<'a> {
  pub stop: &'a Shutdown,
  pub witness_tx: Option<WitnessCtrlTx>,
  #[cfg(feature = "role-kv")]
  pub cache_ctrl: Option<NodeCacheCtrl>,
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
  use core::{result::Result as CoreResult, time::Duration};
  use std::{
    path::{Path, PathBuf},
    rc::Rc,
  };

  use anydb_admin_proto::{
    ADMIN_CHALLENGE_NONCE_LEN, current_epoch_ms, decode_uds_payload, encode_uds_frame,
    random_challenge_nonce,
  };
  use anydb_net::Shutdown;
  use anydb_spi_kv::KvStore;
  #[cfg(feature = "mail_send")]
  use anydb_spi_obj::ObjStore;
  use anydb_spi_tenant::{
    ApiTokenIssueReq, ApiTokenListReq, ApiTokenRevokeReq, CAP_CLUSTER_ADMIN, CAP_TENANT_ADMIN,
    CapMask,
  };
  use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
  use anydb_tenant::TenantPlane;
  use hio_exec::try_spawn_local_in;
  use hio_trait::Shutdown as IoShutdown;

  type UnixStream = hio_uds::UnixStream<hio::PlatDriver>;

  #[cfg(feature = "role-kv")]
  use super::super::node_kv::NodeCacheCtrl;
  #[cfg(feature = "role-sql")]
  use super::bootstrap::tenant_boot::encode_pg_verifier;
  #[cfg(feature = "mail_send")]
  use super::bootstrap::{AdminMailInitCfg, tenant_boot::MailPostInit};
  use super::{
    super::{bootstrap::WorkerHandle, sched::BACKGROUND_GROUP},
    AdminUdsChallenge, AdminUdsCtrl, AdminUdsRequest, AdminUdsResponse, BootGate,
    bootstrap::tenant_boot::{
      InitOutcome, NoPostInit, PostInitHook, init_cluster_bounded, load_node_private_key,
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

  async fn issue_root_api_token<B: KvStore + Clone>(
    plane: &TenantPlane<B>,
    engine_mask: EngineMask,
    label: &str,
  ) -> CoreResult<String, String> {
    let caller_principal_id =
      PrincipalId::new(1).ok_or_else(|| String::from("root principal identifier is invalid"))?;
    let cap_mask = CapMask::from_raw(CAP_CLUSTER_ADMIN | CAP_TENANT_ADMIN);
    let issued = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: TenantId::ROOT,
        caller_principal_id,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(caller_principal_id),
        label,
        engine_mask,
        cap_mask,
        resource_id: None,
        expires_ms: None,
      })
      .await
      .map_err(|err| err.to_string())?;
    Ok(issued.token)
  }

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

  struct AdminChallengeCtx<'a, B: KvStore, P> {
    plane: &'a TenantPlane<B>,
    node_key_path: Option<&'a Path>,
    gate: &'a BootGate,
    post_init: &'a P,
    witness_tx: Option<&'a WitnessCtrlTx>,
    #[cfg(feature = "role-kv")]
    cache_ctrl: Option<&'a NodeCacheCtrl>,
    expected_nonce: [u8; ADMIN_CHALLENGE_NONCE_LEN],
    expected_ts_ms: u64,
  }

  async fn process_admin_request<B: KvStore + Clone, P: PostInitHook>(
    ctx: AdminChallengeCtx<'_, B, P>,
    req: AdminUdsRequest,
  ) -> AdminUdsResponse {
    let AdminChallengeCtx {
      plane,
      node_key_path,
      gate,
      post_init,
      witness_tx,
      #[cfg(feature = "role-kv")]
      cache_ctrl,
      expected_nonce,
      expected_ts_ms,
    } = ctx;
    match req {
      AdminUdsRequest::Init {
        admin_user,
        password,
        engine_mask,
      } => {
        if admin_user.is_empty() || password.is_empty() {
          return AdminUdsResponse {
            ok: false,
            message: String::from("admin_user and password must be non-empty"),
            api_token: None,
          };
        }
        if let Err(err) = post_init.validate() {
          return AdminUdsResponse {
            ok: false,
            message: err.to_string(),
            api_token: None,
          };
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
              Err(_) => expected_ts_ms,
            };
            if let Err(err) = post_init.run(now_ms).await {
              return AdminUdsResponse {
                ok: false,
                message: format!("cluster initialized but root mail base init failed: {err}"),
                api_token: None,
              };
            }
            let api_token = match issue_root_api_token(
              plane,
              EngineMask::from_raw(engine_mask),
              "bootstrap",
            )
            .await
            {
              Ok(token) => token,
              Err(err) => {
                return AdminUdsResponse {
                  ok: false,
                  message: format!(
                    "cluster initialized but root api token issuance failed: {err}; run `anydb recover-root` to issue a new root api token"
                  ),
                  api_token: None,
                };
              }
            };
            gate.mark_ready();
            AdminUdsResponse {
              ok: true,
              message,
              api_token: Some(api_token),
            }
          }
          InitOutcome::AlreadyInitialized => {
            let now_ms = match current_epoch_ms() {
              Ok(ms) => ms,
              Err(_) => expected_ts_ms,
            };
            match post_init.run(now_ms).await {
              Err(err) => AdminUdsResponse {
                ok: false,
                message: format!("cluster initialized but root mail base init failed: {err}"),
                api_token: None,
              },
              Ok(true) => {
                gate.mark_ready();
                AdminUdsResponse {
                  ok: true,
                  message: String::from("completed pending root mail base initialization"),
                  api_token: None,
                }
              }
              Ok(false) => {
                gate.mark_ready();
                AdminUdsResponse {
                  ok: false,
                  message: String::from("cluster already initialized (bootstrap_completed)"),
                  api_token: None,
                }
              }
            }
          }
          InitOutcome::Failed(message) => AdminUdsResponse {
            ok: false,
            message,
            api_token: None,
          },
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
          return AdminUdsResponse {
            ok: false,
            message: String::from("admin_user and new_password must be non-empty"),
            api_token: None,
          };
        }
        match plane.is_bootstrap_completed().await {
          Ok(true) => {}
          Ok(false) => {
            log::warn!(
              "anydbd audit: recover-root rejected for `{admin_user}` before cluster initialization"
            );
            return AdminUdsResponse {
              ok: false,
              message: String::from("cluster is not initialized yet"),
              api_token: None,
            };
          }
          Err(err) => {
            log::warn!(
              "anydbd audit: recover-root bootstrap check failed for `{admin_user}`: {err}"
            );
            return AdminUdsResponse {
              ok: false,
              message: format!("bootstrap status check failed: {err}"),
              api_token: None,
            };
          }
        }
        let Some(key_path) = node_key_path else {
          log::warn!("anydbd audit: recover-root rejected without configured node private key");
          return AdminUdsResponse {
            ok: false,
            message: String::from("node private key path is not configured"),
            api_token: None,
          };
        };
        let node_key = match load_node_private_key(key_path).await {
          Ok(key) => key,
          Err(err) => {
            log::warn!("anydbd audit: recover-root failed reading node key: {err}");
            return AdminUdsResponse {
              ok: false,
              message: err.to_string(),
              api_token: None,
            };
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
            return AdminUdsResponse {
              ok: false,
              message: format!("signature verification error: {err}"),
              api_token: None,
            };
          }
        };
        if !valid_nonce || !valid_sig {
          log::warn!(
            "anydbd audit: recover-root rejected invalid node-key signature for `{admin_user}`"
          );
          return AdminUdsResponse {
            ok: false,
            message: String::from("invalid node private key signature"),
            api_token: None,
          };
        }
        match plane.get_principal(TenantId::ROOT, 1).await {
          Ok(Some(root)) if root.name == admin_user => {}
          Ok(Some(_)) | Ok(None) => {
            log::warn!("anydbd audit: recover-root rejected unknown root principal `{admin_user}`");
            return AdminUdsResponse {
              ok: false,
              message: format!("unknown root admin principal `{admin_user}`"),
              api_token: None,
            };
          }
          Err(err) => {
            log::warn!(
              "anydbd audit: recover-root principal check failed for `{admin_user}`: {err}"
            );
            return AdminUdsResponse {
              ok: false,
              message: format!("failed to verify root principal: {err}"),
              api_token: None,
            };
          }
        }
        #[cfg(feature = "role-sql")]
        let pg_verifier: Option<Vec<u8>> = match encode_pg_verifier(new_password.as_bytes()) {
          Ok(verifier) => Some(verifier),
          Err(message) => {
            log::warn!(
              "anydbd audit: recover-root credential encode failed for `{admin_user}`: {message}"
            );
            return AdminUdsResponse {
              ok: false,
              message,
              api_token: None,
            };
          }
        };
        #[cfg(not(feature = "role-sql"))]
        let pg_verifier: Option<Vec<u8>> = None;
        let verifier = pg_verifier.as_deref().unwrap_or(new_password.as_bytes());
        match plane.reset_root_credential(EngineId::PG, 1, verifier).await {
          Ok(()) => {
            log::warn!(
              "anydbd audit: recover-root rotated root credential for `{admin_user}` at ts_ms={ts_ms}"
            );
            if let Err(err) = revoke_root_api_tokens(plane).await {
              return AdminUdsResponse {
                ok: false,
                message: format!("root credential rotated but api token revocation failed: {err}"),
                api_token: None,
              };
            }
            let api_token = match issue_root_api_token(plane, EngineMask::ALL, "recover-root").await
            {
              Ok(token) => token,
              Err(err) => {
                return AdminUdsResponse {
                  ok: false,
                  message: format!("root credential rotated but api token issuance failed: {err}"),
                  api_token: None,
                };
              }
            };
            AdminUdsResponse {
              ok: true,
              message: format!("rotated root credential for `{admin_user}`"),
              api_token: Some(api_token),
            }
          }
          Err(err) => {
            log::warn!(
              "anydbd audit: recover-root storage update failed for `{admin_user}`: {err}"
            );
            AdminUdsResponse {
              ok: false,
              message: format!("recover-root failed: {err}"),
              api_token: None,
            }
          }
        }
      }
      AdminUdsRequest::CacheStats => {
        #[cfg(feature = "role-kv")]
        {
          handle_cache_stats_req(cache_ctrl).await
        }
        #[cfg(not(feature = "role-kv"))]
        {
          handle_cache_stats_req().await
        }
      }
      AdminUdsRequest::CacheResize { mem_max_byte } => {
        #[cfg(feature = "role-kv")]
        {
          handle_cache_resize_req(cache_ctrl, mem_max_byte).await
        }
        #[cfg(not(feature = "role-kv"))]
        {
          handle_cache_resize_req(mem_max_byte).await
        }
      }
      other @ (AdminUdsRequest::WitnessStatus
      | AdminUdsRequest::WitnessAddCandidate { .. }
      | AdminUdsRequest::WitnessBeginReconfig { .. }) => {
        super::witness::handle_witness_request(witness_tx, other).await
      }
    }
  }

  async fn handle_uds_client<B: KvStore + Clone, P: PostInitHook>(
    mut stream: UnixStream,
    plane: &TenantPlane<B>,
    node_key_path: Option<&Path>,
    gate: &BootGate,
    post_init: &P,
    witness_tx: Option<&WitnessCtrlTx>,
    #[cfg(feature = "role-kv")] cache_ctrl: Option<&NodeCacheCtrl>,
  ) -> Result<()> {
    let nonce = random_challenge_nonce().map_err(|err| Error::Server(err.to_string()))?;
    let ts_ms = current_epoch_ms().map_err(|err| Error::Server(err.to_string()))?;
    let challenge = AdminUdsChallenge { nonce, ts_ms };
    let ch_frame = encode_uds_frame(&challenge)
      .map_err(|err| Error::Server(format!("challenge encode failed: {err}")))?;
    write_all_uds(&mut stream, ch_frame).await?;

    let req_buf = read_uds_frame(&mut stream).await?;
    let resp = match decode_uds_payload::<AdminUdsRequest>(&req_buf) {
      Ok(req) => {
        process_admin_request(
          AdminChallengeCtx {
            plane,
            node_key_path,
            gate,
            post_init,
            witness_tx,
            #[cfg(feature = "role-kv")]
            cache_ctrl,
            expected_nonce: nonce,
            expected_ts_ms: ts_ms,
          },
          req,
        )
        .await
      }
      Err(err) => AdminUdsResponse {
        ok: false,
        message: format!("invalid admin request: {err}"),
        api_token: None,
      },
    };
    write_response_frame(&mut stream, &resp).await?;
    let _ = stream.shutdown(IoShutdown::Both).await;
    let _ = stream.close().await;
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
      async move {
        handle_uds_client(
          stream,
          &client_plane,
          client_key.as_deref(),
          &client_gate,
          &client_post_init,
          client_witness_tx.as_ref(),
          #[cfg(feature = "role-kv")]
          client_cache_ctrl.as_ref(),
        )
        .await
      }
    };
    match try_spawn_local_in(BACKGROUND_GROUP, async move {
      run_admin_uds_listener(listener, task_stop, socket_path, admin_handler).await;
    }) {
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
#[cfg(all(
  not(feature = "mail_send"),
  any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-cron",
    feature = "dns"
  )
))]
pub(super) use self::tenant_uds::start_admin_uds_task;
#[cfg(feature = "mail_send")]
pub(super) use self::tenant_uds::start_admin_uds_task_with_mail;
#[cfg(feature = "role-consensus")]
pub(super) use self::witness::start_witness_admin_uds_task;
