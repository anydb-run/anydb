//! Shared `0600` Unix-socket binding, frame I/O, and KV cache control handlers.

use core::{future::Future, time::Duration};
#[cfg(unix)]
use std::{
  fs::{self, Permissions},
  os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
};
use std::{
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_admin_proto::{UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, encode_uds_frame};
use anydb_net::Shutdown;
use hio::current_net_core;
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_exec::{Either, cold_pin, select, spawn_blocking, try_spawn_local_in};
use hio_net::{AcceptBackoff, retry_accept_with};
use hio_sync::{Gate, Semaphore};
use hio_trait::{IoResult, UdsDriver};

type UnixListener = hio_uds::UnixListener<hio::PlatDriver>;
type UnixStream = hio_uds::UnixStream<hio::PlatDriver>;

#[cfg(feature = "role-kv")]
use super::super::node_kv::{NodeCacheCtrl, NodeCacheStats};
use super::AdminUdsResponse;
use crate::{
  error::{Error, Result},
  server::sched::BACKGROUND_GROUP,
};

/// Maximum handshake duration per accepted admin UDS connection.
pub(super) const ADMIN_UDS_CONN_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum concurrent admin UDS connections accepted per core.
pub(super) const MAX_ADMIN_UDS_CONNS: usize = 32;

/// Serves accepted admin connections until the stop latch closes or accept fails.
///
/// Connection admission uses [`Semaphore`] permits and the shutdown gate drains
/// spawned client tasks before the socket file is removed.
pub(super) async fn run_admin_uds_listener<H, Fut>(
  listener: UnixListener,
  stop: Shutdown,
  socket_path: PathBuf,
  on_conn: H,
) where
  H: Clone + Fn(UnixStream) -> Fut + 'static,
  Fut: Future<Output = Result<()>> + 'static,
{
  let active_conns = Rc::new(Semaphore::new(MAX_ADMIN_UDS_CONNS));
  let conn_gate = Rc::new(Gate::new());
  let accept_backoff = AcceptBackoff::new();
  loop {
    match select(stop.wait(), accept_uds_step(&listener, &accept_backoff)).await {
      Either::Left(()) => break,
      Either::Right(Ok(stream)) => {
        let Ok(permit) = active_conns.try_acquire_owned(1) else {
          log::warn!("anydbd: admin uds concurrent limit ({MAX_ADMIN_UDS_CONNS}) reached");
          let _ = stream.close().await;
          continue;
        };
        let Ok(guard) = conn_gate.enter_owned() else {
          let _ = stream.close().await;
          break;
        };
        let client_sock = socket_path.clone();
        let client_stop = stop.clone();
        let client_handler = on_conn.clone();
        if let Err(err) = try_spawn_local_in(
          BACKGROUND_GROUP,
          cold_pin(move || async move {
            let _permit = permit;
            let _guard = guard;
            if let Err(err) = enforce_socket_mode_async(&client_sock).await {
              log::warn!("anydbd: admin uds permission check failed: {err}");
              let _ = stream.close().await;
              return;
            }
            match select(
              client_stop.wait(),
              hio_exec::timeout(ADMIN_UDS_CONN_TIMEOUT, client_handler(stream)),
            )
            .await
            {
              Either::Left(()) => {}
              Either::Right(Err(err)) => {
                log::debug!("anydbd: admin uds request timed out: {err}");
              }
              Either::Right(Ok(Err(err))) => {
                log::debug!("anydbd: admin uds client error: {err}");
              }
              Either::Right(Ok(Ok(()))) => {}
            }
          }),
        ) {
          log::debug!("anydbd: admin uds task spawn failed: {err}");
        }
      }
      Either::Right(Err(err)) => {
        log::debug!("anydbd: admin uds accept failed: {err}");
        break;
      }
    }
  }
  drop(listener);
  let _ = conn_gate.close().await;
  let _ = hio_fs::remove_file(&*hio::current_driver(), &socket_path).await;
}

/// Accepts one admin UDS connection while keeping the consecutive failure count.
pub async fn accept_uds_step<D: UdsDriver>(
  listener: &hio_uds::UnixListener<D>,
  accept_backoff: &AcceptBackoff,
) -> IoResult<hio_uds::UnixStream<D>> {
  loop {
    match listener.accept().await {
      Ok(stream) => {
        accept_backoff.reset();
        return Ok(stream);
      }
      Err(err) => retry_accept_with(err, accept_backoff).await?,
    }
  }
}

pub(super) async fn write_all_uds(stream: &mut UnixStream, data: Vec<u8>) -> Result<()> {
  let (res, _) = stream.write_all(data).await;
  res.map_err(|err| Error::Server(format!("admin uds write failed: {err}")))?;
  Ok(())
}

pub(super) async fn read_uds_frame(stream: &mut UnixStream) -> Result<Vec<u8>> {
  let (res, hdr_buf) = stream
    .read_exact(vec![0u8; UDS_FRAME_LEN_PREFIX_BYTE])
    .await;
  res.map_err(|err| Error::Server(format!("admin uds read failed: {err}")))?;
  let hdr: [u8; UDS_FRAME_LEN_PREFIX_BYTE] = hdr_buf
    .try_into()
    .map_err(|_| Error::Server(String::from("admin uds header length mismatch")))?;
  let len = decode_uds_frame_len(hdr).map_err(|err| Error::Invalid(err.to_string()))?;
  let (res, payload) = stream.read_exact(vec![0u8; len]).await;
  res.map_err(|err| Error::Server(format!("admin uds read failed: {err}")))?;
  Ok(payload)
}

pub(super) async fn write_response_frame(
  stream: &mut UnixStream,
  resp: &AdminUdsResponse,
) -> Result<()> {
  let out_frame = encode_uds_frame(resp)
    .map_err(|err| Error::Server(format!("response encode failed: {err}")))?;
  write_all_uds(stream, out_frame).await
}

#[cfg(unix)]
pub(super) fn check_socket_mode_sync(path: &Path) -> Result<()> {
  let meta = fs::symlink_metadata(path).map_err(|err| {
    Error::Server(format!(
      "admin socket `{}` is unavailable: {err}",
      path.display()
    ))
  })?;
  if !meta.file_type().is_socket() {
    return Err(Error::Server(format!(
      "admin endpoint `{}` is not a unix socket",
      path.display()
    )));
  }
  let mode = meta.mode() & 0o777;
  if mode != 0o600 {
    return Err(Error::Server(format!(
      "admin socket `{}` must keep 0600 permissions, got {:04o}",
      path.display(),
      mode
    )));
  }
  Ok(())
}

#[cfg(unix)]
pub(super) async fn enforce_socket_mode_async(path: &Path) -> Result<()> {
  let owned = path.to_path_buf();
  spawn_blocking(move || check_socket_mode_sync(&owned))
    .await
    .map_err(|err| Error::Server(format!("admin socket mode check failed: {err}")))?
}

#[cfg(not(unix))]
pub(super) async fn enforce_socket_mode_async(_path: &Path) -> Result<()> {
  Err(Error::Server(String::from(
    "local unix domain socket admin protocol requires a unix host",
  )))
}

#[cfg(unix)]
async fn set_socket_mode_0600_async(path: &Path) -> Result<()> {
  let owned = path.to_path_buf();
  spawn_blocking(move || {
    fs::set_permissions(&owned, Permissions::from_mode(0o600)).map_err(|err| {
      Error::Server(format!(
        "failed to chmod 0600 admin uds `{}`: {err}",
        owned.display()
      ))
    })?;
    check_socket_mode_sync(&owned)
  })
  .await
  .map_err(|err| Error::Server(format!("admin socket chmod task failed: {err}")))?
}

#[cfg(target_os = "linux")]
const MAX_UNIX_SOCKET_PATH_BYTES: usize = 107;
#[cfg(all(unix, not(target_os = "linux")))]
const MAX_UNIX_SOCKET_PATH_BYTES: usize = 103;

pub(super) async fn bind_0600_admin_uds(socket_path: &Path) -> Result<UnixListener> {
  #[cfg(unix)]
  {
    let raw_len = socket_path.as_os_str().as_encoded_bytes().len();
    if raw_len > MAX_UNIX_SOCKET_PATH_BYTES {
      return Err(Error::Invalid(format!(
        "admin uds path `{}` length {raw_len} exceeds sun_path limit {MAX_UNIX_SOCKET_PATH_BYTES}",
        socket_path.display()
      )));
    }
  }
  if let Some(parent) = socket_path.parent()
    && !parent.as_os_str().is_empty()
  {
    hio_fs::create_dir_all(&*hio::current_driver(), parent)
      .await
      .map_err(|err| {
        Error::Server(format!(
          "failed to create admin socket dir `{}`: {err}",
          parent.display()
        ))
      })?;
  }
  // The driver reclaims a stale socket only after a refused probe. A second
  // probe could mistake a denied or overloaded listener for an abandoned one.
  let listener = UnixListener::bind(current_net_core(), socket_path).map_err(|err| {
    Error::Server(format!(
      "failed to bind admin uds `{}`: {err}",
      socket_path.display()
    ))
  })?;
  #[cfg(unix)]
  if let Err(err) = set_socket_mode_0600_async(socket_path).await {
    let _ = hio_fs::remove_file(&*hio::current_driver(), socket_path).await;
    return Err(err);
  }
  Ok(listener)
}

#[cfg(feature = "role-kv")]
fn encode_cache_stats_resp(op: &str, res: Result<NodeCacheStats>) -> AdminUdsResponse {
  match res {
    Ok(stats) => match sonic_rs::to_string(&stats) {
      Ok(message) => AdminUdsResponse {
        ok: true,
        message,
        api_token: None,
      },
      Err(err) => AdminUdsResponse {
        ok: false,
        message: format!("cache stats encode failed: {err}"),
        api_token: None,
      },
    },
    Err(err) => AdminUdsResponse {
      ok: false,
      message: format!("cache {op} failed: {err}"),
      api_token: None,
    },
  }
}

#[cfg(feature = "role-kv")]
pub(super) async fn handle_cache_stats_req(cache_ctrl: Option<&NodeCacheCtrl>) -> AdminUdsResponse {
  let Some(ctrl) = cache_ctrl else {
    return AdminUdsResponse {
      ok: false,
      message: String::from("kv cache control handle is unavailable on this node"),
      api_token: None,
    };
  };
  encode_cache_stats_resp("stats", ctrl.cache_stats().await)
}

#[cfg(all(
  not(feature = "role-kv"),
  any(
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-cron",
    feature = "dns",
    feature = "mail_send"
  )
))]
pub(super) async fn handle_cache_stats_req() -> AdminUdsResponse {
  AdminUdsResponse {
    ok: false,
    message: String::from("role-kv cache control is not enabled in this build"),
    api_token: None,
  }
}

#[cfg(feature = "role-kv")]
pub(super) async fn handle_cache_resize_req(
  cache_ctrl: Option<&NodeCacheCtrl>,
  mem_max_byte: u64,
) -> AdminUdsResponse {
  let Ok(limit) = usize::try_from(mem_max_byte) else {
    return AdminUdsResponse {
      ok: false,
      message: format!("mem_max_byte `{mem_max_byte}` overflows usize"),
      api_token: None,
    };
  };
  let Some(ctrl) = cache_ctrl else {
    return AdminUdsResponse {
      ok: false,
      message: String::from("kv cache control handle is unavailable on this node"),
      api_token: None,
    };
  };
  encode_cache_stats_resp("resize", ctrl.set_mem_max_byte(limit).await)
}

#[cfg(all(
  not(feature = "role-kv"),
  any(
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-cron",
    feature = "dns",
    feature = "mail_send"
  )
))]
pub(super) async fn handle_cache_resize_req(_mem_max_byte: u64) -> AdminUdsResponse {
  AdminUdsResponse {
    ok: false,
    message: String::from("role-kv cache control is not enabled in this build"),
    api_token: None,
  }
}
