//! Connection authentication, credential verification, and reader lease pinning.

use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, ValkeyDbHead};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{
  ApiTokenVerifyReq, CapMask, TenantPlaneSpi, VALKEY_READ, VALKEY_SCRIPT, VALKEY_WRITE,
};
use anydb_spi_type::{EngineId, ResourceId};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::{
  self as proto, CmdArgLi, CoreCmd, Error, RespVersion, put_bulk, put_error, put_integer,
  put_map_len, put_noauth, put_noproto, put_ok,
};
use hio_buf::LocalBufMut;

use super::{ConnCtx, Login, Policy};
use crate::{
  Access, ScanCursors, Session,
  cmd::client::{ClientMeta, prepare_hello_name},
  pubsub::PubSubScope,
  replica::{Checkpoint, ReaderBoard, ReaderPin},
  tracking::{KeyScope, ResourceScope},
  tx::TxState,
};

pub(super) fn session_head(session: &Session) -> ValkeyDbHead {
  ValkeyDbHead::new(
    session.org,
    session.generation,
    if session.access.replica {
      VALKEY_SPACE_ROTATION
    } else {
      VALKEY_SPACE_IDENTITY
    },
    session.db,
  )
}

pub(super) fn pubsub_scope(session: &Session) -> PubSubScope {
  PubSubScope::new(session.org.get(), session.resource.get())
}

pub(super) fn resource_scope(session: &Session) -> ResourceScope {
  ResourceScope::from_ids(session.org, session.resource)
}

pub(super) async fn verify<P: TenantPlaneSpi, K: KvStore>(
  plane: &P,
  store: &K,
  resource: ResourceId,
  token: &str,
  secure: bool,
) -> Option<(Session, Option<String>)> {
  let principal = plane
    .verify_api_token(ApiTokenVerifyReq {
      token,
      engine_id: EngineId::VALKEY,
      required_cap: CapMask::EMPTY,
      require_root_cluster_admin: false,
      resource_id: Some(resource),
    })
    .await
    .ok()?;
  let gate = plane.load_gate(principal.tenant_id).await.ok()?;
  if (gate.require_tls && !secure) || gate.blocks_engine(EngineId::VALKEY) {
    return None;
  }
  let binding = plane.valkey_binding(&principal).await.ok()?;
  if binding.resource != resource {
    return None;
  }
  let org = OrgId::new(principal.tenant_id.get());
  let (generation, source) = if let Some((host, port)) = &binding.upstream {
    let source = format!("{host}:{port}");
    let generation = Checkpoint::load_for(store, org, resource.get(), &source)
      .await
      .ok()??
      .generation;
    (generation, Some(source))
  } else {
    let base = ValkeyDbHead::new(org, resource.get(), VALKEY_SPACE_IDENTITY, binding.db);
    let resolved = crate::resolve_db_head(store, base, resource.get())
      .await
      .ok()?;
    (resolved.org_gen, None)
  };
  let mask = binding.mask;
  let session = Session {
    org,
    resource: DatabaseId::new(resource.get()),
    user: UserId::new(principal.principal_id.get()),
    generation,
    db: binding.db,
    access: Access {
      prefix: binding.prefix,
      read: mask & VALKEY_READ != 0,
      write: mask & VALKEY_WRITE != 0,
      script: mask & VALKEY_SCRIPT != 0,
      replica: binding.upstream.is_some(),
    },
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  };
  Some((session, source))
}

fn build_login<P, K>(
  ctx: &ConnCtx<P, K>,
  client_id: u64,
  session: Session,
  token: String,
  source: Option<String>,
) -> Result<Login, &'static [u8]> {
  let sub = ctx
    .pubsub
    .register(pubsub_scope(&session), &session.access.prefix)
    .map_err(|_| b"ERR max number of pubsub clients reached".as_slice())?;
  let key_scope = KeyScope::from_head(session_head(&session));
  let tracking = ctx
    .tracking
    .register_with_id(
      client_id,
      resource_scope(&session),
      key_scope,
      &session.access,
    )
    .map_err(|_| b"ERR max number of tracking clients reached".as_slice())?;
  Ok(Login {
    session,
    token,
    checked: Instant::now(),
    source,
    pin: None,
    cursors: ScanCursors::new(),
    tx: TxState::new(),
    sub,
    tracking,
  })
}

pub(super) async fn control<P: TenantPlaneSpi, K: KvStore>(
  ctx: &ConnCtx<P, K>,
  login: &mut Option<Login>,
  client: &mut ClientMeta,
  cmd: &CmdArgLi<'_>,
  out: &mut LocalBufMut,
  policy: Policy,
) -> proto::Result<()> {
  let name = cmd.name().unwrap_or_default();
  if !name.eq_ignore_ascii_case(b"AUTH") && !name.eq_ignore_ascii_case(b"HELLO") {
    put_noauth(out)?;
    return Ok(());
  }
  if policy.require_tls && !policy.secure {
    *login = None;
    client.reset_for_reauth();
    put_noauth(out)?;
    return Ok(());
  }
  let parsed = cmd.parse_core();
  let (credentials, hello, setname) = match parsed {
    Ok(CoreCmd::Auth(args)) => (Some((args.user.unwrap_or_default(), args.pass)), None, None),
    Ok(CoreCmd::Hello(args)) => (
      args.auth.map(|a| (a.user, a.pass)),
      Some(args.version),
      args.setname,
    ),
    Err(Error::ProtoVersion) => {
      *login = None;
      client.reset_for_reauth();
      put_noproto(out)?;
      return Ok(());
    }
    _ => {
      *login = None;
      client.reset_for_reauth();
      put_error(out, b"ERR syntax error")?;
      return Ok(());
    }
  };
  let prepared_name = match prepare_hello_name(setname) {
    Ok(name) => name,
    Err(err) => {
      put_error(out, err.wire_bytes())?;
      return Ok(());
    }
  };
  if let Some((user, pass)) = credentials {
    // Drop the previous login first so its tracking handle releases client_id
    // before the new resource registers the same authoritative id.
    *login = None;
    client.reset_for_reauth();
    let resource = str::from_utf8(user)
      .ok()
      .and_then(|s| s.parse().ok())
      .and_then(ResourceId::new);
    if let Some(resource) = resource
      && let Ok(token) = str::from_utf8(pass)
      && let Some((session, source)) =
        verify(ctx.plane.as_ref(), &ctx.kv, resource, token, policy.secure).await
    {
      match build_login(ctx, client.id(), session, token.to_owned(), source) {
        Ok(created) => {
          *login = Some(created);
          prepared_name.apply_to(client);
        }
        Err(msg) => {
          put_error(out, msg)?;
          return Ok(());
        }
      }
    } else {
      put_error(out, b"WRONGPASS invalid resource or API token")?;
      return Ok(());
    }
  }
  if let Some(version) = hello {
    let Some(active) = login else {
      put_noauth(out)?;
      return Ok(());
    };
    if credentials.is_none() {
      prepared_name.apply_to(client);
    }
    let version = version.unwrap_or(active.session.version);
    active.session.version = version;
    put_map_len(out, version, Some(3))?;
    put_bulk(out, Some(b"server"))?;
    put_bulk(out, Some(b"anydb"))?;
    put_bulk(out, Some(b"proto"))?;
    put_integer(out, if version == RespVersion::Resp3 { 3 } else { 2 })?;
    put_bulk(out, Some(b"role"))?;
    put_bulk(
      out,
      Some(if active.session.access.replica {
        b"replica"
      } else {
        b"master"
      }),
    )?;
  } else {
    put_ok(out)?;
  }
  Ok(())
}

/// Registers the session generation in the worker reader lease and rechecks the
/// published generation of the resource.
pub(super) async fn pin_generation<K: KvStore>(
  board: &ReaderBoard,
  kv: &K,
  session: &mut Session,
  source: Option<&str>,
) -> Option<ReaderPin> {
  let source = source?;
  for _ in 0..2 {
    let generation = session.generation;
    let pin = board
      .pin(
        kv,
        session.org,
        session.resource.get(),
        generation,
        now_ms(),
      )
      .await
      .ok()?;
    let published = Checkpoint::load_for(kv, session.org, session.resource.get(), source)
      .await
      .ok()??
      .generation;
    if published == generation {
      return Some(pin);
    }
    session.generation = published;
  }
  None
}
