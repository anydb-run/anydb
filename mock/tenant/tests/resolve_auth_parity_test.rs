use core::fmt::Display;
use std::{future::Future, rc::Rc, time::Duration};

use anydb_mock_tenant::{MockTenantPlane, conformance};
use anydb_spi_tenant::{CapMask, EngineAuthSpi, EngineLoginReq, Error};
use anydb_spi_type::{DatabaseId, EngineId, PrincipalId, TenantId};
use hio_exec::Executor;
use hio_sync::AbortSource;
use hio_trait::{IoDriver, IoResult, RemoteWake};

#[derive(Clone)]
struct NoopWake;

impl RemoteWake for NoopWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

struct NoopDriver;

impl IoDriver for NoopDriver {
  type Wake = NoopWake;

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, _timeout: Option<Duration>) -> IoResult<usize> {
    Ok(0)
  }

  fn local_wake(&self) -> Self::Wake {
    NoopWake
  }
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let exec = Executor::new(Rc::new(NoopDriver));
  exec.block_on(fut)
}

fn tid(raw: u64) -> Result<TenantId, Box<str>> {
  TenantId::new(raw).ok_or_else(|| Box::<str>::from("expected non-zero tenant id"))
}

fn pid(raw: u64) -> Result<PrincipalId, Box<str>> {
  PrincipalId::new(raw).ok_or_else(|| Box::<str>::from("expected non-zero principal id"))
}

fn err_str(err: impl Display) -> Box<str> {
  err.to_string().into_boxed_str()
}

#[test]
fn resolve_auth_aligns_disabled_root_fallback_and_unregistered_db() -> Result<(), Box<str>> {
  block_on(async {
    let plane = MockTenantPlane::new();
    let org_tid = tid(10)?;
    let root_user = pid(1)?;
    let org_user = pid(2)?;
    let disabled_user = pid(3)?;

    plane
      .add_tenant(org_tid, TenantId::ROOT, "acme")
      .map_err(err_str)?;
    plane
      .add_principal(TenantId::ROOT, root_user, "root_alice", CapMask::ALL, false)
      .map_err(err_str)?;
    plane
      .add_principal(org_tid, org_user, "alice", CapMask::ALL, false)
      .map_err(err_str)?;
    plane
      .add_principal(org_tid, disabled_user, "locked", CapMask::ALL, false)
      .map_err(err_str)?;
    plane
      .set_principal_enabled(org_tid, disabled_user, false)
      .map_err(err_str)?;
    plane
      .add_database(org_tid, EngineId::PG, DatabaseId::new(7), "appdb")
      .map_err(err_str)?;

    let abort = AbortSource::new();
    let tok = abort.token();

    // Missing tenant name falls back to TenantId::ROOT.
    let root_login = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "root_alice",
      database_name: "any_unregistered_db",
      tenant_hint: None,
      sni_host: None,
      is_tls: true,
      default_tenant: None,
    };
    let root_lookup = plane
      .resolve_auth(&root_login, None, &tok)
      .await
      .map_err(err_str)?;
    assert_eq!(root_lookup.identity.tenant_id, TenantId::ROOT);
    assert_eq!(root_lookup.identity.tenant_name.as_ref(), "root");
    assert_eq!(root_lookup.identity.db_id, DatabaseId::new(0));
    assert_eq!(root_lookup.identity.db_name.as_ref(), "any_unregistered_db");

    // Registered database preserves its DatabaseId while unregistered names still pass through.
    let registered_db_login = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "alice@acme",
      database_name: "appdb",
      tenant_hint: None,
      sni_host: None,
      is_tls: true,
      default_tenant: None,
    };
    let registered_lookup = plane
      .resolve_auth(&registered_db_login, None, &tok)
      .await
      .map_err(err_str)?;
    assert_eq!(registered_lookup.identity.db_id, DatabaseId::new(7));

    let unregistered_db_login = EngineLoginReq {
      database_name: "ephemeral_db",
      ..registered_db_login
    };
    let unreg_lookup = plane
      .resolve_auth(&unregistered_db_login, None, &tok)
      .await
      .map_err(err_str)?;
    assert_eq!(unreg_lookup.identity.tenant_id, org_tid);
    assert_eq!(unreg_lookup.identity.db_id, DatabaseId::new(0));
    assert_eq!(unreg_lookup.identity.db_name.as_ref(), "ephemeral_db");

    // Disabled principal returns PermissionDenied, and re-enabling restores access.
    let disabled_login = EngineLoginReq {
      principal_name: "locked@acme",
      ..registered_db_login
    };
    assert_eq!(
      plane.resolve_auth(&disabled_login, None, &tok).await,
      Err(Error::PermissionDenied)
    );
    conformance::verify_engine_auth_semantics(
      &plane,
      &disabled_login,
      &root_login,
      &unregistered_db_login,
    )
    .await?;

    plane
      .set_principal_enabled(org_tid, disabled_user, true)
      .map_err(err_str)?;
    let reenabled = plane
      .resolve_auth(&disabled_login, None, &tok)
      .await
      .map_err(err_str)?;
    assert_eq!(reenabled.identity.principal_id, disabled_user);

    Ok(())
  })
}
