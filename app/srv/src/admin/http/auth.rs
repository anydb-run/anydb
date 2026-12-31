//! Unified `adb1` API-token authentication for admin HTTP routes.

use core::{cell::RefCell, future::Future, pin::Pin};
use std::rc::Rc;

use anydb_spi_tenant::{
  ApiTokenPrincipal, ApiTokenVerifyReq, CapMask, TenantErr, TenantPlaneSpi, TenantResult,
};
use anydb_spi_type::EngineId;
use hio_http_base::vocab::StatusCode;
use hio_srv::{AttrValue, Ctx, Layer, Response, Service};

use super::{AdminState, json_error};

/// Boxed local future returned by the admin auth plane bridge.
pub(super) type AuthFut<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// Object-safe bridge from admin HTTP handlers to one tenant plane instance.
pub(super) trait AdminAuthPlane {
  fn verify_api_token<'a>(
    &'a self,
    req: ApiTokenVerifyReq<'a>,
  ) -> AuthFut<'a, TenantResult<ApiTokenPrincipal>>;
}

impl<P: TenantPlaneSpi + 'static> AdminAuthPlane for P {
  fn verify_api_token<'a>(
    &'a self,
    req: ApiTokenVerifyReq<'a>,
  ) -> AuthFut<'a, TenantResult<ApiTokenPrincipal>> {
    Box::pin(TenantPlaneSpi::verify_api_token(self, req))
  }
}

/// Shared handle to the tenant plane installed in [`AdminState`].
pub(super) type AdminAuthPlaneRef = Rc<dyn AdminAuthPlane>;

/// Installable slot holding the tenant plane used by admin HTTP authentication.
#[derive(Clone)]
pub(crate) struct AdminAuthPlaneSlot {
  inner: Rc<RefCell<Option<AdminAuthPlaneRef>>>,
}

impl AdminAuthPlaneSlot {
  pub(super) fn new() -> Self {
    Self {
      inner: Rc::new(RefCell::new(None)),
    }
  }

  /// Installs `plane` into this slot, replacing any previously attached plane.
  pub(crate) fn install<P: TenantPlaneSpi + 'static>(&self, plane: Rc<P>) {
    let plane: AdminAuthPlaneRef = plane;
    *self.inner.borrow_mut() = Some(plane);
  }

  pub(super) fn get(&self) -> Option<AdminAuthPlaneRef> {
    self.inner.borrow().clone()
  }
}

/// Request context attribute carrying the authenticated tenant identifier.
pub(super) const ATTR_TENANT_ID: &str = "auth.tenant_id";
/// Request context attribute carrying the authenticated principal identifier.
pub(super) const ATTR_PRINCIPAL_ID: &str = "auth.principal_id";
/// Request context attribute carrying the authenticating credential identifier.
pub(super) const ATTR_CREDENTIAL_ID: &str = "auth.credential_id";
/// Request context attribute carrying the effective capability bitmask.
pub(super) const ATTR_EFFECTIVE_CAP: &str = "auth.effective_cap";
/// Request context attribute carrying the authenticating token engine mask.
pub(super) const ATTR_ENGINE_MASK: &str = "auth.engine_mask";
/// Request context attribute carrying the authenticating token resource scope.
pub(super) const ATTR_RESOURCE_ID: &str = "auth.resource_id";
/// Request context attribute marking a root-tenant cluster administrator.
pub(super) const ATTR_ROOT_CLUSTER_ADMIN: &str = "auth.root_cluster_admin";

/// Capability and engine requirements declared by one protected admin route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RouteAuth {
  /// Engine whose tenant gate and token scope must allow the route.
  pub(super) engine_id: EngineId,
  /// Capability bits required by the route.
  pub(super) required_cap: CapMask,
  /// Whether only a root-tenant cluster administrator may proceed.
  pub(super) require_root_cluster_admin: bool,
}

impl RouteAuth {
  const fn tenant_admin(engine_id: EngineId) -> Self {
    Self {
      engine_id,
      required_cap: CapMask::TENANT_ADMIN,
      require_root_cluster_admin: false,
    }
  }

  const fn root_cluster_admin(engine_id: EngineId) -> Self {
    Self {
      engine_id,
      required_cap: CapMask::CLUSTER_ADMIN,
      require_root_cluster_admin: true,
    }
  }
}

/// Declares the authentication requirement of one admin request path.
pub(super) fn route_auth(path: &str) -> Option<RouteAuth> {
  if path.starts_with("/api/v1/obj/pool/") {
    return Some(RouteAuth::root_cluster_admin(EngineId::S3));
  }
  if path.starts_with("/api/v1/witness/") {
    return Some(RouteAuth::root_cluster_admin(EngineId::SYS));
  }
  match path {
    "/api/v1/point-stats/reset" => Some(RouteAuth::root_cluster_admin(EngineId::SYS)),
    "/api/v1/worker/deploy" | "/api/v1/worker/secret" => {
      Some(RouteAuth::tenant_admin(EngineId::WORKER))
    }
    _ => None,
  }
}

/// Extracts the raw bearer token from an `Authorization` header value.
pub(super) fn parse_bearer_header(header: Option<&str>) -> Option<&str> {
  let (scheme, token) = header?.split_once(' ')?;
  if !scheme.eq_ignore_ascii_case("Bearer") || token.is_empty() || token.contains(' ') {
    return None;
  }
  Some(token)
}

/// Returns the authenticated tenant identifier stored on `ctx`.
pub(crate) fn ctx_tenant_id(ctx: &Ctx<AdminState>) -> Option<u64> {
  attr_u64(ctx, ATTR_TENANT_ID)
}

/// Returns whether `ctx` belongs to a root-tenant cluster administrator.
pub(crate) fn ctx_is_root_cluster_admin(ctx: &Ctx<AdminState>) -> bool {
  ctx
    .attr(ATTR_ROOT_CLUSTER_ADMIN)
    .is_some_and(|value| matches!(value, AttrValue::Bool(true)))
}

fn attr_u64(ctx: &Ctx<AdminState>, name: &str) -> Option<u64> {
  match ctx.attr(name)? {
    AttrValue::Uint(value) => Some(*value),
    AttrValue::Text(value) => value.parse().ok(),
    _ => None,
  }
}

/// Per-route `adb1` API-token authentication layer.
#[derive(Clone, Copy)]
pub(super) struct AdminRouteAuthLayer;

impl Default for AdminRouteAuthLayer {
  fn default() -> Self {
    Self
  }
}

/// Service produced by [`AdminRouteAuthLayer`].
pub(super) struct AdminRouteAuthSvc<C> {
  inner: C,
}

impl<C> Layer<C> for AdminRouteAuthLayer {
  type Service = AdminRouteAuthSvc<C>;

  fn wrap(&self, inner: C) -> Self::Service {
    AdminRouteAuthSvc { inner }
  }
}

fn status_for_tenant_err(err: &TenantErr) -> StatusCode {
  match err {
    TenantErr::PermissionDenied | TenantErr::GateBlocked => StatusCode::FORBIDDEN,
    TenantErr::InvalidCredential | TenantErr::InvalidId(_) | TenantErr::InvalidArgument(_) => {
      StatusCode::UNAUTHORIZED
    }
    TenantErr::Unavailable(_) | TenantErr::Timeout => StatusCode::SERVICE_UNAVAILABLE,
    _ => StatusCode::INTERNAL_SERVER_ERROR,
  }
}

impl<C: Service<AdminState>> Service<AdminState> for AdminRouteAuthSvc<C> {
  async fn call(&self, mut ctx: Ctx<AdminState>) -> Response {
    let Some(route) = route_auth(ctx.path()) else {
      return self.inner.call(ctx).await;
    };
    let Some(plane) = ctx.state().auth_plane.get() else {
      return json_error(StatusCode::SERVICE_UNAVAILABLE, "auth plane unavailable");
    };
    let Some(token) = parse_bearer_header(ctx.header("authorization")) else {
      return Response::new(StatusCode::UNAUTHORIZED).header("www-authenticate", "Bearer");
    };
    let verify = plane
      .verify_api_token(ApiTokenVerifyReq {
        token,
        engine_id: route.engine_id,
        required_cap: route.required_cap,
        require_root_cluster_admin: route.require_root_cluster_admin,
        resource_id: None,
      })
      .await;
    let principal = match verify {
      Ok(principal) => principal,
      Err(err) => {
        let status = status_for_tenant_err(&err);
        let mut resp = json_error(status, "unauthorized");
        if status == StatusCode::UNAUTHORIZED {
          resp = resp.header("www-authenticate", "Bearer");
        }
        return resp;
      }
    };
    let is_root_cluster =
      principal.tenant_id.is_root() && principal.effective_cap.contains(CapMask::CLUSTER_ADMIN);
    ctx.set_attr(ATTR_TENANT_ID, AttrValue::Uint(principal.tenant_id.get()));
    ctx.set_attr(
      ATTR_PRINCIPAL_ID,
      AttrValue::Uint(principal.principal_id.get()),
    );
    ctx.set_attr(ATTR_CREDENTIAL_ID, AttrValue::Uint(principal.credential_id));
    ctx.set_attr(
      ATTR_EFFECTIVE_CAP,
      AttrValue::Uint(principal.effective_cap.raw()),
    );
    ctx.set_attr(
      ATTR_ENGINE_MASK,
      AttrValue::Uint(principal.engine_mask.raw()),
    );
    if let Some(resource_id) = principal.resource_id {
      ctx.set_attr(ATTR_RESOURCE_ID, AttrValue::Uint(resource_id.get()));
    }
    ctx.set_attr(ATTR_ROOT_CLUSTER_ADMIN, AttrValue::Bool(is_root_cluster));
    self.inner.call(ctx).await
  }
}
