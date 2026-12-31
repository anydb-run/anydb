//! Object-pool admin control-plane endpoints for expansion, drain, and drive state.

#[cfg(feature = "role-obj")]
mod enabled {
  use anydb_spi_type::PoolId;
  use hio_http_base::vocab::StatusCode;
  use hio_srv::{Ctx, Response};
  use serde::{Deserialize, Serialize};

  use super::super::{AdminState, json_error, json_serialize};
  use crate::server::{
    node_obj::{ClusterPoolSpec, EcRebalanceSnapshot, LocalPoolSpec, PoolControlPlane},
    stat::local_obj_pool_control,
  };

  #[derive(Deserialize)]
  #[serde(untagged)]
  enum ExpandPoolSpec {
    Cluster(ClusterPoolSpec),
    Local(LocalPoolSpec),
  }

  #[derive(Deserialize)]
  struct PoolDrainReq {
    pool_id: u32,
  }

  #[derive(Deserialize)]
  struct PoolWeightReq {
    pool_id: u32,
    weight: u32,
  }

  #[derive(Deserialize)]
  struct PoolDriveReq {
    endpoint: String,
    online: bool,
  }

  #[derive(Serialize)]
  struct PoolGenerationReply {
    ok: bool,
    generation: u64,
  }

  #[derive(Serialize)]
  struct PoolDriveReply {
    ok: bool,
    toggled: bool,
    generation: u64,
  }

  #[derive(Serialize)]
  struct PoolPreflightReply {
    ok: bool,
  }

  #[derive(Serialize)]
  struct PoolRebalanceReply {
    ok: bool,
    #[serde(flatten)]
    rebalance: EcRebalanceSnapshot,
  }

  fn local_control(ctx: &Ctx<AdminState>) -> Result<PoolControlPlane, Box<Response>> {
    let node_id = ctx.state().node_id();
    local_obj_pool_control(node_id).ok_or_else(|| {
      Box::new(json_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "object pool control unavailable",
      ))
    })
  }

  pub(crate) async fn obj_pool_drain(ctx: Ctx<AdminState>) -> Response {
    let control = match local_control(&ctx) {
      Ok(control) => control,
      Err(resp) => return *resp,
    };
    let body: PoolDrainReq = match sonic_rs::from_slice(ctx.body()) {
      Ok(body) => body,
      Err(err) => return json_error(StatusCode::BAD_REQUEST, &err.to_string()),
    };
    match control.drain_pool(PoolId(body.pool_id)).await {
      Ok(generation) => json_serialize(
        StatusCode::OK,
        &PoolGenerationReply {
          ok: true,
          generation,
        },
      ),
      Err(err) => json_error(StatusCode::BAD_REQUEST, &err.to_string()),
    }
  }

  pub(crate) async fn obj_pool_rebalance(ctx: Ctx<AdminState>) -> Response {
    let control = match local_control(&ctx) {
      Ok(control) => control,
      Err(resp) => return *resp,
    };
    json_serialize(
      StatusCode::OK,
      &PoolRebalanceReply {
        ok: true,
        rebalance: control.rebalance_status(),
      },
    )
  }

  pub(crate) async fn obj_pool_weight(ctx: Ctx<AdminState>) -> Response {
    let control = match local_control(&ctx) {
      Ok(control) => control,
      Err(resp) => return *resp,
    };
    let body: PoolWeightReq = match sonic_rs::from_slice(ctx.body()) {
      Ok(body) => body,
      Err(err) => return json_error(StatusCode::BAD_REQUEST, &err.to_string()),
    };
    match control
      .set_pool_weight(PoolId(body.pool_id), body.weight)
      .await
    {
      Ok(generation) => json_serialize(
        StatusCode::OK,
        &PoolGenerationReply {
          ok: true,
          generation,
        },
      ),
      Err(err) => json_error(StatusCode::BAD_REQUEST, &err.to_string()),
    }
  }

  pub(crate) async fn obj_pool_drive(ctx: Ctx<AdminState>) -> Response {
    let control = match local_control(&ctx) {
      Ok(control) => control,
      Err(resp) => return *resp,
    };
    let body: PoolDriveReq = match sonic_rs::from_slice(ctx.body()) {
      Ok(body) => body,
      Err(err) => return json_error(StatusCode::BAD_REQUEST, &err.to_string()),
    };
    match control.set_drive_online(&body.endpoint, body.online).await {
      Ok(Some(change)) => json_serialize(
        StatusCode::OK,
        &PoolDriveReply {
          ok: true,
          toggled: change.toggled,
          generation: change.generation,
        },
      ),
      Ok(None) => json_error(StatusCode::NOT_FOUND, "drive endpoint not found"),
      Err(err) => json_error(StatusCode::BAD_REQUEST, &err.to_string()),
    }
  }

  pub(crate) async fn obj_pool_expand_preflight(ctx: Ctx<AdminState>) -> Response {
    let control = match local_control(&ctx) {
      Ok(control) => control,
      Err(resp) => return *resp,
    };
    let body: ExpandPoolSpec = match sonic_rs::from_slice(ctx.body()) {
      Ok(body) => body,
      Err(err) => return json_error(StatusCode::BAD_REQUEST, &err.to_string()),
    };
    let res = match &body {
      ExpandPoolSpec::Cluster(spec) => control.preflight_cluster_pool(spec).await.map(|_| ()),
      ExpandPoolSpec::Local(spec) => control.preflight_local_pool(spec).await.map(|_| ()),
    };
    match res {
      Ok(()) => json_serialize(StatusCode::OK, &PoolPreflightReply { ok: true }),
      Err(msg) => json_error(StatusCode::BAD_REQUEST, &msg),
    }
  }

  pub(crate) async fn obj_pool_expand(ctx: Ctx<AdminState>) -> Response {
    let control = match local_control(&ctx) {
      Ok(control) => control,
      Err(resp) => return *resp,
    };
    let body: ExpandPoolSpec = match sonic_rs::from_slice(ctx.body()) {
      Ok(body) => body,
      Err(err) => return json_error(StatusCode::BAD_REQUEST, &err.to_string()),
    };
    let res = match body {
      ExpandPoolSpec::Cluster(spec) => control.expand_cluster_pool(spec).await,
      ExpandPoolSpec::Local(spec) => control.expand_local_pool(spec).await,
    };
    match res {
      Ok(generation) => json_serialize(
        StatusCode::OK,
        &PoolGenerationReply {
          ok: true,
          generation,
        },
      ),
      Err(msg) => json_error(StatusCode::BAD_REQUEST, &msg),
    }
  }
}

#[cfg(feature = "role-obj")]
pub(super) use enabled::{
  obj_pool_drain, obj_pool_drive, obj_pool_expand, obj_pool_expand_preflight, obj_pool_rebalance,
  obj_pool_weight,
};

#[cfg(not(feature = "role-obj"))]
mod disabled {
  use hio_http_base::vocab::StatusCode;
  use hio_srv::{Ctx, Response};

  use super::super::{AdminState, json_error};

  fn unavailable() -> Response {
    json_error(StatusCode::SERVICE_UNAVAILABLE, "role-obj feature disabled")
  }

  pub(crate) async fn obj_pool_drain(_ctx: Ctx<AdminState>) -> Response {
    unavailable()
  }

  pub(crate) async fn obj_pool_rebalance(_ctx: Ctx<AdminState>) -> Response {
    unavailable()
  }

  pub(crate) async fn obj_pool_weight(_ctx: Ctx<AdminState>) -> Response {
    unavailable()
  }

  pub(crate) async fn obj_pool_drive(_ctx: Ctx<AdminState>) -> Response {
    unavailable()
  }

  pub(crate) async fn obj_pool_expand_preflight(_ctx: Ctx<AdminState>) -> Response {
    unavailable()
  }

  pub(crate) async fn obj_pool_expand(_ctx: Ctx<AdminState>) -> Response {
    unavailable()
  }
}

#[cfg(not(feature = "role-obj"))]
pub(super) use disabled::{
  obj_pool_drain, obj_pool_drive, obj_pool_expand, obj_pool_expand_preflight, obj_pool_rebalance,
  obj_pool_weight,
};
