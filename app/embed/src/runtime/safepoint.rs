//! PD GC barrier registrations shared by every engine front end.
//!
//! A registration pins one keyspace watermark for the lifetime of a long job
//! (replication slot, snapshot or backfill). The identifier must name its
//! keyspace, so two deployments of the same cluster never overwrite each
//! other's protected timestamp.

use std::rc::Rc;

use anydb_base::Tso;
use anydb_cdc::SafePointRegistration as CdcSafePoint;
use anydb_kv::{GcPd, KvBackend, PdClient};

use super::cluster::CoreClusterRuntime;
use crate::error::{Error, Result};

/// Registered PD GC barrier with its owning storage handles.
#[derive(Clone)]
pub struct SafePointRegistration {
  keyspace_id: u32,
  service_id: String,
  real_pd: Option<Rc<PdClient>>,
  backend: KvBackend,
}

impl SafePointRegistration {
  /// PD barrier identifier.
  #[inline]
  pub fn service_id(&self) -> &str {
    &self.service_id
  }

  /// Keyspace protected by this registration.
  #[inline]
  pub const fn keyspace_id(&self) -> u32 {
    self.keyspace_id
  }

  /// Installs or renews the barrier at `safe_point` for `ttl_s` seconds.
  ///
  /// # Errors
  ///
  /// Rejects a non-positive TTL, a zero safe point or the PD request failure.
  pub async fn update(&self, safe_point: Tso, ttl_s: i64) -> Result<Tso> {
    if ttl_s <= 0 {
      return Err(Error::Config(String::from(
        "safe-point ttl must be positive",
      )));
    }
    if safe_point == Tso::ZERO {
      return Err(Error::Config(String::from("safe point must be non-zero")));
    }
    let barrier_ts = match (&self.real_pd, &self.backend) {
      (Some(pd), _) => {
        pd.set_gc_barrier(self.keyspace_id, &self.service_id, safe_point.get(), ttl_s)
          .await
          .map_err(Error::Kv)?
          .barrier_ts
      }
      #[cfg(feature = "mock")]
      (None, KvBackend::Mock(client)) => {
        client
          .cluster()
          .set_gc_barrier(self.keyspace_id, &self.service_id, safe_point.get(), ttl_s)
          .await
          .map_err(Error::Kv)?
          .barrier_ts
      }
      (None, _) => return Err(Error::Config(String::from("no PD client for GC barrier"))),
    };
    Ok(Tso::new(barrier_ts))
  }

  /// Removes the registration and returns the remaining barrier floor.
  ///
  /// # Errors
  ///
  /// Returns the PD delete or state read failure.
  pub async fn unregister(&self) -> Result<Tso> {
    let floor = match (&self.real_pd, &self.backend) {
      (Some(pd), _) => {
        pd.delete_gc_barrier(self.keyspace_id, &self.service_id)
          .await
          .map_err(Error::Kv)?;
        pd.get_gc_state(self.keyspace_id)
          .await
          .map_err(Error::Kv)?
          .barrier_floor()
      }
      #[cfg(feature = "mock")]
      (None, KvBackend::Mock(client)) => {
        let cluster = client.cluster();
        cluster
          .delete_gc_barrier(self.keyspace_id, &self.service_id)
          .await
          .map_err(Error::Kv)?;
        cluster
          .get_gc_state(self.keyspace_id)
          .await
          .map_err(Error::Kv)?
          .barrier_floor()
      }
      (None, _) => return Err(Error::Config(String::from("no PD client for GC barrier"))),
    };
    Ok(Tso::new(floor))
  }
}

impl CoreClusterRuntime {
  /// Registers one PD GC barrier and returns its renewable handle.
  ///
  /// The identifier must be namespaced by a keyspace this runtime owns; the
  /// matching keyspace id is taken from the identifier itself, so one runtime
  /// can register barriers on its control plane and on every engine plane.
  ///
  /// # Errors
  ///
  /// Returns an unknown or foreign identifier, an invalid lease or the PD
  /// request failure.
  pub async fn register_safe_point(
    &self,
    service_id: impl Into<String>,
    safe_point: Tso,
    ttl_sec: i64,
  ) -> Result<SafePointRegistration> {
    let service_id = service_id.into();
    let keyspace_id = self
      .owned_service_keyspace(&service_id)
      .ok_or_else(|| Error::Config(String::from("safe-point id names no owned keyspace")))?;
    let registration = SafePointRegistration {
      keyspace_id,
      service_id,
      real_pd: self.real_pd(),
      backend: self.keyspaces().sys().clone(),
    };
    registration.update(safe_point, ttl_sec).await?;
    Ok(registration)
  }

  /// Whether `service_id` names one keyspace this runtime resolved.
  fn owned_service_keyspace(&self, service_id: &str) -> Option<u32> {
    let sys_id = self.keyspaces().sys_codec().id().get();
    if CdcSafePoint::is_namespaced(sys_id, service_id) {
      return Some(sys_id);
    }
    for engine in self.keyspaces().enabled_engine_li() {
      let Some(codec) = self.keyspaces().engine_codec(engine) else {
        continue;
      };
      let id = codec.id().get();
      if CdcSafePoint::is_namespaced(id, service_id) {
        return Some(id);
      }
    }
    None
  }
}
