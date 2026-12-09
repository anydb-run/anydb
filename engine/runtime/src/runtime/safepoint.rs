//! PD GC barrier registrations shared by every engine front end.
//!
//! A registration pins one keyspace watermark for the lifetime of a long job
//! (replication slot, snapshot or backfill). The identifier is derived from the
//! keyspace, slot and node nonce by [`anydb_cdc::SafePointRegistration`], so two
//! deployments of the same cluster never overwrite each other's protected
//! timestamp.

use std::rc::Rc;

use anydb_base::{KeyspaceSlot, Tso};
use anydb_cdc::SafePointRegistration as CdcSafePoint;
#[cfg(feature = "mock")]
use anydb_kv::MockCluster;
use anydb_kv::{
  GcBarrier, GcPd, GcState, KvBackend, KvClient, KvResult, PdClient, TxnSafePointAdvance,
};

use super::cluster::CoreClusterRuntime;
use crate::error::{Error, Result};

/// PD handle of one runtime, dispatching a real client or the simulator.
///
/// The barrier code lives in `engine/cdc`; this seam only decides which
/// [`GcPd`] source the registration talks to, so both paths share one
/// validation and request flow.
enum GcSource<'a> {
  /// Real PD client of a cluster deployment.
  Real(&'a PdClient),
  /// Deterministic simulator behind a mock backend.
  #[cfg(feature = "mock")]
  Mock(&'a MockCluster),
}

impl GcPd for GcSource<'_> {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    match self {
      Self::Real(pd) => pd.get_gc_state(keyspace_id).await,
      #[cfg(feature = "mock")]
      Self::Mock(cluster) => cluster.get_gc_state(keyspace_id).await,
    }
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    match self {
      Self::Real(pd) => pd.advance_txn_safe_point(keyspace_id, target).await,
      #[cfg(feature = "mock")]
      Self::Mock(cluster) => cluster.advance_txn_safe_point(keyspace_id, target).await,
    }
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    match self {
      Self::Real(pd) => {
        pd.set_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_second)
          .await
      }
      #[cfg(feature = "mock")]
      Self::Mock(cluster) => {
        cluster
          .set_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_second)
          .await
      }
    }
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<GcBarrier> {
    match self {
      Self::Real(pd) => pd.delete_gc_barrier(keyspace_id, barrier_id).await,
      #[cfg(feature = "mock")]
      Self::Mock(cluster) => cluster.delete_gc_barrier(keyspace_id, barrier_id).await,
    }
  }
}

/// Owned GC control plane stored by one cluster runtime.
///
/// A real deployment keeps the shared PD handle; the simulator keeps its
/// cluster. Both answer the same [`GcPd`] contract without a `dyn` dispatch.
#[derive(Clone)]
pub enum RuntimeGc {
  /// Real PD client of a cluster deployment.
  Real(Rc<PdClient>),
  /// Deterministic simulator.
  #[cfg(feature = "mock")]
  Mock(MockCluster),
}

impl GcPd for RuntimeGc {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    match self {
      Self::Real(pd) => pd.get_gc_state(keyspace_id).await,
      #[cfg(feature = "mock")]
      Self::Mock(cluster) => cluster.get_gc_state(keyspace_id).await,
    }
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    match self {
      Self::Real(pd) => pd.advance_txn_safe_point(keyspace_id, target).await,
      #[cfg(feature = "mock")]
      Self::Mock(cluster) => cluster.advance_txn_safe_point(keyspace_id, target).await,
    }
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    match self {
      Self::Real(pd) => {
        pd.set_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_second)
          .await
      }
      #[cfg(feature = "mock")]
      Self::Mock(cluster) => {
        cluster
          .set_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_second)
          .await
      }
    }
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<GcBarrier> {
    match self {
      Self::Real(pd) => pd.delete_gc_barrier(keyspace_id, barrier_id).await,
      #[cfg(feature = "mock")]
      Self::Mock(cluster) => cluster.delete_gc_barrier(keyspace_id, barrier_id).await,
    }
  }
}

/// Resolves the PD source shared by every barrier request.
fn gc_source<'a>(real_pd: Option<&'a PdClient>, backend: &'a KvBackend) -> Result<GcSource<'a>> {
  match (real_pd, backend) {
    (Some(pd), _) => Ok(GcSource::Real(pd)),
    #[cfg(feature = "mock")]
    (None, KvBackend::Mock(client)) => Ok(GcSource::Mock(client.cluster())),
    (None, _) => Err(Error::Config(String::from("no PD client for GC barrier"))),
  }
}

/// Installs or renews one keyspace-namespaced PD GC barrier on a static source.
///
/// # Errors
///
/// Forwards the PD request failure.
pub async fn set_gc_barrier_with<P: GcPd>(
  pd: &P,
  keyspace_id: u32,
  service_id: &str,
  safe_point: u64,
  ttl_s: i64,
) -> Result<()> {
  pd.set_gc_barrier(keyspace_id, service_id, safe_point, ttl_s)
    .await
    .map_err(Error::Kv)?;
  Ok(())
}

/// Removes one keyspace-namespaced PD GC barrier from a static source.
///
/// # Errors
///
/// Forwards the PD request failure.
pub async fn delete_gc_barrier_with<P: GcPd>(
  pd: &P,
  keyspace_id: u32,
  service_id: &str,
) -> Result<()> {
  pd.delete_gc_barrier(keyspace_id, service_id)
    .await
    .map_err(Error::Kv)?;
  Ok(())
}

/// Installs or renews one keyspace-namespaced PD GC barrier.
pub async fn set_gc_barrier(
  real_pd: Option<&PdClient>,
  backend: &KvBackend,
  keyspace_id: u32,
  service_id: &str,
  safe_point: u64,
  ttl_s: i64,
) -> Result<()> {
  let source = gc_source(real_pd, backend)?;
  set_gc_barrier_with(&source, keyspace_id, service_id, safe_point, ttl_s).await
}

/// Removes one keyspace-namespaced PD GC barrier.
pub async fn delete_gc_barrier(
  real_pd: Option<&PdClient>,
  backend: &KvBackend,
  keyspace_id: u32,
  service_id: &str,
) -> Result<()> {
  let source = gc_source(real_pd, backend)?;
  delete_gc_barrier_with(&source, keyspace_id, service_id).await
}

/// Registered PD GC barrier with its static control-plane source.
pub struct SafePointRegistration<G: GcPd = RuntimeGc> {
  inner: CdcSafePoint,
  gc: Rc<G>,
}

impl<G: GcPd> Clone for SafePointRegistration<G> {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      gc: Rc::clone(&self.gc),
    }
  }
}

impl<G: GcPd> SafePointRegistration<G> {
  /// PD barrier identifier.
  #[inline]
  pub fn service_id(&self) -> &str {
    self.inner.service_id()
  }

  /// Keyspace protected by this registration.
  #[inline]
  pub const fn keyspace_id(&self) -> u32 {
    self.inner.keyspace_id()
  }

  /// Installs or renews the barrier at `safe_point` for `ttl_s` seconds.
  ///
  /// # Errors
  ///
  /// Rejects a non-positive TTL, a zero safe point or the PD request failure.
  pub async fn update(&self, safe_point: Tso, ttl_s: i64) -> Result<Tso> {
    self
      .inner
      .arm(&*self.gc, safe_point, ttl_s)
      .await
      .map_err(Error::Cdc)
  }

  /// Removes the registration and returns the remaining barrier floor.
  ///
  /// # Errors
  ///
  /// Returns the PD delete or state read failure.
  pub async fn unregister(&self) -> Result<Tso> {
    self.inner.release(&*self.gc).await.map_err(Error::Cdc)
  }
}

impl<B: KvClient, G: GcPd> CoreClusterRuntime<B, G> {
  /// Registers one PD GC barrier and returns its renewable handle.
  ///
  /// The barrier identifier is derived from the resolved keyspace, the slot and
  /// the caller's node nonce, so it names a keyspace this runtime owns by
  /// construction and never depends on an ad-hoc string.
  ///
  /// # Errors
  ///
  /// Returns an unresolved slot, an invalid lease or the PD request failure.
  pub async fn register_safe_point(
    &self,
    slot: KeyspaceSlot,
    slot_id: u64,
    node_nonce: u64,
    safe_point: Tso,
    ttl_sec: i64,
  ) -> Result<SafePointRegistration<G>> {
    let keyspace = self
      .keyspace
      .codec(slot)
      .ok_or_else(|| Error::Config(String::from("safe-point slot names no owned keyspace")))?;
    let registration = SafePointRegistration {
      inner: CdcSafePoint::new(keyspace, slot, slot_id, node_nonce),
      gc: Rc::clone(&self.gc),
    };
    registration.update(safe_point, ttl_sec).await?;
    Ok(registration)
  }
}
