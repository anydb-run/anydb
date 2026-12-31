//! SQLSTATE, retryability and timeout classification of CDC failures.

use anydb_base::{
  Error as BaseError, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_IO_ERROR,
  SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED,
  SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_UNIQUE_VIOLATION, TimeoutKind, Tso,
};
use anydb_cdc::Error;
use anydb_spi_kv::KvErr;
use anydb_spi_type::{EngineId, KeyspaceSlot};
use hio_mesh::MeshError;

#[test]
fn abort_maps_to_query_canceled() {
  let error = Error::Aborted;
  assert_eq!(error.sqlstate(), SQLSTATE_QUERY_CANCELED);
  assert!(!error.is_retryable());
  assert_eq!(error.timeout_kind(), None);
  assert!(matches!(BaseError::from(error), BaseError::Canceled));
}

#[test]
fn a_full_mesh_ring_is_retryable_backpressure() {
  let error = Error::Mesh(MeshError::QueueFull { core: 2 });
  assert_eq!(error.sqlstate(), SQLSTATE_IO_ERROR);
  assert!(error.is_retryable());
  assert_eq!(error.timeout_kind(), None);
  assert!(matches!(BaseError::from(error), BaseError::Io(_)));
}

#[test]
fn kv_and_base_failure_keeps_its_classification() {
  let conflict = Error::Kv(KvErr::Conflict);
  assert_eq!(conflict.sqlstate(), SQLSTATE_SERIALIZATION_FAILURE);
  assert!(conflict.is_retryable());
  assert!(matches!(BaseError::from(conflict), BaseError::Conflict));

  let locked = Error::Kv(KvErr::KeyLocked);
  assert_eq!(locked.sqlstate(), SQLSTATE_LOCK_NOT_AVAILABLE);
  assert!(locked.is_retryable());

  let not_found = Error::Kv(KvErr::KeyNotFound);
  assert_eq!(not_found.sqlstate(), SQLSTATE_SERIALIZATION_FAILURE);
  assert!(not_found.is_retryable());

  let exists = Error::Kv(KvErr::AlreadyExists);
  assert_eq!(exists.sqlstate(), SQLSTATE_UNIQUE_VIOLATION);
  assert!(!exists.is_retryable());

  let lock_timeout = Error::Kv(KvErr::LockTimeout);
  assert_eq!(lock_timeout.timeout_kind(), Some(TimeoutKind::Lock));
  assert!(!lock_timeout.is_retryable());

  let timeout = Error::Base(BaseError::Timeout(TimeoutKind::Statement));
  assert_eq!(timeout.sqlstate(), SQLSTATE_QUERY_CANCELED);
  assert!(!timeout.is_retryable());
  assert_eq!(timeout.timeout_kind(), Some(TimeoutKind::Statement));
  assert!(matches!(
    BaseError::from(timeout),
    BaseError::Timeout(TimeoutKind::Statement)
  ));
}

#[test]
fn slot_guard_is_a_protocol_violation() {
  let sys = Error::SysSlotForSink;
  assert_eq!(sys.sqlstate(), SQLSTATE_PROTOCOL_VIOLATION);
  assert!(!sys.is_retryable());
  assert!(matches!(BaseError::from(sys), BaseError::Protocol(_)));

  let mismatch = Error::SlotEngineMismatch {
    pipeline: EngineId::PG,
    sink: EngineId::MARIADB,
  };
  assert_eq!(mismatch.sqlstate(), SQLSTATE_PROTOCOL_VIOLATION);
  assert!(!mismatch.is_retryable());
  assert!(matches!(BaseError::from(mismatch), BaseError::Protocol(_)));
}

#[test]
fn safe_point_failure_is_classified() {
  let ttl = Error::InvalidSafePointTtl;
  assert_eq!(ttl.sqlstate(), SQLSTATE_INVALID_PARAMETER_VALUE);
  assert!(!ttl.is_retryable());
  assert!(matches!(
    BaseError::from(ttl),
    BaseError::InvalidParameter(_)
  ));

  let zero = Error::ZeroSafePoint;
  assert_eq!(zero.sqlstate(), SQLSTATE_INVALID_PARAMETER_VALUE);
  assert!(matches!(
    BaseError::from(zero),
    BaseError::InvalidParameter(_)
  ));

  let namespaced = Error::InvalidServiceId;
  assert_eq!(namespaced.sqlstate(), SQLSTATE_INVALID_PARAMETER_VALUE);
  assert!(matches!(
    BaseError::from(namespaced),
    BaseError::InvalidParameter(_)
  ));
}

#[test]
fn a_regressed_watermark_is_a_final_internal_error() {
  let error = Error::ResolvedTsRegressed { prev: 20, next: 10 };
  assert_eq!(error.sqlstate(), SQLSTATE_INTERNAL_ERROR);
  assert!(!error.is_retryable());
  assert_eq!(error.timeout_kind(), None);
  assert!(matches!(BaseError::from(error), BaseError::Internal(_)));
}

#[test]
fn a_control_plane_batch_cannot_project_a_logical_batch() {
  let batch = anydb_cdc::CdcChangeBatch {
    slot: KeyspaceSlot::Sys,
    resolved_ts: Tso::ZERO,
    change_li: Vec::new(),
  };
  let mut buf = Vec::new();
  assert_eq!(batch.engine(), None);
  assert!(matches!(
    batch.logical_with(&mut buf, |_logical| ()),
    Err(Error::SysSlotForSink)
  ));

  let engine_batch = anydb_cdc::CdcChangeBatch {
    slot: KeyspaceSlot::Engine(EngineId::PG),
    resolved_ts: Tso::ZERO,
    change_li: Vec::new(),
  };
  assert_eq!(engine_batch.engine(), Some(EngineId::PG));
  assert!(
    engine_batch
      .logical_with(&mut buf, |logical| logical.engine)
      .is_ok_and(|engine| engine == EngineId::PG)
  );
}
