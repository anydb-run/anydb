//! SY1_44 tests for `commit_prepared_quorum` terminal `Backend` and `UnresolvedPrepare` handling.

use std::{cell::Cell, error::Error, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;

#[derive(Clone, Copy)]
enum CommitFault {
  Ok,
  Backend(&'static str),
  Unresolved(&'static str),
  Stale(u64, u64),
}

#[derive(Clone)]
struct CommitFaultReplica {
  inner: MemObjStore,
  fault: Rc<Cell<CommitFault>>,
}

impl CommitFaultReplica {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      fault: Rc::new(Cell::new(CommitFault::Ok)),
    }
  }

  fn is_commit_slot_payload(data: &[u8]) -> bool {
    // WRS2 SlotState header: byte 6 = flags (bit 0 = committed, bit 1 = prepared).
    data.get(..4) == Some(b"WRS2") && data.get(6).is_some_and(|&f| (f & 0b11) == 0b01)
  }
}

impl ObjStore for CommitFaultReplica {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("m/") && Self::is_commit_slot_payload(data) {
      match self.fault.get() {
        CommitFault::Ok => {}
        CommitFault::Backend(msg) => return Err(ObjErr::Backend(msg.into())),
        CommitFault::Unresolved(msg) => return Err(ObjErr::UnresolvedPrepare(msg)),
        CommitFault::Stale(expected, actual) => {
          return Err(ObjErr::StaleEpoch {
            expected: Epoch(expected),
            actual: Epoch(actual),
          });
        }
      }
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn make_fault_group() -> ObjResult<(WalRepStore<CommitFaultReplica>, Vec<CommitFaultReplica>)> {
  let reps: Vec<CommitFaultReplica> = (0..3)
    .map(|_| CommitFaultReplica::new(MemObjStore::new()))
    .collect();
  let nodes = reps
    .iter()
    .enumerate()
    .map(|(i, s)| ReplicaNode::new(format!("r{i}"), s.clone()))
    .collect();
  Ok((WalRepStore::with_writer_id(nodes, 1)?, reps))
}

/// Extracts the error from an operation that must fail, failing the test on `Ok`.
fn require_err<T>(result: ObjResult<T>, ctx: &str) -> Result<ObjErr, Box<dyn Error>> {
  match result {
    Ok(_) => Err(format!("{ctx}: expected error, got Ok").into()),
    Err(err) => Ok(err),
  }
}

#[hio::test]
async fn commit_quorum_surfaces_majority_backend_error() -> Result<(), Box<dyn Error>> {
  let (wal, reps) = make_fault_group()?;
  for rep in &reps {
    rep
      .fault
      .set(CommitFault::Backend("disk commit i/o failure"));
  }
  let key = ObjKey::parse("sy1_44/commit/majority-backend")?;
  let err = require_err(
    wal.put(&key, b"payload", PutCond::if_absent()).await,
    "majority backend",
  )?;
  assert!(
    matches!(err, ObjErr::Backend(ref msg) if msg.as_ref() == "disk commit i/o failure"),
    "expected terminal Backend error, got {err:?}"
  );
  assert!(!err.is_transient_conflict());
  Ok(())
}

#[hio::test]
async fn commit_quorum_keeps_quorum_unavailable_on_single_backend_error()
-> Result<(), Box<dyn Error>> {
  let (wal, reps) = make_fault_group()?;
  assert!(wal.set_online("r2", false));
  reps[0].fault.set(CommitFault::Ok);
  reps[1]
    .fault
    .set(CommitFault::Backend("single disk failure"));
  let key = ObjKey::parse("sy1_44/commit/single-backend")?;
  let err = require_err(
    wal.put(&key, b"payload", PutCond::if_absent()).await,
    "single backend",
  )?;
  assert!(
    matches!(err, ObjErr::QuorumUnavailable(_)),
    "expected QuorumUnavailable when only 1 replica fails with Backend, got {err:?}"
  );
  assert!(err.is_transient_conflict());
  Ok(())
}

#[hio::test]
async fn commit_quorum_surfaces_unresolved_prepare_over_quorum_and_single_backend()
-> Result<(), Box<dyn Error>> {
  // 1. One replica returns Ok, the other returns UnresolvedPrepare.
  let (wal1, reps1) = make_fault_group()?;
  assert!(wal1.set_online("r2", false));
  reps1[0].fault.set(CommitFault::Ok);
  reps1[1].fault.set(CommitFault::Unresolved(
    "wal prepared slot clear retry exhausted",
  ));
  let key1 = ObjKey::parse("sy1_44/commit/unresolved-with-ok")?;
  let err1 = require_err(
    wal1.put(&key1, b"payload", PutCond::if_absent()).await,
    "unresolved with ok",
  )?;
  assert!(
    matches!(
      err1,
      ObjErr::UnresolvedPrepare("wal prepared slot clear retry exhausted")
    ),
    "expected UnresolvedPrepare, got {err1:?}"
  );
  assert!(err1.is_transient_conflict());

  // 2. First replica returns Backend, second returns UnresolvedPrepare.
  let (wal2, reps2) = make_fault_group()?;
  assert!(wal2.set_online("r2", false));
  reps2[0]
    .fault
    .set(CommitFault::Backend("single disk failure"));
  reps2[1].fault.set(CommitFault::Unresolved(
    "wal unresolved prepare pending timeout",
  ));
  let key2 = ObjKey::parse("sy1_44/commit/backend-plus-unresolved")?;
  let err2 = require_err(
    wal2.put(&key2, b"payload", PutCond::if_absent()).await,
    "backend plus unresolved",
  )?;
  assert!(
    matches!(
      err2,
      ObjErr::UnresolvedPrepare("wal unresolved prepare pending timeout")
    ),
    "expected UnresolvedPrepare to surface instead of QuorumUnavailable, got {err2:?}"
  );
  assert!(err2.is_transient_conflict());

  // 3. StaleEpoch still outranks Backend and UnresolvedPrepare.
  let (wal3, reps3) = make_fault_group()?;
  assert!(wal3.set_online("r2", false));
  reps3[0]
    .fault
    .set(CommitFault::Backend("single disk failure"));
  reps3[1].fault.set(CommitFault::Stale(9, 4));
  let key3 = ObjKey::parse("sy1_44/commit/backend-plus-stale")?;
  let err3 = require_err(
    wal3.put(&key3, b"payload", PutCond::if_absent()).await,
    "backend plus stale",
  )?;
  assert!(
    matches!(
      err3,
      ObjErr::StaleEpoch {
        expected: Epoch(9),
        actual: Epoch(4),
      }
    ),
    "expected StaleEpoch priority, got {err3:?}"
  );
  Ok(())
}
