//! Opaque read-only claim receipt bound to the issuing `KvCronStore`.

use std::{cell::Cell, ops::Deref};

use anydb_spi_cron::CronClaim;
use anydb_spi_kv::ShardFence;

thread_local! {
  static NEXT_STORE_ID: Cell<u64> = const { Cell::new(1) };
}

pub(super) fn next_store_id() -> u64 {
  NEXT_STORE_ID.with(|cell| {
    let id = cell.get();
    cell.set(id.wrapping_add(1).max(1));
    id
  })
}

pub(crate) fn claim_fence(claim: &CronClaim) -> ShardFence {
  ShardFence::new(claim.shard, claim.shard_owner, claim.owner_epoch)
}

/// Read-only claim receipt issued exclusively by [`crate::KvCronStore::claim_due`].
///
/// External callers can inspect claim metadata via [`Deref`] but cannot forge,
/// mutate, or mix receipts across independent stores or implementations:
///
/// ```compile_fail
/// use anydb_cron_sched::KvCronClaim;
/// use anydb_spi_cron::CronClaim;
/// use anydb_spi_type::{Epoch, JobId, NodeId, ShardId, TenantId};
///
/// let _forged = KvCronClaim {
///   inner: CronClaim {
///     tenant_id: TenantId::new(1).unwrap(),
///     job_id: JobId::new(1).unwrap(),
///     fire_sec: 100,
///     owner_node: NodeId::new(1),
///     shard: ShardId::new(0),
///     shard_owner: NodeId::new(1),
///     owner_epoch: Epoch::new(1),
///     claim_gen: 1,
///     attempt: 1,
///   },
///   store_id: 1,
/// };
/// ```
///
/// ```compile_fail
/// use anydb_cron_sched::KvCronClaim;
/// use anydb_spi_type::{Epoch, NodeId, ShardId};
///
/// fn rewrite(mut claim: KvCronClaim) {
///   claim.shard = ShardId::new(9);
///   claim.shard_owner = NodeId::new(9);
///   claim.owner_epoch = Epoch::new(99);
///   claim.claim_gen = 99;
/// }
/// ```
///
/// ```compile_fail
/// use anydb_cron_sched::KvCronStore;
/// use anydb_mock_kv::spi::MemKvStore;
/// use anydb_spi_cron::{CronClaim, CronRunStatus, CronStore};
/// use anydb_spi_type::{Epoch, JobId, NodeId, ShardId, TenantId};
///
/// async fn forge_raw(store: &KvCronStore<MemKvStore>) {
///   let forged = CronClaim {
///     tenant_id: TenantId::new(1).unwrap(),
///     job_id: JobId::new(1).unwrap(),
///     fire_sec: 100,
///     owner_node: NodeId::new(1),
///     shard: ShardId::new(0),
///     shard_owner: NodeId::new(1),
///     owner_epoch: Epoch::new(1),
///     claim_gen: 1,
///     attempt: 1,
///   };
///   let _ = store.complete_run(&forged, 101, CronRunStatus::Succeeded, None).await;
/// }
/// ```
///
/// ```compile_fail
/// use anydb_cron_sched::KvCronStore;
/// use anydb_mock_cron::MockCronClaim;
/// use anydb_mock_kv::spi::MemKvStore;
/// use anydb_spi_cron::{CronRunStatus, CronStore};
///
/// async fn mix_mock(store: &KvCronStore<MemKvStore>, mock_claim: &MockCronClaim) {
///   let _ = store.complete_run(mock_claim, 101, CronRunStatus::Succeeded, None).await;
/// }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KvCronClaim {
  inner: CronClaim,
  store_id: u64,
}

impl KvCronClaim {
  #[inline]
  pub(super) const fn new(inner: CronClaim, store_id: u64) -> Self {
    Self { inner, store_id }
  }

  #[inline]
  pub(super) const fn store_id(&self) -> u64 {
    self.store_id
  }
}

impl Deref for KvCronClaim {
  type Target = CronClaim;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.inner
  }
}
