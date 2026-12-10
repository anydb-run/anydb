//! Shared transaction, expiry-queue and write-context primitives.

use core::mem;

use anydb_kv::{KvClient, TiKvTxn};
use ihash::HashMap;

use crate::{ValkeyMeta, store::View};

/// Largest set of distinct expired containers held for the next drain.
pub const DEFERRED_EXPIRE_MAX: usize = 1_024;

/// User key and metadata of one expired container.
pub(crate) type ExpiredEntry = (Vec<u8>, ValkeyMeta);
/// Expired containers discovered by one read.
pub(crate) type ExpiredList = Vec<ExpiredEntry>;
/// Metadata slots and their expired containers.
pub(crate) type MetaLoad = (Vec<Option<ValkeyMeta>>, ExpiredList);

/// Deduplicated and bounded queue of containers awaiting background expiry.
#[derive(Debug, Default)]
pub(crate) struct DeferredExpire {
  pub(crate) entry_by_key: HashMap<Vec<u8>, ValkeyMeta>,
}

impl DeferredExpire {
  /// Adds one deferred batch, ignoring keys that are already queued.
  pub(crate) fn push(&mut self, expired_li: ExpiredList) {
    for (key, meta) in expired_li {
      if self.entry_by_key.len() >= DEFERRED_EXPIRE_MAX && !self.entry_by_key.contains_key(&key) {
        continue;
      }
      self.entry_by_key.entry(key).or_insert(meta);
    }
  }

  /// Takes every queued entry, leaving the queue empty.
  pub(crate) fn take(&mut self) -> ExpiredList {
    mem::take(&mut self.entry_by_key).into_iter().collect()
  }
}

/// Per-transaction container version allocator.
///
/// The first allocation reuses the transaction start timestamp, cutting one PD
/// TSO round trip. A transaction that writes several containers needs a
/// distinct globally unique version per container, so later allocations ask
/// the cluster TSO. Keeping the counter beside the transaction instead of on
/// the shared engine prevents two interleaved commands from consuming each
/// other's sequence.
pub(crate) struct VersionSeq<'a, B: KvClient + 'static> {
  pub(crate) txn: &'a TiKvTxn<B>,
  pub(crate) seq: u64,
}

impl<'a, B: KvClient + 'static> VersionSeq<'a, B> {
  /// Binds one allocator to its transaction.
  #[inline]
  pub(crate) fn new(txn: &'a TiKvTxn<B>) -> Self {
    Self { txn, seq: 0 }
  }
}

/// Previous container and new TTL of one whole-body container write.
#[derive(Debug, Clone, Copy)]
pub(crate) struct MetaDst<'a> {
  /// Metadata row currently stored at the key.
  pub(crate) old: Option<&'a ValkeyMeta>,
  /// Absolute expiry deadline of the new body.
  pub(crate) expire_at_ms: u64,
}

/// Transaction and read view shared by one container write.
pub(crate) struct TxnCtx<'a, 'b, B: KvClient + 'static> {
  /// Transaction that will commit the mutation batch.
  pub(crate) txn: &'a TiKvTxn<B>,
  /// Read view opened by that transaction.
  pub(crate) view: &'a View<'b, B>,
}
