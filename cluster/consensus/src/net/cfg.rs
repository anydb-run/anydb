//! Configuration and live statistics structures for [`super::WitnessNode`].

use core::time::Duration;

use hio_rpc::ServerLimits;

use crate::snap::SnapStreamCfg;

/// Configuration controlling witness networking, tick driving, deduplication, and snapshot limits.
#[derive(Debug, Clone)]
pub struct WitnessNetCfg {
  /// Interval between logical `Input::Tick` steps.
  pub tick_interval: Duration,
  /// Per-envelope unary RPC timeout.
  pub rpc_timeout: Duration,
  /// Timeout for establishing a peer plaintext QUIC connection.
  pub connect_timeout: Duration,
  /// Delay after a failed dial before retrying a peer.
  pub reconnect_backoff: Duration,
  /// Overall timeout for a single snapshot stream transfer.
  pub snap_timeout: Duration,
  /// Maximum payload bytes per snapshot chunk frame.
  pub snap_chunk_byte: usize,
  /// Strict upper bound on simultaneous in-flight snapshot queue bytes per node.
  pub max_snap_queue_bytes: usize,
  /// Upper bound on total accepted snapshot payload size.
  pub max_snap_total_bytes: usize,
  /// Approximate serialized byte cap for each sliced `CatchUpReply` envelope.
  pub max_catchup_batch_bytes: usize,
  /// Maximum queued outbound bytes per peer before dropping oldest entries.
  pub max_peer_queue_bytes: usize,
  /// Maximum tracked entries in the RPC idempotency table.
  pub idem_cap: usize,
  /// Retention window for RPC idempotency entries.
  pub idem_ttl: Duration,
  /// Maximum tracked entries in the semantic envelope deduplication cache.
  pub dedup_cap: usize,
  /// Maximum simultaneous queued and in-flight persistence batches per node.
  pub max_pending_persist_batches: usize,
  /// Server admission limits for the embedded `hio_rpc::RpcServer`.
  pub server_limits: ServerLimits,
}

impl Default for WitnessNetCfg {
  fn default() -> Self {
    Self {
      tick_interval: Duration::from_millis(50),
      rpc_timeout: Duration::from_millis(500),
      connect_timeout: Duration::from_millis(500),
      reconnect_backoff: Duration::from_millis(50),
      snap_timeout: Duration::from_secs(5),
      snap_chunk_byte: 8 * 1024,
      max_snap_queue_bytes: 32 * 1024,
      max_snap_total_bytes: 16 * 1024 * 1024,
      max_catchup_batch_bytes: 64 * 1024,
      max_peer_queue_bytes: 1024 * 1024,
      idem_cap: 4096,
      idem_ttl: Duration::from_secs(30),
      dedup_cap: 4096,
      max_pending_persist_batches: 256,
      server_limits: ServerLimits::default(),
    }
  }
}

impl WitnessNetCfg {
  pub(super) fn snap_stream_cfg(&self) -> SnapStreamCfg {
    SnapStreamCfg {
      chunk_byte: self.snap_chunk_byte,
      max_queue_bytes: self.max_snap_queue_bytes,
      max_total_bytes: self.max_snap_total_bytes,
      timeout: self.snap_timeout,
    }
  }
}

/// Live networking, deduplication, and snapshot budget counters for a [`super::WitnessNode`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WitnessNetStats {
  /// Outbound envelopes sent successfully.
  pub sent_envelopes: u64,
  /// Outbound envelopes dropped due to blocked peer, full outbox, or send failure.
  pub dropped_envelopes: u64,
  /// Inbound envelopes accepted and delivered to the driver.
  pub recv_envelopes: u64,
  /// Inbound RPC retries deduplicated by `hio_rpc::IdemTable`.
  pub rpc_dedup_hits: u64,
  /// Inbound envelopes skipped by semantic deduplication.
  pub semantic_dedup_hits: u64,
  /// Outbound snapshot chunk frames served.
  pub snap_sent_chunks: u64,
  /// Completed inbound snapshot installations.
  pub snap_installed: u64,
  /// Failed inbound snapshot pull attempts (dial, stream, timeout, or peer error).
  pub snap_pull_err: u64,
  /// Failed inbound snapshot installation or persistence steps.
  pub snap_install_err: u64,
  /// Failed asynchronous snapshot spool file cleanup operations.
  pub snap_spool_cleanup_err: u64,
  /// Failed external snapshot pruning operations.
  pub snap_prune_err: u64,
  /// Peak simultaneously queued outbound bytes across peers.
  pub peak_outbox_bytes: usize,
  /// Current reserved snapshot queue bytes.
  pub cur_snap_queue_bytes: usize,
  /// Peak simultaneously reserved snapshot queue bytes.
  pub peak_snap_queue_bytes: usize,
  /// Number of `CatchUpReply` envelopes produced after batch slicing.
  pub catchup_slices: u64,
  /// Currently active shutdown waiters registered on `AbortSource`.
  pub live_shutdown_waiters: usize,
  /// Persistence jobs currently waiting in the queue.
  pub persist_queue_len: usize,
  /// Persistence jobs queued or actively executing in `persist_loop`.
  pub pending_persist_jobs: usize,
  /// Unsettled `PersistWaiter` instances across queued and in-flight jobs.
  pub pending_persist_waiters: usize,
  /// Currently leased per-core persistence batch permits.
  pub leased_persist_permits: usize,
  /// Peak simultaneous queued plus in-flight persistence jobs observed.
  pub peak_pending_persist: usize,
  /// Currently tracked communication peers (voters plus catch-up candidates).
  pub active_peer_count: usize,
  /// Currently live `peer_sender_loop` tasks.
  pub active_peer_tasks: usize,
  /// Currently open outbound QUIC peer connections.
  pub active_peer_conns: usize,
  /// Current queued outbound envelope bytes across all peers.
  pub cur_outbox_bytes: usize,
  /// Whether an inbound snapshot pull task is currently active.
  pub snap_pull_active: bool,
  /// Rejected address updates targeting unknown peers.
  pub rejected_addr_updates: u64,
  /// Outbound QUIC connection dial attempts across peer endpoints.
  pub dial_attempts: u64,
  /// Failover switches to another candidate endpoint after unavailability or failure.
  pub endpoint_failovers: u64,
  /// Number of failed `try_spawn_local` attempts for connection retirement draining.
  pub retire_spawn_err: u64,
  /// Number of retiring connections dropped because the evicted queue reached its cap.
  pub retire_evict_drop: u64,
}
