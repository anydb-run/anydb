//! Static platform assembly facade for hio.
//!
//! Cross-platform application code depends on this facade and nothing below it.
//! The south-side isolation layer of a host (`openos::host_linux`,
//! `openos::host_macos`, `openos::host_win`, `openos::host_bare`) may depend on
//! the matching standalone backend directly when it has to mix a backend
//! primitive such as a raw poll handle into the host loop. Business code above
//! that layer consumes capabilities through `hio` only, so a platform choice
//! stays a compile-time alias here instead of a conditional at every call site.
//!
//! Hosted targets keep the standard-library assembly and the full `Runtime`
//! loop. A `target_os = "none"` build instead compiles the facade under
//! `#![no_std]` with `alloc`: [`rt`] statically binds the bare-metal driver,
//! and the `net`, `fs` and `watch` slices expose their backend-neutral types
//! without the host-only convenience functions that enter a runtime implicitly.

#![cfg_attr(target_os = "none", no_std)]

extern crate alloc;

/// Tuning re-export list shared by the hosted and bare-metal `rt::tuning` paths.
#[cfg(any(not(target_os = "none"), feature = "bare"))]
mod rt_tuning;

/// Curated buffer traits and aligned/pooled buffer types.
pub mod buf {
  pub use hio_buf::{
    ALIGN_4K, ALIGN_16K, AlignedBuf, AlignedBufMut, BufError, BufPool, CLASS_CNT, IoBufExt,
    IoBufMutExt, IoPair, LocalBuf, LocalBufMut, ManagedBuf, ManagedBufPool, PageArena, PoolCfg,
    PooledBuf, ReadAtRentExt, ReadRentExt, SizeClass, Slice, WriteAtRentExt, WriteRentExt,
    block_io_align, copy_managed, copy_managed_pooled, io_align, page_byte, page_round_down,
    page_round_up,
  };
  pub use hio_trait::{
    AsyncReadAtRent, AsyncReadManaged, AsyncReadRent, AsyncReadRentVec, AsyncWriteAtRent,
    AsyncWriteRent, AsyncWriteRentVec, BufResult, IoBuf, IoBufMut, IoVecBuf, IoVecBufMut, SetLen,
  };
}
// The `bare` feature may be enabled on a hosted build, where the `rt` aliases
// below bind the host backend instead, so nothing else names the crate there.
// Keeping the import conditional is what stops the optional dependency from
// being reported as unused on exactly those builds.
// The `chan`, `dns`, `mesh`, `sync`, `signal` and `tls` layers are std-hosted only:
// their crates enter `std` directly. Their optional dependencies are gated by
// `cfg(not(target_os = "none"))` in `Cargo.toml`, which is the single source of
// truth: enabling one on bare metal fails at the `hio_xxx` re-export below
// instead of cascading through a duplicate feature list maintained here.
#[cfg(all(feature = "bare", not(target_os = "none")))]
use hio_bare as _;
#[cfg(feature = "chan")]
/// Curated hybrid lock-free channel facade for top-level `hio` users (`ikv`, `mpath`).
pub mod chan {
  pub use hio_chan::{
    AsyncRx, AsyncRxOp, AsyncTx, AsyncTxOp, BlockRx, BlockTx, CloseHandle, DEFAULT_WEIGHT,
    InlineWaitGroup, MAsyncRx, MAsyncTx, MRx, MTx, Multiplex, Mux, RecvErr, RecvTimeoutErr, Rx,
    Select, SelectMode, SelectRx, SelectToken, SendErr, SendTimeoutErr, SinkErr, TryRecvErr,
    TrySendErr, Tx, WaitGroup, WaitGuard, error, mpmc, mpsc, mux, null,
    oneshot::{self, OneshotRx, OneshotTx},
    select, spsc, stream, wg,
  };
}
#[cfg(all(feature = "ctrl", not(target_os = "none")))]
/// Single-core backoff, rate-limiting, cooldown, deadline, and single-flight control primitives.
pub mod ctrl {
  pub use hio_ctrl::{
    AbortableBackoff, BackoffErr, BackoffPlan, BackoffResult, BackoffState, ByteThrottle,
    CAS_BACKOFF_BASE_US, CAS_BACKOFF_CAP_US, Clock, CooldownEntry, DEFAULT_COOLDOWN_MAX_KEYS,
    DEFAULT_FLIGHT_MAX_KEYS, DEFAULT_MAX_KEYS, DeadlineCheck, DeadlineElapsed, DeadlineNs,
    ExecClock, ExpBackoff, FlightLead, Guarded, GuardedOut, INLINE_RACE_SLOTS, KeyedCooldown,
    MockClock, RaceBudgetOutcome, SPLITMIX_GAMMA, SingleFlight, WindowRateLimiter, cas_backoff_dur,
    cas_backoff_wait, cas_backoff_wait_ns, clamp_backoff_wait, equal_jitter_us, min_nonzero_3,
    min_nonzero_4, plan_backoff_wait, race_slice, race_slice_budget, retry_cas_with,
    smaller_nonzero, splitmix64,
  };
}
#[cfg(all(feature = "compress", not(target_os = "none")))]
pub mod compress;
#[cfg(all(feature = "conn", not(target_os = "none")))]
pub mod conn;
#[cfg(feature = "dns")]
pub mod dns;
#[cfg(feature = "fs")]
pub mod fs;
#[cfg(any(feature = "http1", feature = "http2", feature = "srv-h3"))]
/// HTTP wire primitives shared by both protocol directions and by external peers.
///
/// This module is the wire layer only: the client lives in `hio::req`, the
/// server in `hio::srv`. `grammar` holds the RFC 9110 predicates every
/// HTTP version shares, `h1` the HTTP/1.1 head scanner and connection state,
/// `h2` the RFC 9113 frames plus the RFC 7541 HPACK codec, and `h3` the
/// RFC 9114 framing and RFC 9204 QPACK state machines.
pub mod http {
  #[cfg(any(feature = "http1", feature = "http2", feature = "srv-h3"))]
  pub use hio_http_base::{grammar, vocab};

  #[cfg(feature = "http1")]
  /// HTTP/1.1 framing and connection read state.
  pub mod h1 {
    pub use hio_http1::{
      BodyMode, BodyReader, ContentLenPolicy, DEFAULT_MAX_HEAD_LEN, Field, FrameErr, Framing,
      FramingErr, H1Cfg, HeadLine, HeadScan, HeaderSpan, HeaderView, Recv, Span, TXT_BARE_LF,
      check_trailer, field_split, find_colon, find_lf, parse_chunk_size, text,
    };
  }

  #[cfg(feature = "http2")]
  /// HTTP/2 frame constants and the RFC 7541 HPACK codec.
  pub mod h2 {
    pub use hio_h2::{frame, hpack};
  }

  #[cfg(feature = "srv-h3")]
  /// HTTP/3 frame constants, QPACK codec and connection state machines.
  pub mod h3 {
    pub use hio_h3::{
      ALPN_H3, CANCEL_PUSH, DATA, DEFAULT_HEAD_TIMEOUT, DynTable, Error, GOAWAY, H3ClientConn,
      H3ConnCfg, H3Request, H3Response, H3ResponseReader, H3ServerConn, H3Setting, HEADERS,
      HeaderField, MAX_PUSH_ID, PUSH_PROMISE, QpackDecoder, QpackEncoder, RequestBody, RequestHead,
      ResponseHead, ResponseWriter, Result, SETTINGS, STATIC_TABLE, code, error, is_defined,
      is_h2_reserved, response_from_field, static_entry, trailer_from_field, validate_field,
    };
  }
}
#[cfg(feature = "idle")]
pub mod idle;
#[cfg(feature = "macro")]
pub use hio_macro::{main, test};
#[cfg(feature = "mesh")]
pub mod mesh;
#[cfg(feature = "mock")]
/// Deterministic backend doubles and chaos controls for runtime tests.
pub mod mock {
  pub use hio_mock::{
    ChaosCfg, ChaosStat, MockBufPool, MockClock, MockDriver, MockFile, MockManagedBuf,
    MockPlatform, MockShm, MockSock, MockTopo, MockUnboundSock, MockWake, is_enobufs,
  };
}
#[cfg(feature = "net")]
pub mod net;
#[cfg(feature = "proc")]
/// Child process spawning and signal control contracts.
pub mod proc {
  pub use hio_trait::{ProcSignal, ProcSpawnDriver, SpawnOpt, SpawnedProc, StdioMode};
}
#[cfg(feature = "quic-plain")]
/// Encryption-free plaintext QUIC transport with fixed-offset DCID routing.
pub mod quic_plain {
  pub use hio_quic_core as core;
  pub use hio_quic_plain::{
    DCID_LEN, DCID_TAG, Dcid, DcidRoute, Error, PlainCfg, PlainConn, PlainEndpoint, PlainMode,
    PlainProtect, PlainStream, Result,
  };
}
#[cfg(feature = "rpc")]
/// Per-core `!Send` multiplexed RPC over plaintext QUIC and `icode`.
pub mod rpc {
  pub use hio_rpc::{
    AbortFut, AbortSource, AbortToken, CallBudget, CallCtx, CallOpts, ERR_CANCELED,
    ERR_DEADLINE_EXCEEDED, ERR_OVERLOADED, FRAME_VER, IdemBegin, IdemGuard, IdemOutcome, IdemState,
    IdemTable, IdemWait, MsgKind, RetryPolicy, RpcClient, RpcErr, RpcFrame, RpcHandler, RpcResult,
    RpcServer, ServerLimits, ServerMetrics, decode_msg, encode_msg, read_frame, read_frame_limited,
    send_err, write_frame,
  };
}
#[cfg(feature = "req")]
pub mod req;
#[cfg(all(feature = "restart", not(target_os = "none")))]
/// Graceful reload, systemd `sd_notify`, socket handover, and eBPF restart routing.
pub mod restart {
  #[cfg(target_os = "linux")]
  pub use hio_restart::LinuxReload;
  pub use hio_restart::{
    BpfInsn, BpfProg, CoreDrainAck, DrainFut, DrainGate, DrainGuard, GracefulReload, ListenFd,
    PlatformReload, ReloadCfg, ReloadOutcome, RestartController, RestartError, Result, Signal,
    WarnReload, parse_listen_env, platform,
  };
  #[cfg(unix)]
  pub use hio_restart::{
    CtrlKind, bind_ctrl, decode_ctrl, encode_ctrl, handoff_listener, recv_ack, recv_fd_li,
    recv_listener, recv_listener_li, send_ack, send_fd_li,
  };
  #[cfg(target_os = "linux")]
  pub use hio_restart::{KernelRouter, MIGRATE_REQ_HINT, migrate_req_enabled};
}
// Advanced entry: the application-facing types are re-exported at the crate
// root below, while this module is the documented explicit `hio::rt::` path.
// Its module documentation lives in `rt/mod.rs`.
#[cfg(not(target_os = "none"))]
pub mod rt;
// Same policy on bare metal: the root re-export at the bottom is the primary
// spelling of these aliases, and this module is the explicit path.
#[cfg(all(target_os = "none", feature = "bare"))]
pub mod rt {
  //! Static platform selection on bare metal.
  //!
  //! The aliases below are the only runtime surface a bare-metal build needs:
  //! the domain packages specialize on [`PlatDriver`], while the host-only
  //! `Runtime` and its builder stay out of this target.

  /// Static platform selection on bare metal.
  pub type PlatPlatform = hio_bare::BarePlatform;
  /// Static driver type on bare metal.
  pub type PlatDriver = hio_bare::BareDriver;
  /// Static topology probe on bare metal.
  pub type PlatTopo = hio_bare::BareTopo;
  /// Static remote wake handle on bare metal.
  #[doc(hidden)]
  pub type PlatWake = hio_bare::BareWake;

  /// Scheduling weights, preemption and core-state tuning.
  #[doc(hidden)]
  pub mod tuning {
    pub use crate::rt_tuning::*;
  }
}
#[cfg(feature = "shm")]
/// Shared-memory queues, seqlock slabs and cross-process address parking.
///
/// Physical OS shared-memory allocation and adoption belong to the host
/// isolation layer (`openos::host_*`), which maps the region through
/// [`hio_trait::ShmDriver`] on the matching backend and hands the resulting
/// slice to this facade. The module itself issues no mapping syscall: it
/// exposes lock-free ring buffers, paged slabs and [`hio_trait::SharedPark`]
/// primitives that overlay caller-mapped bytes.
pub mod shm {
  pub use hio_queue::{ShmError, ShmHandle, ShmMpscRing, ShmPagedSlab, ShmPlain, ShmSpscRing};
  pub use hio_trait::{SharedPark, ShmDriver, ShmRegion};
}
#[cfg(feature = "signal")]
pub mod signal;
#[cfg(not(target_os = "none"))]
/// Lightweight per-process instance salt and SplitMix64 helpers.
pub mod salt {
  pub use hio_exec::salt::{instance_salt, splitmix64};
}
/// Generation-guarded and generation-free slot tables.
///
/// A runtime owner that maps a protocol id back to a single-core object needs
/// the same dense index plus free list the kernel uses, so the tables are
/// re-exported instead of copied into every consumer.
#[cfg(feature = "slab")]
pub mod slab {
  pub use hio_slab::{
    DeferOwner, DeferQueue, DrainGuard, GenKey, GenSlab, IntrusiveList, LinkNode, LinkTarget,
    PAGE_SLOT_CNT, PagedGenSlab, PagedSlab, ReadyKey, SLOT_PER_PAGE, Slab, SlabKey, WakerSlot,
    WeakHookList,
  };
}
#[cfg(all(feature = "srv", not(target_os = "none")))]
pub mod srv;
/// Transport, network and reactor driver contracts.
///
/// These types belong to the backend contract rather than to the day-to-day
/// runtime handle, so they live behind the `r#trait` path instead of being
/// flattened onto the crate root. `trait` is a Rust keyword, hence the raw
/// identifier: callers write `hio::r#trait::DriverCfg`. Domain drivers such as
/// filesystem, watch and signal keep their own domain module path.
pub mod r#trait {
  pub use hio_trait::{
    DriverCfg, DriverCfgError, DriverPair, IoDriver, Platform, PollMode, ProfileEnv, ReactorKind,
    ReclaimHook, RemoteWake, SetupTier, TcpDriver, UdpDriver, UdsDriver,
  };
}
#[cfg(feature = "sync")]
/// Single-core zero-allocation synchronization primitives.
pub mod sync {
  pub use hio_sync::{
    AbortFut, AbortGuard, AbortSource, AbortToken, AbortedError, AcquireFut, AcquireTimeoutError,
    ClosedError, Gate, GateCloseFut, GateClosed, GateGuard, GateGuardOwned, KeyGate, KeySlotGuard,
    MAX_PERMIT, Mutex, MutexGuard, MutexLockFut, Notified, Notify, OwnedSemaphorePermit, RwLock,
    RwLockReadFut, RwLockReadGuard, RwLockWriteFut, RwLockWriteGuard, Semaphore, SemaphorePermit,
    SendError, TryAcquireError, TryLockError, TryRecvError, TrySendError, Watch, WatchChangedFut,
    WatchClosed, WatchRef, WatchRx, WatchTx, acquire_pair, acquire_pair_timeout, mpsc,
    try_acquire_pair, watch,
  };
}
#[cfg(feature = "tcp")]
pub mod tcp;
/// Timing primitives backed by the active runtime's 4 KB hierarchical wheel.
pub mod time {
  pub use hio_exec::{
    Deadline, Elapsed, Interval, Sleep, Timeout, TimerSlot, cached_now_ns, interval, now_ms,
    now_ns, sleep, sleep_until, timeout, timeout_at, try_cached_now_ns, try_now_ms, try_now_ns,
  };
  #[cfg(not(target_os = "none"))]
  pub use hio_exec::{
    reset_wall_clock, set_wall_clock_us, try_reset_wall_clock, try_set_wall_clock_us,
    try_wall_clock_ms, try_wall_clock_us, wall_clock_ms, wall_clock_us,
  };
}
#[cfg(feature = "cert")]
/// Dynamic single-core TLS certificate store and loader contract.
pub mod cert {
  pub use hio_cert::{
    CertError, CertGuardError, CertPairValidator, CertStore, CertStoreCfg, Clock, HostCertUpsert,
    SharedCfg, SharedQuicServerConfig, SniCertCacheCfg, SniCertStore, StaticCert, SweepHandle,
    SystemClock, client, validate_cert_key_pair, validate_cert_validity,
    validate_pem_bundle_syntax,
  };
  pub use hio_cert_trait::{CertBundle, CertChain, CertLoader, CertScope, ExpiredCert, PrivateKey};
}
#[cfg(feature = "tls")]
/// Unbuffered TLS over any ownership-lending transport.
///
/// The transport stays a type parameter: `hio::tls` does not depend on the TCP
/// slice, so the same stream wraps a TCP connection, a Unix socket or a test
/// transport without pulling a protocol stack into the build.
///
/// The `tls` feature compiles the userspace rustls machine only. The separate
/// `ktls` feature hands record protection to the Linux kernel after the
/// handshake; an offloaded connection neither follows a TLS 1.3 `KeyUpdate` nor
/// tracks the cipher-suite confidentiality limit, so keep long-lived
/// connections on the userspace default.
pub mod tls {
  // `KtlsState` stays visible because it is the return type of
  // `TlsStream::ktls_state()`, and matching its variants is how a caller reads
  // the offload result. The raw key helpers stay reachable through `hio_tls`.
  pub use hio_tls::{
    KtlsState, Result, SecretExtract, SniFuture, SniResolve, SniServerCfg, TlsAcceptor,
    TlsConnector, TlsError, TlsIo, TlsReadHalf, TlsReadIo, TlsSplit, TlsSplitPair, TlsState,
    TlsStream, TlsWriteHalf, USER_TLS_SIZE, is_valid_dns_host, ktls_cipher, ktls_compiled,
    ktls_key_of_raw, ktls_key_of_secret, ktls_version, parse_client_hello_sni,
  };
}
#[cfg(not(target_os = "none"))]
pub mod topo;
#[cfg(feature = "tty")]
/// Terminal capability inspection and RAII raw-mode guards.
pub mod tty {
  pub use hio_trait::{TtyDriver, TtyInfo};
}
#[cfg(feature = "udp")]
pub mod udp;
#[cfg(feature = "uds")]
pub mod uds;
#[cfg(feature = "watch")]
pub mod watch;

#[cfg(not(target_os = "none"))]
pub use hio_exec::{
  BlockingCancel, BlockingHandle, spawn_blocking, try_spawn_blocking,
  try_spawn_blocking_cancellable,
};
pub use hio_exec::{
  ColdStack, Either, JoinHandle, MaybeYield, ReclaimId, ReplayBuffer, Trampoline, WakeHookId,
  cold_pin, cold_stack, debug_cold_pin, join, maybe_yield, need_preempt, register_reclaim,
  register_wake_hook, select, spawn_local, spawn_local_in, trampoline, try_join,
  try_register_reclaim, try_register_wake_hook, try_spawn_local, try_spawn_local_in,
  unregister_reclaim, unregister_wake_hook, yield_now,
};
pub use hio_trait::{Cap, ErrorKind, HardwareProfile, IoError, IoResult, ProfilePreset};
#[cfg(not(target_os = "none"))]
pub use rt::{
  Backend, CoreCtx, CoreIoCtx, CoreIoCtxCfg, PlatDriver, PlatPlatform, PlatWake, Runtime,
  RuntimeBuilder, current_driver, current_io_ctx, run_each, run_each_with, try_current_driver,
  try_current_io_ctx,
};
#[cfg(feature = "mock")]
pub use rt::{MockRuntime, MockRuntimeBuilder, run_each_mock};
#[cfg(all(target_os = "none", feature = "bare"))]
pub use rt::{PlatDriver, PlatPlatform};
#[cfg(all(not(target_os = "none"), feature = "net"))]
pub use rt::{current_net_core, try_current_net_core};
#[cfg(feature = "dns")]
pub use rt::{current_resolver, try_current_resolver};

#[cfg(not(any(
  target_os = "linux",
  target_os = "macos",
  target_os = "windows",
  target_os = "none"
)))]
compile_error!("hio requires linux, macos, windows, or a bare-metal target");

#[cfg(all(target_os = "none", not(feature = "bare")))]
compile_error!("hio on a bare-metal target requires the `bare` feature for its static driver");
