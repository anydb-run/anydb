//! Zero-downtime restart support.
//!
//! Three layers cooperate:
//!
//! 1. [`hio_quic_dcid::DcidRoute`] defines the QUIC DCID layout a server-issued connection id
//!    carries, and [`BpfProg`] builds the `SK_REUSEPORT` routing program from
//!    it. Both are platform independent and unit tested everywhere.
//! 2. `KernelRouter` (Linux only) creates the BPF maps, loads the program,
//!    attaches it and flips `active_gen`. It is the accelerated path and needs
//!    `CAP_BPF` / `CAP_NET_ADMIN`.
//! 3. `handoff_listener` transfers listener or map descriptors over a Unix
//!    control channel with `SCM_RIGHTS`. It is the fallback used on macOS and
//!    on unprivileged Linux, and it also carries the BPF map descriptors
//!    between two privileged instances.
//!
//! Systemd readiness, reload and stopping notifications are provided by
//! `sd_reload` through [`PlatformReload`], avoiding a second notification client.

mod bpf;
mod controller;
mod error;
#[cfg(unix)]
mod handover;
#[cfg(target_os = "linux")]
mod kernel;

// Routing view used by the Linux kernel path to index the socket array.
#[cfg(target_os = "linux")]
pub(crate) use hio_quic_dcid::DcidRoute;
pub(crate) use hio_quic_dcid::{
  CORE_SLOT_CNT, DCID_TAG, GEN_CNT, SHORT_CORE_OFF, SHORT_GEN_OFF, SHORT_PREFIX_LEN, SHORT_TAG_OFF,
};

#[cfg(feature = "test-support")]
pub use self::bpf::SimCtx;
#[cfg(target_os = "linux")]
pub use self::controller::LinuxReload;
#[cfg(unix)]
pub use self::handover::{
  CtrlKind, bind_ctrl, decode_ctrl, encode_ctrl, handoff_listener, recv_ack, recv_fd_li,
  recv_listener, recv_listener_li, send_ack, send_fd_li,
};
#[cfg(target_os = "linux")]
pub use self::kernel::{KernelRouter, MIGRATE_REQ_HINT, migrate_req_enabled};
pub use self::{
  bpf::{BpfInsn, BpfProg},
  controller::{
    CoreDrainAck, DrainFut, DrainGate, DrainGuard, GracefulReload, ListenFd, PlatformReload,
    ReloadCfg, ReloadOutcome, RestartController, Signal, WarnReload, parse_listen_env, platform,
  },
  error::{RestartError, Result},
};
