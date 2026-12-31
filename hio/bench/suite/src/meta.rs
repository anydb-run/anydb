//! Profile and row metadata of the benchmark harness.

use super::*;

/// Coarse tuning intent a row was measured with.
///
/// The tag mirrors [`hio::ProfilePreset`] and adds nothing to the runtime; it
/// only makes the preset a first-class grouping dimension for `mdGen.js`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PresetTag {
  /// Conservative defaults derived from the detected topology.
  #[default]
  Balanced,
  /// Tail-latency oriented tick and in-flight budget.
  Latency,
  /// Bulk-throughput oriented ring and in-flight budget.
  Throughput,
  /// Resident-memory oriented ring and blocking-pool bound.
  LowMemory,
}

/// Wait policy a row's runtime actually used.
///
/// This mirrors `hio::r#trait::PollMode` without its payload, so the polling budget
/// lives in [`ProfileMeta::poll_us`] and the enum stays a plain JSON tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PollTag {
  /// Park in the kernel until a completion arrives.
  #[default]
  Interrupt,
  /// Reap completions from user space for a bounded budget.
  BusyPoll,
  /// Let a kernel submission-polling thread reap completions.
  SqPoll,
  /// Poll the completion queue from the submission path.
  IoPoll,
}

/// Effective hardware profile and backend capabilities of one measured row.
///
/// [`hio::Runtime::profile`] reports what the driver and kernel accepted, not
/// what the caller requested, and `hio::Runtime::cap` reports the probed
/// capability set. `mdGen.js` puts these fields into its fairness key, so rows
/// measured under a different page size, preset, wait policy, NAPI state or
/// ring geometry never enter the same average.
///
/// Every field has a serde default, so a row meta written before this summary
/// existed still deserializes: the missing object becomes `None` on
/// [`RowMeta::profile`], and a partially written object keeps its zero values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ProfileMeta {
  /// Preset the row requested; the effective values below may differ.
  pub preset: PresetTag,
  /// Base page size the kernel maps and reclaims.
  pub page_byte: u32,
  /// Alignment a direct or unbuffered transfer needs.
  pub io_align: u32,
  /// Logical CPUs whose physical core is a performance core.
  pub perf_cpu_cnt: u32,
  /// Logical CPUs whose physical core is an efficiency core.
  pub eff_cpu_cnt: u32,
  /// Upper bound of blocking worker threads.
  pub max_blocking: u32,
  /// Effective submission queue depth.
  pub sq_cap: u32,
  /// Effective wait policy.
  pub poll_mode: PollTag,
  /// Busy-poll or submission-poll budget in microseconds; zero otherwise.
  pub poll_us: u32,
  /// Socket busy-poll budget in microseconds.
  pub net_busy_poll_us: u32,
  /// Whether the network completion path actually uses NAPI polling.
  pub napi: bool,
  /// Whether the backend can run an in-kernel submission-polling thread.
  pub cap_sqpoll: bool,
  /// Whether the backend can poll file completions.
  pub cap_iopoll: bool,
  /// Whether the backend advertises NAPI busy polling.
  pub cap_napi: bool,
}

impl From<ProfilePreset> for PresetTag {
  #[inline]
  fn from(preset: ProfilePreset) -> Self {
    match preset {
      ProfilePreset::Balanced => Self::Balanced,
      ProfilePreset::Latency => Self::Latency,
      ProfilePreset::Throughput => Self::Throughput,
      ProfilePreset::LowMemory => Self::LowMemory,
    }
  }
}

impl ProfileMeta {
  /// Captures the effective profile and capabilities one runtime reports.
  pub(crate) fn capture(preset: PresetTag, profile: HardwareProfile, cap: Cap) -> Self {
    let (poll_mode, poll_us) = match profile.poll_mode {
      PollMode::Interrupt => (PollTag::Interrupt, 0),
      PollMode::BusyPoll { us } => (PollTag::BusyPoll, us),
      PollMode::SqPoll { idle_us } => (PollTag::SqPoll, idle_us),
      PollMode::IoPoll => (PollTag::IoPoll, 0),
    };
    Self {
      preset,
      page_byte: profile.page_byte,
      io_align: profile.io_align,
      perf_cpu_cnt: profile.perf_cpu_cnt as u32,
      eff_cpu_cnt: profile.eff_cpu_cnt as u32,
      max_blocking: profile.max_blocking_thread.get() as u32,
      sq_cap: profile.sq_cap,
      poll_mode,
      poll_us,
      net_busy_poll_us: profile.net_busy_poll_us,
      napi: profile.napi,
      cap_sqpoll: cap.sqpoll,
      cap_iopoll: cap.iopoll,
      cap_napi: cap.napi,
    }
  }
}

/// Compile-time and host conditions one result row was measured under.
///
/// Two rows of the same scene are only comparable when the fair dimensions
/// match, so `mdGen.js` groups by the `direct`, `thread` and `profile` fields
/// instead of averaging a direct row with a buffered one, a single-thread row
/// with a multi-thread one, or one hardware preset with another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RowMeta {
  /// Library and version tag of the measured implementation.
  pub version: Cow<'static, str>,
  /// Cargo feature that compiled this implementation in.
  pub feature: Cow<'static, str>,
  /// Worker threads of the runtime the row was measured on, zero when the
  /// implementation has no runtime of its own.
  pub thread: u64,
  /// Event reactor below the runtime: `io_uring`, `epoll`, `kqueue`, `iocp`,
  /// `hio_exec` or `none` for a pure userspace path.
  pub reactor: Cow<'static, str>,
  /// Whether the file path bypasses the page cache.
  pub direct: bool,
  /// Whether the implementation was built with a SIMD backend.
  pub simd: bool,
  /// Why this row was not measured on the current host; empty when measured.
  pub skip_reason: Cow<'static, str>,
  /// Effective hardware profile and capabilities, absent for rows whose
  /// implementation has no hio hardware profile.
  #[serde(default)]
  pub profile: Option<ProfileMeta>,
}

impl RowMeta {
  /// Builds a measured row meta tag.
  #[inline]
  pub const fn new(
    version: &'static str,
    feature: &'static str,
    thread: u64,
    reactor: &'static str,
    direct: bool,
  ) -> Self {
    Self {
      version: Cow::Borrowed(version),
      feature: Cow::Borrowed(feature),
      thread,
      reactor: Cow::Borrowed(reactor),
      direct,
      simd: false,
      skip_reason: Cow::Borrowed(""),
      profile: None,
    }
  }

  /// Marks this row as skipped with `reason` on the current host.
  #[inline]
  pub fn skipped(mut self, reason: &'static str) -> Self {
    self.skip_reason = Cow::Borrowed(reason);
    self
  }

  /// Attaches the effective runtime profile of this row.
  #[inline]
  pub const fn with_profile(mut self, profile: ProfileMeta) -> Self {
    self.profile = Some(profile);
    self
  }
}

impl Default for RowMeta {
  fn default() -> Self {
    Self::new("", "", 0, "", false)
  }
}
