//! Loopback port candidates outside the host kernel ephemeral window.
//!
//! The kernel hands out ephemeral ports from `ip_local_port_range`, whose
//! bounds are host specific: containers commonly lower the floor far below the
//! usual `32768`. A candidate inside that window is claimable by any parallel
//! `bind("127.0.0.1:0")` of another test process during the gap between the
//! probe and the server bind, which showed up as `AddrInUse` rejections and as
//! instances whose `/healthz` never answered. Candidates therefore come from
//! the complement of the reported window, and two suites split that complement
//! by half so they never hand out the same port.
//!
//! Parallel test runners start one process per test, so a process local cursor
//! alone still hands out overlapping ports to adjacent process ids. The cursor
//! state is therefore shared through a small lock-protected file under the
//! temporary directory, and every candidate is probed on both TCP and UDP
//! because cluster peers bind QUIC listeners on the same port block.

use std::{
  env, fs,
  fs::OpenOptions,
  io::{ErrorKind, Write},
  net::{TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  sync::{
    Once, OnceLock,
    atomic::{AtomicU32, Ordering},
  },
  thread,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// Lowest candidate port considered outside the kernel ephemeral window.
const PORT_FLOOR: u16 = 4096;
/// Highest candidate port considered outside the kernel ephemeral window.
const PORT_CEIL: u16 = 65000;
/// Ephemeral floor assumed when the host window is unreadable.
const EPHEMERAL_FLOOR: u16 = 32768;
/// Ephemeral ceiling assumed when the host window is unreadable.
const EPHEMERAL_CEIL: u16 = 60999;
/// Candidate window used when the host leaves no private range.
const FALLBACK_MIN: u16 = 4096;
/// Candidate window used when the host leaves no private range.
const FALLBACK_MAX: u16 = 31999;
/// Smallest private window worth splitting between two suites.
const MIN_SPAN: u16 = 512;
/// Host file reporting the kernel ephemeral port window.
const EPHEMERAL_PATH: &str = "/proc/sys/net/ipv4/ip_local_port_range";
/// Ports the daemon binds by default, so a private candidate never owns one.
const RESERVED_PORT_LI: [u16; 5] = [1521, 3306, 5432, 6379, 9100];
/// Longest wait for the cross-process cursor lock before local fallback.
const LOCK_WAIT: Duration = Duration::from_millis(2_000);
/// Age after which an abandoned cursor lock is reclaimed.
const LOCK_STALE: Duration = Duration::from_secs(10);

/// Shared cursor of the lower private half.
static LOWER: OnceLock<Cursor> = OnceLock::new();
/// Shared cursor of the upper private half.
static UPPER: OnceLock<Cursor> = OnceLock::new();

/// Reads the kernel ephemeral port window, falling back to the Linux default.
fn ephemeral_window() -> (u16, u16) {
  let raw = fs::read_to_string(EPHEMERAL_PATH).unwrap_or_default();
  let mut part = raw
    .split_ascii_whitespace()
    .filter_map(|text| text.parse::<u16>().ok());
  match (part.next(), part.next()) {
    (Some(low), Some(high)) if low > 0 && low < high => (low, high),
    _ => (EPHEMERAL_FLOOR, EPHEMERAL_CEIL),
  }
}

/// Returns the inclusive port window owned by the half chosen by `upper`.
///
/// `upper == false` yields the lower half, owned by the admin UDS suite;
/// `upper == true` yields the upper half, owned by the cluster suite.
fn private_window(upper: bool) -> (u16, u16) {
  let (low, high) = ephemeral_window();
  let below = if low > PORT_FLOOR {
    Some((PORT_FLOOR, low - 1))
  } else {
    None
  };
  let above = if high < PORT_CEIL {
    Some((high + 1, PORT_CEIL))
  } else {
    None
  };
  let (start, end) = match (below, above) {
    (Some((b_start, b_end)), Some((a_start, a_end))) => {
      if a_end.saturating_sub(a_start) > b_end.saturating_sub(b_start) {
        (a_start, a_end)
      } else {
        (b_start, b_end)
      }
    }
    (Some(win), None) | (None, Some(win)) => win,
    (None, None) => (FALLBACK_MIN, FALLBACK_MAX),
  };
  let (start, end) = if end.saturating_sub(start) < MIN_SPAN {
    (FALLBACK_MIN, FALLBACK_MAX)
  } else {
    (start, end)
  };
  let middle = start + (end - start) / 2;
  if upper {
    (middle.saturating_add(1), end)
  } else {
    (start, middle)
  }
}

/// Reports whether `port` is free for both TCP and UDP loopback binds.
///
/// A port the daemon binds by default is never handed out, because another
/// suite booting a daemon with default settings owns it.
pub(crate) fn port_free(port: u16) -> bool {
  !RESERVED_PORT_LI.contains(&port)
    && TcpListener::bind(("127.0.0.1", port)).is_ok()
    && UdpSocket::bind(("127.0.0.1", port)).is_ok()
}

/// Returns the shared cursor of the half chosen by `upper`.
///
/// Parallel tests of one process and parallel test processes share the cursor,
/// so every candidate they publish is distinct even though a candidate is only
/// probed, never held.
pub(crate) fn cursor_for(upper: bool) -> &'static Cursor {
  if upper {
    UPPER.get_or_init(|| Cursor::new(upper))
  } else {
    LOWER.get_or_init(|| Cursor::new(upper))
  }
}

/// Path of the shared cursor state file of `window`.
fn shared_state_path(window: (u16, u16)) -> PathBuf {
  env::temp_dir().join(format!("anydb-port-cursor-{}-{}", window.0, window.1))
}

/// Path of the shared cursor lock file of `window`.
fn shared_lock_path(window: (u16, u16)) -> PathBuf {
  env::temp_dir().join(format!("anydb-port-cursor-{}-{}.lock", window.0, window.1))
}

/// Removes `path` when its owner process is gone or the lock is abandoned.
fn remove_stale_lock(path: &Path) -> bool {
  let pid = fs::read_to_string(path)
    .ok()
    .and_then(|raw| raw.trim().parse::<u32>().ok());
  let age = fs::metadata(path)
    .and_then(|meta| meta.modified())
    .ok()
    .and_then(|modified| modified.elapsed().ok());
  let owner_gone = pid.is_some_and(|pid| !Path::new(&format!("/proc/{pid}")).exists());
  let abandoned = age.is_some_and(|age| age > LOCK_STALE);
  if owner_gone || abandoned {
    fs::remove_file(path).is_ok()
  } else {
    false
  }
}

/// Exclusive cross-process lock guard released when dropped.
struct LockGuard {
  /// Lock file created by this guard.
  path: PathBuf,
}

impl Drop for LockGuard {
  fn drop(&mut self) {
    let _ = fs::remove_file(&self.path);
  }
}

/// Acquires the cross-process lock file `path`, reclaiming abandoned locks.
fn try_lock(path: &Path) -> Option<LockGuard> {
  let deadline = Instant::now() + LOCK_WAIT;
  loop {
    match OpenOptions::new().write(true).create_new(true).open(path) {
      Ok(mut file) => {
        let _ = writeln!(file, "{}", process::id());
        return Some(LockGuard {
          path: path.to_path_buf(),
        });
      }
      Err(err) if err.kind() == ErrorKind::AlreadyExists => {
        if remove_stale_lock(path) {
          continue;
        }
        if Instant::now() >= deadline {
          return None;
        }
        thread::sleep(Duration::from_millis(1));
      }
      Err(_) => return None,
    }
  }
}

/// Desynchronized starting offset used when no shared state exists yet.
fn seed_offset(span: u32) -> u32 {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |delta| u64::try_from(delta.as_nanos()).unwrap_or(0));
  let mixed = nanos ^ u64::from(process::id()).wrapping_mul(0x9e37_79b9);
  u32::try_from(mixed % u64::from(span)).unwrap_or(0)
}

/// Advances and returns the shared offset of `window` by `advance` ports.
fn bump_shared_offset(window: (u16, u16), advance: u32) -> Option<u32> {
  let span = u32::from(window.1 - window.0) + 1;
  let guard = try_lock(&shared_lock_path(window))?;
  let state_path = shared_state_path(window);
  let current = fs::read_to_string(&state_path)
    .ok()
    .and_then(|raw| raw.trim().parse::<u32>().ok())
    .map_or_else(|| seed_offset(span), |offset| offset % span);
  let next = (current + advance) % span;
  let tmp = state_path.with_extension(format!("tmp-{}", process::id()));
  if fs::write(&tmp, format!("{next}\n")).is_err() || fs::rename(&tmp, &state_path).is_err() {
    return None;
  }
  drop(guard);
  Some(current)
}

/// Process-wide candidate allocator of one private port window half.
pub(crate) struct Cursor {
  /// Inclusive port window this cursor allocates from.
  window: (u16, u16),
  /// Next candidate offset inside `window` used only when the lock is unavailable.
  next: AtomicU32,
  /// Guards the one-time seeding of `next`.
  seed: Once,
}

impl Cursor {
  /// Builds a cursor over the private window chosen by `upper`.
  fn new(upper: bool) -> Self {
    Self {
      window: private_window(upper),
      next: AtomicU32::new(0),
      seed: Once::new(),
    }
  }

  /// Inclusive port window this cursor allocates from.
  pub(crate) fn window(&self) -> (u16, u16) {
    self.window
  }

  /// Returns the next local offset when the cross-process cursor lock is unavailable.
  fn local_offset(&self, span: u32, advance: u32) -> u32 {
    self
      .seed
      .call_once(|| self.next.store(seed_offset(span), Ordering::Relaxed));
    self.next.fetch_add(advance, Ordering::Relaxed) % span
  }

  /// Returns the base candidate of the next `len`-port block.
  ///
  /// The cursor advances by `len` per call, so two published blocks never
  /// overlap. A block that would leave `window` must be skipped by the caller.
  pub(crate) fn next_port(&self, len: u16) -> u16 {
    let (start, end) = self.window;
    let span = u32::from(end - start) + 1;
    let advance = u32::from(len.max(1));
    let step =
      bump_shared_offset(self.window, advance).unwrap_or_else(|| self.local_offset(span, advance));
    start + u16::try_from(step).unwrap_or(0)
  }
}
