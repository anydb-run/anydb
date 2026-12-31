#![cfg(target_os = "windows")]

//! Reserved completion keys of one private completion port.
//!
//! An ordinary submission is resolved through its overlapped pointer alone, so
//! its record carries [`SLOT_COMPLETION_KEY`]; every record the loop itself
//! must recognise carries a sentinel key. All sentinels sit at the very top of
//! the `usize` key range, which no user-mode allocation can reach, so a
//! sentinel never collides with a slot address. Each sentinel takes one step
//! below [`WAKE_KEY`], so no two sentinels share a value; the `const`
//! assertions at the bottom pin that mutual distinctness at compile time.

/// Completion key of a slot completion posted by the loop itself.
///
/// Real overlapped I/O relies on the overlapped pointer alone, so every such
/// submission uses this key; [`WAKE_KEY`] stays reserved for a wake record.
pub(crate) const SLOT_COMPLETION_KEY: usize = 0;

/// Completion key the loop uses to tell a wake record from an I/O completion.
///
/// A real submission stores a slot address, and no user-mode allocation can
/// reach `usize::MAX`, so the sentinel never collides with a slot.
pub(crate) const WAKE_KEY: usize = usize::MAX;

/// Completion key the wait completion packet delivers to the loop's port.
///
/// It sits directly below [`WAKE_KEY`], so a wake record and a ring sentinel
/// never share a key.
#[cfg(feature = "fs")]
pub(crate) const IORING_KEY: usize = WAKE_KEY - 1;

/// Completion key of one wait-completion-packet record.
///
/// It sits two steps below [`WAKE_KEY`] and one above [`MOUNT_NOTIFY_KEY`], so
/// no two sentinels share a value and none can collide with a slot address.
#[cfg(feature = "watch")]
pub(crate) const WAIT_PACKET_KEY: usize = WAKE_KEY - 2;

/// Completion key of one volume-interface notification record.
///
/// The `CM_Register_Notification` callback posts it from a system thread, so
/// the mount watch reaches the loop as an ordinary completion record instead of
/// a background thread. It sits three steps below [`WAKE_KEY`], beneath both
/// the ring and wait-packet sentinels.
#[cfg(feature = "watch")]
pub(crate) const MOUNT_NOTIFY_KEY: usize = WAKE_KEY - 3;

// No two sentinels may share a completion key, or the loop would misroute a
// record to the wrong handler. The stepped encoding above makes a collision a
// definition mistake, so every reachable pair is pinned here per feature build.
const _: () = assert!(SLOT_COMPLETION_KEY != WAKE_KEY);
#[cfg(feature = "fs")]
const _: () = assert!(IORING_KEY != SLOT_COMPLETION_KEY && IORING_KEY != WAKE_KEY);
#[cfg(feature = "watch")]
const _: () = assert!(WAIT_PACKET_KEY != SLOT_COMPLETION_KEY && WAIT_PACKET_KEY != WAKE_KEY);
#[cfg(feature = "watch")]
const _: () = assert!(MOUNT_NOTIFY_KEY != SLOT_COMPLETION_KEY && MOUNT_NOTIFY_KEY != WAKE_KEY);
#[cfg(feature = "watch")]
const _: () = assert!(WAIT_PACKET_KEY != MOUNT_NOTIFY_KEY);
#[cfg(all(feature = "fs", feature = "watch"))]
const _: () = assert!(IORING_KEY != WAIT_PACKET_KEY && IORING_KEY != MOUNT_NOTIFY_KEY);
