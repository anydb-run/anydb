//! In-poll heap-resident trampoline for nested routine and trigger execution.
//!
//! Nested trigger and PL/pgSQL invocations re-enter SQL execution, which can
//! recurse up to `DEFAULT_MAX_STACK_DEPTH = 256` levels. Driving sub-frames
//! through [`RoutineTrampoline`] (backed by [`hio_exec::Trampoline`]) keeps
//! every nested poll at O(1) native stack depth inside the caller's single
//! `poll_fn` loop, preserving `Waker` propagation and `MockRuntime` /
//! `Waker::noop()` compatibility without spawning detached tasks.

use hio_exec::Trampoline;

/// Shared per-statement heap stack of boxed futures driven in a single `poll_fn` loop.
pub(crate) type RoutineTrampoline = Trampoline;
