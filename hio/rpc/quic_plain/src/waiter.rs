//! Cancel-safe single-core `!Send` synchronization waiters backed by [`hio_sync::Notify`].

pub(crate) use hio_quic_core::wait::{SingleWaiter, WaitNotify};
