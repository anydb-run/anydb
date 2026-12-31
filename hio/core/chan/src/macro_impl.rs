//! Shared `macro_rules!` helpers for the channel endpoints and flavors.
//!
//! Every handle family repeats the same queue-statistics accessors, the same
//! `Arc` clone/drop refcount bookkeeping, and the same weak-handle upgrade. The
//! macros below keep those contracts in one place so a change lands once.

/// Emits the seven queue-statistics accessors delegated to `self.$field`.
macro_rules! impl_stat_accessors {
  ($field:ident, $closed:ident, $closed_doc:literal) => {
    /// Number of items currently buffered in the queue.
    #[inline]
    pub fn len(&self) -> usize {
      self.$field.len()
    }

    /// Logical queue capacity, or `None` for unbounded flavors.
    #[inline]
    pub fn cap(&self) -> Option<usize> {
      self.$field.cap()
    }

    /// Returns `true` when the queue currently holds zero items.
    #[inline]
    pub fn is_empty(&self) -> bool {
      self.$field.is_empty()
    }

    /// Returns `true` when bounded capacity is currently full.
    #[inline]
    pub fn is_full(&self) -> bool {
      self.$field.is_full()
    }

    #[doc = $closed_doc]
    #[inline]
    pub fn is_closed(&self) -> bool {
      self.$field.$closed()
    }

    /// Current active sender handle count.
    #[inline]
    pub fn tx_cnt(&self) -> usize {
      self.$field.tx_cnt()
    }

    /// Current active receiver handle count.
    #[inline]
    pub fn rx_cnt(&self) -> usize {
      self.$field.rx_cnt()
    }
  };
}

/// Emits the queue-statistics accessors shared by every endpoint handle.
///
/// `$closed` selects the close probe (`is_tx_closed` for senders,
/// `is_rx_closed` for receivers) and `$closed_doc` documents it for that end.
macro_rules! impl_endpoint_accessor {
  ($ty:ident, $bound:path, $closed:ident, $closed_doc:literal) => {
    impl<F: $bound> $ty<F> {
      /// Registers a 1 Hz idle block reclaim hook on the current `hio_exec` core.
      #[cfg(feature = "rt")]
      pub fn register_reclaim(&self) -> Result<hio_exec::ReclaimId, hio_exec::ExecError>
      where
        F: 'static,
        F::Queue: TrimSpare,
      {
        register_shared_reclaim(&self.shared)
      }

      impl_stat_accessors!(shared, $closed, $closed_doc);
    }
  };
}

/// Emits the queue-statistics accessors shared by `LocalTx` and `LocalRx`.
macro_rules! impl_local_accessor {
  ($ty:ident, $closed_doc:literal) => {
    impl<F: Flavor> $ty<F> {
      impl_stat_accessors!(inner, is_closed, $closed_doc);
    }
  };
}

/// Emits the shared `Drop` refcount release of one endpoint handle.
macro_rules! impl_endpoint_drop {
  ($ty:ident, $bound:path, $dec:ident) => {
    impl<F: $bound> Drop for $ty<F> {
      #[inline]
      fn drop(&mut self) {
        self.shared.$dec();
      }
    }
  };
}

/// Emits the shared `Clone` refcount claim of one shared endpoint handle.
macro_rules! impl_endpoint_clone {
  ($ty:ident, $bound:path, $inc:ident) => {
    impl<F: $bound> Clone for $ty<F> {
      #[inline]
      fn clone(&self) -> Self {
        self.shared.$inc();
        Self {
          shared: Arc::clone(&self.shared),
        }
      }
    }
  };
}

/// Emits the weak-handle upgrade and `Clone` for one sender or receiver family.
///
/// `$inc` is the fallible count bump of the strong handle; it fails once the
/// last strong endpoint of that end has already dropped.
macro_rules! impl_weak_handle {
  ($ty:ident, $strong:ident, $bound:path, $inc:ident, $doc:literal) => {
    impl<F: $bound> $ty<F> {
      #[doc = $doc]
      #[inline]
      pub fn upgrade(&self) -> Option<$strong<F>> {
        let arc = self.shared.upgrade()?;
        arc.$inc().then(|| $strong::from_shared(arc))
      }
    }

    impl<F: $bound> Clone for $ty<F> {
      #[inline]
      fn clone(&self) -> Self {
        Self {
          shared: Weak::clone(&self.shared),
        }
      }
    }
  };
}

/// Implements `BlockTx` for one blocking sender handle.
macro_rules! impl_block_tx_trait {
  ($ty:ident, $bound:path) => {
    impl<F: $bound> BlockTx<F::Item> for $ty<F> {
      #[inline]
      fn try_send(&self, item: F::Item) -> Result<(), TrySendErr<F::Item>> {
        $ty::try_send(self, item)
      }

      #[inline]
      fn send(&self, item: F::Item) -> Result<(), SendErr<F::Item>> {
        $ty::send(self, item)
      }

      #[inline]
      fn send_timeout(&self, item: F::Item, dur: Duration) -> Result<(), SendTimeoutErr<F::Item>> {
        $ty::send_timeout(self, item, dur)
      }
    }
  };
}

/// Implements `BlockRx` for one blocking receiver handle.
macro_rules! impl_block_rx_trait {
  ($ty:ident, $bound:path) => {
    impl<F: $bound> BlockRx<F::Item> for $ty<F> {
      #[inline]
      fn try_recv(&self) -> Result<F::Item, TryRecvErr> {
        $ty::try_recv(self)
      }

      #[inline]
      fn recv(&self) -> Result<F::Item, RecvErr> {
        $ty::recv(self)
      }

      #[inline]
      fn recv_timeout(&self, dur: Duration) -> Result<F::Item, RecvTimeoutErr> {
        $ty::recv_timeout(self, dur)
      }
    }
  };
}

/// Implements `AsyncTxOp` for one async sender handle.
macro_rules! impl_async_tx_trait {
  ($ty:ident, $bound:path) => {
    impl<F: $bound> AsyncTxOp<F::Item> for $ty<F> {
      #[inline]
      fn try_send(&self, item: F::Item) -> Result<(), TrySendErr<F::Item>> {
        $ty::try_send(self, item)
      }

      #[inline]
      fn send(
        &mut self,
        item: F::Item,
      ) -> impl Future<Output = Result<(), SendErr<F::Item>>> + use<'_, F> {
        $ty::send(self, item)
      }
    }
  };
}

/// Implements `AsyncRxOp` for one async receiver handle.
macro_rules! impl_async_rx_trait {
  ($ty:ident, $bound:path) => {
    impl<F: $bound> AsyncRxOp<F::Item> for $ty<F> {
      #[inline]
      fn try_recv(&self) -> Result<F::Item, TryRecvErr> {
        $ty::try_recv(self)
      }

      #[inline]
      fn recv(&mut self) -> impl Future<Output = Result<F::Item, RecvErr>> + use<'_, F> {
        $ty::recv(self)
      }
    }
  };
}

/// Implements `QueueConstruct` for queues built with an explicit capacity.
macro_rules! impl_queue_construct_cap {
  ($($q:ty),+ $(,)?) => {
    $(
      impl<T: Send> QueueConstruct for $q {
        #[inline]
        fn build(cap: usize) -> Self {
          Self::new(cap)
        }
      }
    )+
  };
}

/// Implements `QueueConstruct` for queues with a single fixed shape.
macro_rules! impl_queue_construct_unit {
  ($($q:ty),+ $(,)?) => {
    $(
      impl<T: Send> QueueConstruct for $q {
        #[inline]
        fn build(_cap: usize) -> Self {
          Self::new()
        }
      }
    )+
  };
}
