//! Forwarding macros routing [`LinuxDriver`](super::LinuxDriver) calls to the active backend.

/// Forwards one driver-only call to the event loop compiled into this build.
macro_rules! forward {
  ($self:expr, |$driver:ident| $call:expr) => {
    match $self {
      #[cfg(feature = "uring")]
      Self::Uring($driver) => $call,
      #[cfg(feature = "poll")]
      Self::Poll($driver) => $call,
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *$self {},
    }
  };
}

/// Forwards one driver-only call, wrapping its value in the matching variant of
/// `$out_ty`.
macro_rules! forward_variant {
  ($self:expr, $out_ty:ident, |$driver:ident| $call:expr) => {
    match $self {
      #[cfg(feature = "uring")]
      Self::Uring($driver) => $out_ty::Uring($call),
      #[cfg(feature = "poll")]
      Self::Poll($driver) => $out_ty::Poll($call),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *$self {},
    }
  };
}

/// Forwards one driver-only call whose success value maps into the matching
/// variant of `$out_ty`.
#[cfg(any(feature = "net", feature = "fs", feature = "uds", feature = "watch"))]
macro_rules! forward_map {
  ($self:expr, $out_ty:ident, |$driver:ident| $call:expr) => {
    match $self {
      #[cfg(feature = "uring")]
      Self::Uring($driver) => $call.map($out_ty::Uring),
      #[cfg(feature = "poll")]
      Self::Poll($driver) => $call.map($out_ty::Poll),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *$self {},
    }
  };
}

/// Forwards one call on an explicit backend enum, binding both variants.
///
/// The handle enums expose the same accessors on both backends, so the two
/// arms differ only in the variant they bind.
macro_rules! forward_enum {
  ($value:expr, $ty:ident, |$inner:ident| $call:expr) => {
    match $value {
      #[cfg(feature = "uring")]
      $ty::Uring($inner) => $call,
      #[cfg(feature = "poll")]
      $ty::Poll($inner) => $call,
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *$value {},
    }
  };
}

/// Forwards one call on an explicit backend enum, answering `$fallback` on the
/// readiness variant.
#[cfg(feature = "tcp")]
macro_rules! forward_enum_or {
  ($value:expr, $ty:ident, |$inner:ident| $call:expr, $fallback:expr) => {
    match $value {
      #[cfg(feature = "uring")]
      $ty::Uring($inner) => $call,
      #[cfg(feature = "poll")]
      $ty::Poll(_) => $fallback,
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *$value {},
    }
  };
}

/// Returns the future of an operation that names no handle.
#[cfg(any(feature = "fs", feature = "signal", feature = "watch"))]
macro_rules! forward_async {
  ($self:expr, |$driver:ident| $call:expr) => {{
    #[cfg(all(feature = "uring", feature = "poll"))]
    {
      match $self {
        Self::Uring($driver) => $crate::select::fut::BackendFut::uring($call),
        Self::Poll($driver) => $crate::select::fut::BackendFut::poll($call),
      }
    }
    #[cfg(all(feature = "uring", not(feature = "poll")))]
    {
      let Self::Uring($driver) = $self;
      $call
    }
    #[cfg(all(feature = "poll", not(feature = "uring")))]
    {
      let Self::Poll($driver) = $self;
      $call
    }
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    {
      async move { match *$self {} }
    }
  }};
}

/// Returns the mapped future of an operation that names no handle.
#[cfg(any(feature = "fs", feature = "uds"))]
macro_rules! forward_async_map {
  (
    $self:expr,
    |$driver:ident| $call:expr,
    |$uring_pat:pat_param| $map_uring:expr,
    |$poll_pat:pat_param| $map_poll:expr
  ) => {{
    #[cfg(all(feature = "uring", feature = "poll"))]
    {
      match $self {
        Self::Uring($driver) => {
          $crate::select::fut::BackendFut::uring($crate::select::fut::mapped($call, |$uring_pat| {
            $map_uring
          }))
        }
        Self::Poll($driver) => {
          $crate::select::fut::BackendFut::poll($crate::select::fut::mapped($call, |$poll_pat| {
            $map_poll
          }))
        }
      }
    }
    #[cfg(all(feature = "uring", not(feature = "poll")))]
    {
      let Self::Uring($driver) = $self;
      $crate::select::fut::mapped($call, |$uring_pat| $map_uring)
    }
    #[cfg(all(feature = "poll", not(feature = "uring")))]
    {
      let Self::Poll($driver) = $self;
      $crate::select::fut::mapped($call, |$poll_pat| $map_poll)
    }
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    {
      async move { match *$self {} }
    }
  }};
}

#[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
/// Returns the future of an operation on one handle, or `$or` for a foreign one.
macro_rules! forward_async_pair {
  (
    $self:expr,
    $handle:expr,
    $ty:ident,
    |$driver:ident, $inner:ident| $call:expr,
    $or:expr
  ) => {{
    #[cfg(all(feature = "uring", feature = "poll"))]
    {
      match ($self, $handle) {
        (Self::Uring($driver), $ty::Uring($inner)) => $crate::select::fut::BackendFut::uring($call),
        (Self::Poll($driver), $ty::Poll($inner)) => $crate::select::fut::BackendFut::poll($call),
        _ => $crate::select::fut::BackendFut::ready($or),
      }
    }
    #[cfg(all(feature = "uring", not(feature = "poll")))]
    {
      let (Self::Uring($driver), $ty::Uring($inner)) = ($self, $handle);
      $call
    }
    #[cfg(all(feature = "poll", not(feature = "uring")))]
    {
      let (Self::Poll($driver), $ty::Poll($inner)) = ($self, $handle);
      $call
    }
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    {
      let _ = $handle;
      async move { match *$self {} }
    }
  }};
}

#[cfg(any(feature = "tcp", feature = "uds"))]
/// Returns the mapped future of an operation on one handle.
macro_rules! forward_async_pair_map {
  (
    $self:expr,
    $handle:expr,
    $ty:ident,
    |$driver:ident, $inner:ident| $call:expr,
    |$uring_pat:pat_param| $map_uring:expr,
    |$poll_pat:pat_param| $map_poll:expr,
    $or:expr
  ) => {{
    #[cfg(all(feature = "uring", feature = "poll"))]
    {
      match ($self, $handle) {
        (Self::Uring($driver), $ty::Uring($inner)) => {
          $crate::select::fut::BackendFut::uring($crate::select::fut::mapped($call, |$uring_pat| {
            $map_uring
          }))
        }
        (Self::Poll($driver), $ty::Poll($inner)) => {
          $crate::select::fut::BackendFut::poll($crate::select::fut::mapped($call, |$poll_pat| {
            $map_poll
          }))
        }
        _ => $crate::select::fut::BackendFut::ready($or),
      }
    }
    #[cfg(all(feature = "uring", not(feature = "poll")))]
    {
      let (Self::Uring($driver), $ty::Uring($inner)) = ($self, $handle);
      $crate::select::fut::mapped($call, |$uring_pat| $map_uring)
    }
    #[cfg(all(feature = "poll", not(feature = "uring")))]
    {
      let (Self::Poll($driver), $ty::Poll($inner)) = ($self, $handle);
      $crate::select::fut::mapped($call, |$poll_pat| $map_poll)
    }
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    {
      let _ = $handle;
      async move { match *$self {} }
    }
  }};
}

/// Returns the future of an operation on two handles.
#[cfg(all(feature = "tcp", feature = "fs"))]
macro_rules! forward_async_triple {
  (
    $self:expr,
    $first:expr,
    $first_ty:ident,
    $second:expr,
    $second_ty:ident,
    |$driver:ident, $first_in:ident, $second_in:ident| $call:expr,
    $or:expr
  ) => {{
    #[cfg(all(feature = "uring", feature = "poll"))]
    {
      match ($self, $first, $second) {
        (Self::Uring($driver), $first_ty::Uring($first_in), $second_ty::Uring($second_in)) => {
          $crate::select::fut::BackendFut::uring($call)
        }
        (Self::Poll($driver), $first_ty::Poll($first_in), $second_ty::Poll($second_in)) => {
          $crate::select::fut::BackendFut::poll($call)
        }
        _ => $crate::select::fut::BackendFut::ready($or),
      }
    }
    #[cfg(all(feature = "uring", not(feature = "poll")))]
    {
      let (Self::Uring($driver), $first_ty::Uring($first_in), $second_ty::Uring($second_in)) =
        ($self, $first, $second);
      $call
    }
    #[cfg(all(feature = "poll", not(feature = "uring")))]
    {
      let (Self::Poll($driver), $first_ty::Poll($first_in), $second_ty::Poll($second_in)) =
        ($self, $first, $second);
      $call
    }
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    {
      let _ = ($first, $second);
      async move { match *$self {} }
    }
  }};
}

#[cfg(any(feature = "tcp", feature = "udp"))]
/// Returns the mapped future of an operation on two handles.
macro_rules! forward_async_triple_map {
  (
    $self:expr,
    $first:expr,
    $first_ty:ident,
    $second:expr,
    $second_ty:ident,
    |$driver:ident, $first_in:ident, $second_in:ident| $call:expr,
    |$uring_pat:pat_param| $map_uring:expr,
    |$poll_pat:pat_param| $map_poll:expr,
    $or:expr
  ) => {{
    #[cfg(all(feature = "uring", feature = "poll"))]
    {
      match ($self, $first, $second) {
        (Self::Uring($driver), $first_ty::Uring($first_in), $second_ty::Uring($second_in)) => {
          $crate::select::fut::BackendFut::uring($crate::select::fut::mapped($call, |$uring_pat| {
            $map_uring
          }))
        }
        (Self::Poll($driver), $first_ty::Poll($first_in), $second_ty::Poll($second_in)) => {
          $crate::select::fut::BackendFut::poll($crate::select::fut::mapped($call, |$poll_pat| {
            $map_poll
          }))
        }
        _ => $crate::select::fut::BackendFut::ready($or),
      }
    }
    #[cfg(all(feature = "uring", not(feature = "poll")))]
    {
      let (Self::Uring($driver), $first_ty::Uring($first_in), $second_ty::Uring($second_in)) =
        ($self, $first, $second);
      $crate::select::fut::mapped($call, |$uring_pat| $map_uring)
    }
    #[cfg(all(feature = "poll", not(feature = "uring")))]
    {
      let (Self::Poll($driver), $first_ty::Poll($first_in), $second_ty::Poll($second_in)) =
        ($self, $first, $second);
      $crate::select::fut::mapped($call, |$poll_pat| $map_poll)
    }
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    {
      let _ = ($first, $second);
      async move { match *$self {} }
    }
  }};
}

/// Forwards one driver-and-handle call, rejecting a handle of the other loop.
#[cfg(any(feature = "net", feature = "watch"))]
macro_rules! forward_pair {
  ($self:expr, $handle:expr, $ty:ident, |$driver:ident, $inner:ident| $call:expr) => {
    forward_pair_or!(
      $self,
      $handle,
      $ty,
      |$driver, $inner| $call,
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  };
}

/// Forwards one driver-and-handle call, answering `$or` on a foreign handle.
#[cfg(any(feature = "net", feature = "watch"))]
macro_rules! forward_pair_or {
  ($self:expr, $handle:expr, $ty:ident, |$driver:ident, $inner:ident| $call:expr, $or:expr) => {
    match ($self, $handle) {
      #[cfg(feature = "uring")]
      (Self::Uring($driver), $ty::Uring($inner)) => $call,
      #[cfg(feature = "poll")]
      (Self::Poll($driver), $ty::Poll($inner)) => $call,
      #[cfg(all(feature = "uring", feature = "poll"))]
      _ => $or,
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => {
        let _ = $handle;
        match *$self {}
      }
    }
  };
}

/// Forwards one driver-and-handle call whose success value maps into the
/// matching variant of `$out_ty`, rejecting a handle of the other loop.
#[cfg(feature = "net")]
macro_rules! forward_pair_map {
  (
    $self:expr,
    $handle:expr,
    $handle_ty:ident,
    $out_ty:ident,
    |$driver:ident, $inner:ident| $call:expr
  ) => {
    match ($self, $handle) {
      #[cfg(feature = "uring")]
      (Self::Uring($driver), $handle_ty::Uring($inner)) => $call.map($out_ty::Uring),
      #[cfg(feature = "poll")]
      (Self::Poll($driver), $handle_ty::Poll($inner)) => $call.map($out_ty::Poll),
      #[cfg(all(feature = "uring", feature = "poll"))]
      _ => Err(foreign_handle(TXT_FOREIGN_HANDLE)),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => {
        let _ = $handle;
        match *$self {}
      }
    }
  };
}
