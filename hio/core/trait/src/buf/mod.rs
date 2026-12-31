//! Buffer ownership contracts: hand-off, raw decomposition and batching.
//!
//! A completion-based runtime keeps a buffer alive while the kernel touches it.
//! [`IoBuf`] decomposes a buffer into an owner token plus the address and
//! length the kernel needs, and [`IoBuf::from_raw`] rebuilds the original owner
//! afterwards.
//!
//! Decomposition exists because handing a `Unique` (the pointer inside `Vec`,
//! `Box` and `String`) to foreign code makes Miri's Tree Borrows model report
//! an illegal retag: the unique reference is left in a location nobody owns.
//! Rebuilding from the raw parts instead yields a pointer with write and free
//! provenance, which the kernel may use and the allocator may release.

use core::{mem::MaybeUninit, net::SocketAddr, ptr};

mod guard;
mod imp;
mod raw;

pub use guard::{
  BatchMutRawGuard, BatchRawGuard, BufRawGuard, RawGuard, VecMutRawGuard, VecRawGuard,
};

/// Read-only buffer whose storage is stable until it is reclaimed.
///
/// # Safety
///
/// * The bytes returned by [`IoBuf::as_init`] must never change address while
///   the value is alive; the kernel keeps the address returned by
///   [`IoBuf::into_raw`] after that call returns.
/// * [`IoBuf::into_raw`] must move the whole owner into `Raw`, so the returned
///   pointer is valid for `len` readable bytes and no other owner may free or
///   write to that allocation while the token is alive. Coexisting read-only
///   borrows, such as the `Copy` reference used by `&'static [u8]`, are fine.
/// * [`IoBuf::from_raw`] must accept exactly a token produced by one
///   un-restored [`IoBuf::into_raw`] or [`IoBufMut::into_raw_mut`] call, since
///   a scatter/gather container and its panic guard restore both kinds of
///   token through this one method, and rebuild an equivalent buffer without
///   touching the allocation's contents beyond reading its metadata.
#[diagnostic::on_unimplemented(
  message = "`{Self}` cannot be handed to a hio runtime as a read buffer",
  label = "`IoBuf` is not implemented for `{Self}`",
  note = "use `Vec<u8>`, `Box<[u8]>`, `Box<[u8; N]>`, `String`, `&'static [u8]` or `&'static str`, or implement `IoBuf` for an address-stable type"
)]
pub unsafe trait IoBuf: 'static {
  /// Owner token that keeps the allocation alive while the kernel works.
  type Raw: 'static;

  /// Initialized prefix the kernel may read.
  fn as_init(&self) -> &[u8];

  /// Address of the initialized prefix.
  #[inline]
  fn buf_ptr(&self) -> *const u8 {
    self.as_init().as_ptr()
  }

  /// Length of the initialized prefix.
  #[inline]
  fn buf_len(&self) -> usize {
    self.as_init().len()
  }

  /// Whether no byte is initialized.
  #[inline]
  fn is_empty(&self) -> bool {
    self.buf_len() == 0
  }

  /// Splits the buffer into its owner token, data address and length.
  fn into_raw(self) -> (Self::Raw, *const u8, usize);

  /// Rebuilds a buffer from a token produced by [`IoBuf::into_raw`] or
  /// [`IoBufMut::into_raw_mut`].
  ///
  /// # Safety
  ///
  /// `raw` must come from one [`IoBuf::into_raw`] or [`IoBufMut::into_raw_mut`]
  /// call on the same type that has not been restored yet, and no other owner
  /// may free or write to that allocation.
  unsafe fn from_raw(raw: Self::Raw) -> Self;
}

/// Buffer whose visible initialized length can be advanced after a read.
///
/// # Safety
///
/// * `set_len` must only be called with `len` at most the buffer capacity.
/// * The bytes below the resulting length must be initialized, and the bytes
///   that were already initialized must stay initialized.
/// * The data address must not change.
///
/// A buffer whose storage has no spare capacity, such as a boxed slice or a
/// boxed array, cannot represent a shorter initialized prefix. Its `set_len`
/// keeps the whole slice visible, so the byte count returned by the completion
/// remains the authority on how much the kernel produced.
pub unsafe trait SetLen: 'static {
  /// Sets the visible initialized length.
  ///
  /// # Safety
  ///
  /// `len` must not exceed the buffer capacity, and every byte in
  /// `buf_len()..len` must already be initialized.
  unsafe fn set_len(&mut self, len: usize);
}

/// Writable buffer the kernel may fill, including its uninitialized tail.
///
/// # Safety
///
/// * [`IoBufMut::as_uninit`] must expose exactly the writable capacity starting
///   at the data address returned by [`IoBuf::as_init`], and its length must
///   equal [`IoBufMut::buf_cap`].
/// * The capacity must not change address while the value is alive.
/// * [`IoBufMut::into_raw_mut`] must return a pointer valid for writes over the
///   whole capacity and move the whole owner into `Raw`.
#[diagnostic::on_unimplemented(
  message = "`{Self}` cannot be handed to a hio runtime as a write buffer",
  label = "`IoBufMut` is not implemented for `{Self}`",
  note = "use `Vec<u8>`, `Box<[u8]>` or `Box<[u8; N]>`, or implement `IoBufMut` for an address-stable type"
)]
pub unsafe trait IoBufMut: IoBuf + SetLen {
  /// Whole capacity as possibly uninitialized bytes.
  ///
  /// # Safety
  ///
  /// From the call until the next [`SetLen::set_len`] or
  /// [`IoBufMut::into_raw_mut`] completes, every byte in `0..buf_len()` must
  /// stay initialized. Writing `MaybeUninit::uninit()` below the visible
  /// length, or leaving a byte there unwritten, makes the next
  /// [`IoBuf::as_init`] read uninitialized memory.
  ///
  /// Safe code cannot reach the view:
  ///
  /// ```compile_fail
  /// use hio_trait::IoBufMut;
  ///
  /// let mut v = vec![0u8; 4];
  /// let _ = IoBufMut::as_uninit(&mut v);
  /// ```
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>];

  /// Writable address of the buffer base.
  #[inline]
  fn buf_mut_ptr(&mut self) -> *mut u8 {
    // SAFETY: the returned address is only handed to the kernel together with
    // `buf_cap()`, and this borrow ends before any write can invalidate it.
    unsafe { self.as_uninit() }.as_mut_ptr().cast::<u8>()
  }

  /// Total writable capacity, initialized and not.
  fn buf_cap(&self) -> usize;

  /// Splits the buffer into its owner token, writable address and writable
  /// length.
  ///
  /// The length is the whole capacity, not the initialized prefix, because the
  /// kernel writes into every byte it is offered.
  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize);
}

/// One `iovec` entry passed to the kernel.
///
/// The layout is `#[repr(C)]` with the pointer first and the length second,
/// matching `struct iovec` on POSIX. It does **not** match Windows `WSABUF`,
/// whose length comes first and is narrower, so a Windows backend must convert
/// each entry field by field instead of casting the slice.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct IoSliceRaw {
  /// Data address.
  pub ptr: *const u8,
  /// Readable length.
  pub len: usize,
}

impl IoSliceRaw {
  /// Entry with a null address and zero length.
  pub const EMPTY: Self = Self {
    ptr: ptr::null(),
    len: 0,
  };
}

/// One writable `iovec` entry passed to the kernel.
///
/// The layout matches `struct iovec` on POSIX; a Windows backend converts each
/// entry field by field instead of casting the slice.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct IoSliceMutRaw {
  /// Data address.
  pub ptr: *mut u8,
  /// Writable length.
  pub len: usize,
}

impl IoSliceMutRaw {
  /// Entry with a null address and zero length.
  pub const EMPTY: Self = Self {
    ptr: ptr::null_mut(),
    len: 0,
  };
}

/// Vector of read buffers that decomposes into one slice table.
///
/// # Safety
///
/// * The implementation must decompose every element with
///   [`IoBuf::into_raw`], keep the returned owner tokens alive in `Raw`, and
///   fill the front of `dst_li` with the entries still live at hand-back. The
///   count the call returns is the authority a driver submits: it may be lower
///   than `min(vec_len(), dst_li.len())` when the vector hides a consumed
///   prefix, and `vec_len()` itself is only an upper bound. Stale table slots
///   past the returned count stay untouched.
/// * [`IoVecBuf::from_raw`] must accept exactly one token produced by
///   `into_raw_vec` and rebuild an equivalent container.
///
/// `[B; N]` keeps its tokens on the stack. `Vec<B>` and `Box<[B]>` rewrite the
/// elements in place when `B::Raw` shares the layout of `B`, so they allocate
/// nothing; only a token with a different layout needs a fresh table.
#[diagnostic::on_unimplemented(
  message = "`{Self}` cannot be handed to a hio runtime as a scatter/gather read buffer",
  label = "`IoVecBuf` is not implemented for `{Self}`",
  note = "use `[B; N]`, `Vec<B>` or `Box<[B]>` with `B: IoBuf`, or implement `IoVecBuf` for a container of such buffers"
)]
pub unsafe trait IoVecBuf: 'static {
  /// Owner token that keeps every element allocation alive.
  type Raw: 'static;

  /// Number of buffers in the vector.
  fn vec_len(&self) -> usize;

  /// Sum of the initialized lengths.
  fn total_len(&self) -> usize;

  /// Decomposes the vector into `dst_li`.
  ///
  /// Writes at most `min(vec_len(), dst_li.len())` entries and leaves the
  /// remaining entries untouched. Returns the number of entries written, which
  /// may be lower when the vector hides a consumed prefix.
  fn into_raw_vec(self, dst_li: &mut [IoSliceRaw]) -> (Self::Raw, usize);

  /// Rebuilds the vector from a token produced by [`IoVecBuf::into_raw_vec`].
  ///
  /// # Safety
  ///
  /// `raw` must come from one un-restored `into_raw_vec` call on the same type,
  /// and no other owner may free or write to the element allocations.
  unsafe fn from_raw(raw: Self::Raw) -> Self;
}

/// Vector of writable buffers that decomposes into one slice table.
///
/// # Safety
///
/// * Every element must be decomposed with [`IoBufMut::into_raw_mut`], the
///   owner tokens must stay alive in `Raw`, and exactly
///   `min(vec_len(), dst_li.len())` entries must be written into `dst_li`,
///   leaving the remaining entries untouched.
/// * [`IoVecBufMut::set_vec_len`] must distribute a total length across the
///   elements in order, honouring [`SetLen::set_len`] for each of them and
///   assigning zero to every later element.
/// * [`IoVecBufMut::from_raw`] must accept exactly one token produced by
///   `into_raw_mut_vec` and rebuild an equivalent container.
#[diagnostic::on_unimplemented(
  message = "`{Self}` cannot be handed to a hio runtime as a scatter/gather write buffer",
  label = "`IoVecBufMut` is not implemented for `{Self}`",
  note = "use `[B; N]`, `Vec<B>` or `Box<[B]>` with `B: IoBufMut`, or implement `IoVecBufMut` for a container of such buffers"
)]
pub unsafe trait IoVecBufMut: 'static {
  /// Owner token that keeps every element allocation alive.
  type Raw: 'static;

  /// Number of buffers in the vector.
  fn vec_len(&self) -> usize;

  /// Sum of the element capacities.
  fn total_cap(&self) -> usize;

  /// Decomposes the vector into `dst_li`.
  ///
  /// Writes exactly `min(vec_len(), dst_li.len())` entries and leaves the
  /// remaining entries untouched. Returns the number of entries written.
  fn into_raw_mut_vec(self, dst_li: &mut [IoSliceMutRaw]) -> (Self::Raw, usize);

  /// Rebuilds the vector from a token produced by
  /// [`IoVecBufMut::into_raw_mut_vec`].
  ///
  /// # Safety
  ///
  /// `raw` must come from one un-restored `into_raw_mut_vec` call on the same
  /// type, and no other owner may free or write to the element allocations.
  unsafe fn from_raw(raw: Self::Raw) -> Self;

  /// Sets the total initialized length across the elements in order.
  ///
  /// Element `i` receives `min(remaining, buf_cap)` and every later element is
  /// assigned zero, each through [`SetLen::set_len`]. A buffer that cannot
  /// represent a shorter prefix, such as `Box<[u8]>`, keeps its whole slice
  /// visible, so the summed visible length can exceed `len`; the byte count
  /// returned by the completion stays the authority on how much was produced.
  ///
  /// # Safety
  ///
  /// `len` must not exceed [`IoVecBufMut::total_cap`], and the bytes up to the
  /// new length of every element must be initialized.
  unsafe fn set_vec_len(&mut self, len: usize);
}

/// Completion metadata of one UDP datagram.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UdpPktMeta {
  /// Source address on receive and destination address on send.
  pub addr: SocketAddr,
  /// Payload length of this datagram.
  pub len: usize,
  /// Segment payload size carried by receive-side offload.
  ///
  /// Linux reports the byte size of every coalesced segment obtained through
  /// `UDP_GRO` or UDP receive offload (`URO`); it is not a segment count.
  pub gso_seg: u16,
  /// Explicit congestion notification bits of the datagram.
  pub ecn: u8,
  /// Whether the kernel trimmed the datagram to the receiving buffer.
  ///
  /// A backend reports this from the receive flags (`MSG_TRUNC`, or the length
  /// it reports beyond the offered capacity), so a caller can tell a short
  /// datagram from one the kernel cut. Backends that cannot observe truncation
  /// leave it `false`, which is also the value of every metadata built for a
  /// send or for a slot the kernel did not fill.
  pub truncated: bool,
}

/// Batch of datagrams sent with one system call.
///
/// # Safety
///
/// * The implementation must decompose every datagram with [`IoBuf::into_raw`]
///   and keep the owner tokens alive in `Raw`.
/// * [`UdpBatch::into_raw_batch`] must write exactly
///   `min(batch_len, slice_li.len(), addr_li.len())` entries into both slices
///   and never index past either of them.
/// * [`UdpBatch::from_raw_batch`] must accept exactly one token produced by
///   `into_raw_batch`.
#[diagnostic::on_unimplemented(
  message = "`{Self}` cannot be sent as a batched UDP payload",
  label = "`UdpBatch` is not implemented for `{Self}`",
  note = "implement `UdpBatch` for a fixed batch container of `IoBuf` entries"
)]
pub unsafe trait UdpBatch: 'static {
  /// Owner token that keeps every datagram allocation alive.
  type Raw: 'static;

  /// Number of datagrams currently in the batch.
  fn batch_len(&self) -> usize;

  /// Maximum number of datagrams the batch can hold.
  fn batch_cap(&self) -> usize;

  /// Decomposes the batch into `slice_li` payload entries and `addr_li`
  /// destination addresses.
  ///
  /// Writes exactly `min(batch_len(), slice_li.len(), addr_li.len())` entries
  /// and never indexes past either slice.
  fn into_raw_batch(
    self,
    slice_li: &mut [IoSliceRaw],
    addr_li: &mut [SocketAddr],
  ) -> (Self::Raw, usize);

  /// Rebuilds the batch from a token produced by [`UdpBatch::into_raw_batch`].
  ///
  /// # Safety
  ///
  /// `raw` must come from one un-restored `into_raw_batch` call on the same
  /// type, and no other owner may free or write to the datagram allocations.
  unsafe fn from_raw_batch(raw: Self::Raw) -> Self;
}

/// Batch of datagrams received with one system call.
///
/// # Safety
///
/// * Every datagram slot must be decomposed with [`IoBufMut::into_raw_mut`],
///   and the owner tokens must stay alive in `Raw`.
/// * [`UdpBatchMut::into_raw_mut_batch`] must write exactly
///   `min(batch_len(), slice_li.len())` entries and never index past the slice.
/// * [`UdpBatchMut::set_batch_len`] must require
///   `meta_li.len() <= batch_len()`, apply one metadata entry per datagram in
///   order, honouring [`SetLen::set_len`] for each of them and storing its
///   `addr`, reported `len`, `ecn` and `gso_seg`, and set the slots beyond
///   `meta_li.len()` to zero.
/// * [`UdpBatchMut::from_raw_mut_batch`] must accept exactly one token produced
///   by `into_raw_mut_batch`.
#[diagnostic::on_unimplemented(
  message = "`{Self}` cannot receive a batched UDP payload",
  label = "`UdpBatchMut` is not implemented for `{Self}`",
  note = "implement `UdpBatchMut` for a fixed batch container of `IoBufMut` entries"
)]
pub unsafe trait UdpBatchMut: 'static {
  /// Owner token that keeps every datagram allocation alive.
  type Raw: 'static;

  /// Number of datagram slots in the batch.
  fn batch_len(&self) -> usize;

  /// Maximum number of datagrams the batch can hold.
  fn batch_cap(&self) -> usize;

  /// Decomposes the batch into `slice_li` writable payload entries.
  ///
  /// Writes exactly `min(batch_len(), slice_li.len())` entries and never
  /// indexes past the slice.
  fn into_raw_mut_batch(self, slice_li: &mut [IoSliceMutRaw]) -> (Self::Raw, usize);

  /// Rebuilds the batch from a token produced by
  /// [`UdpBatchMut::into_raw_mut_batch`].
  ///
  /// # Safety
  ///
  /// `raw` must come from one un-restored `into_raw_mut_batch` call on the same
  /// type, and no other owner may free or write to the datagram allocations.
  unsafe fn from_raw_mut_batch(raw: Self::Raw) -> Self;

  /// Applies one metadata entry per datagram in order.
  ///
  /// Each slot stores the `addr`, reported `len`, `ecn` and `gso_seg` of its
  /// metadata; every slot beyond `meta_li.len()` is set to zero. The call does
  /// not change [`UdpBatchMut::batch_len`], so the same container can receive a
  /// full batch again.
  ///
  /// # Safety
  ///
  /// `meta_li.len()` must not exceed [`UdpBatchMut::batch_len`], every reported
  /// length must fit in the matching datagram capacity, and the bytes below
  /// that length must be initialized.
  unsafe fn set_batch_len(&mut self, meta_li: &[UdpPktMeta]);
}
