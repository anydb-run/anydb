//! Brotli codecs backed by `brotli`.
//!
//! Brotli's window is bounded by RFC 7932 at 16 MiB (lgwin 24), not by the
//! RFC 9659 zstd rule. Encoders default to a 1 MiB buffer window and a 64 KiB
//! connection stream window; `lgwin` may be raised to 22.

use alloc::{boxed::Box, vec, vec::Vec};
use core::mem;

use brotli::{
  Allocator, BrotliDecompressStream, BrotliResult, BrotliState, HuffmanCode, SliceWrapper,
  SliceWrapperMut,
  enc::{
    backward_references::hash_to_binary_tree::ZopfliNode,
    cluster::HistogramPair,
    combined_alloc::CombiningAllocator,
    command::Command,
    encode::{
      BrotliEncoderDestroyInstance, BrotliEncoderOperation, BrotliEncoderParameter,
      BrotliEncoderStateStruct,
    },
    entropy_encode::HuffmanTree,
    histogram::{ContextType, HistogramCommand, HistogramDistance, HistogramLiteral},
    input_pair::{InputPair, InputReferenceMut},
    interface::{PredictionModeContextMap, StaticCommand},
    pdf::PDF,
    s16,
    util::floatX,
    v8,
  },
};

use crate::{
  codec::{Codec, DecodeLimit, DecodeStep, OneShotEncoder, StreamDecoder, StreamEncoder},
  error::CompressError,
};

/// Default Brotli quality.
pub const HTTP_BR_DEFAULT_QUALITY: u32 = 4;
/// Largest Brotli quality.
pub const HTTP_BR_MAX_QUALITY: u32 = 11;
/// Window log for caller-buffered responses.
pub const HTTP_BR_BUF_LGWIN: u32 = 20;
/// Window log for long-lived connection streams.
pub const HTTP_BR_STREAM_LGWIN: u32 = 16;
/// Largest window log this crate configures.
pub const HTTP_BR_MAX_LGWIN: u32 = 22;
/// Smallest window log Brotli defines.
const MIN_LGWIN: u32 = 10;
/// Scratch buffer used to drive the backend's slice API.
const BUF_BYTE: usize = 16 * 1024;

/// Brotli encoder configuration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BrCfg {
  quality: u32,
  lgwin: u32,
}

impl BrCfg {
  /// The default quality and buffer window.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      quality: HTTP_BR_DEFAULT_QUALITY,
      lgwin: HTTP_BR_BUF_LGWIN,
    }
  }

  /// Sets the quality.
  ///
  /// # Errors
  ///
  /// [`CompressError::InvalidCfg`] above [`HTTP_BR_MAX_QUALITY`].
  pub const fn with_quality(self, quality: u32) -> Result<Self, CompressError> {
    if quality > HTTP_BR_MAX_QUALITY {
      return Err(CompressError::InvalidCfg);
    }
    Ok(Self { quality, ..self })
  }

  /// Sets the window log.
  ///
  /// # Errors
  ///
  /// [`CompressError::InvalidCfg`] outside `10..=22`.
  pub const fn with_lgwin(self, lgwin: u32) -> Result<Self, CompressError> {
    if lgwin < MIN_LGWIN || lgwin > HTTP_BR_MAX_LGWIN {
      return Err(CompressError::InvalidCfg);
    }
    Ok(Self { lgwin, ..self })
  }

  /// The quality.
  #[must_use]
  pub const fn quality(self) -> u32 {
    self.quality
  }

  /// The window log used by the one-shot encoder.
  #[must_use]
  pub const fn lgwin(self) -> u32 {
    self.lgwin
  }

  /// The window log used by the streaming encoder, capped for connections.
  #[must_use]
  pub const fn stream_lgwin(self) -> u32 {
    if self.lgwin < HTTP_BR_STREAM_LGWIN {
      self.lgwin
    } else {
      HTTP_BR_STREAM_LGWIN
    }
  }
}

impl Default for BrCfg {
  fn default() -> Self {
    Self::new()
  }
}

/// Brotli codec family.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BrCodec {
  /// Encoder settings.
  pub cfg: BrCfg,
}

impl BrCodec {
  /// Builds a codec with `cfg`.
  #[must_use]
  pub const fn new(cfg: BrCfg) -> Self {
    Self { cfg }
  }
}

impl Codec for BrCodec {
  type OneShot = BrOneShot;
  type Stream = BrStream;
  type Decoder = BrDecoder;

  fn one_shot(&self) -> Result<Self::OneShot, CompressError> {
    Ok(BrOneShot {
      cfg: self.cfg,
      alloc: Some(BrEncoderAlloc::default()),
      out_buf: vec![0; BUF_BYTE],
    })
  }

  fn stream(&self) -> Result<Self::Stream, CompressError> {
    Ok(BrStream {
      cfg: self.cfg,
      alloc: None,
      state: Some(new_state_enc(
        BrEncoderAlloc::default(),
        self.cfg.quality,
        self.cfg.stream_lgwin(),
        None,
      )),
      out_buf: vec![0; BUF_BYTE],
    })
  }

  fn decoder(&self, limit: DecodeLimit) -> Result<Self::Decoder, CompressError> {
    Ok(BrDecoder::new(limit))
  }
}

/// Largest number of reusable buffers cached per element type.
const MAX_POOL_CELLS: usize = 4;

/// A boxed slice used as one decoder allocator cell.
struct HeapCell<T>(Box<[T]>);

impl<T> Default for HeapCell<T> {
  fn default() -> Self {
    Self(Vec::new().into_boxed_slice())
  }
}

impl<T> SliceWrapper<T> for HeapCell<T> {
  fn slice(&self) -> &[T] {
    &self.0
  }
}

impl<T> SliceWrapperMut<T> for HeapCell<T> {
  fn slice_mut(&mut self) -> &mut [T] {
    &mut self.0
  }
}

impl<T: Clone> HeapCell<T> {
  fn filled(value: T, len: usize) -> Self {
    Self(vec![value; len].into_boxed_slice())
  }
}

/// Allocator that fills each decoder cell with a clone of one value.
struct HeapAlloc<T: Clone> {
  value: T,
}

impl<T: Clone> HeapAlloc<T> {
  fn new(value: T) -> Self {
    Self { value }
  }
}

impl<T: Clone> Allocator<T> for HeapAlloc<T> {
  type AllocatedMemory = HeapCell<T>;

  fn alloc_cell(&mut self, len: usize) -> Self::AllocatedMemory {
    HeapCell::filled(self.value.clone(), len)
  }

  fn free_cell(&mut self, _data: Self::AllocatedMemory) {}
}

/// A reusable buffer cell used by encoder allocators.
struct PoolCell<T>(Vec<T>);

impl<T> Default for PoolCell<T> {
  fn default() -> Self {
    Self(Vec::new())
  }
}

impl<T> SliceWrapper<T> for PoolCell<T> {
  fn slice(&self) -> &[T] {
    &self.0
  }
}

impl<T> SliceWrapperMut<T> for PoolCell<T> {
  fn slice_mut(&mut self) -> &mut [T] {
    &mut self.0
  }
}

/// Pooling allocator that recycles freed cells across one-shot calls and resets.
struct PoolAlloc<T: Clone> {
  value: T,
  free: Vec<Vec<T>>,
}

impl<T: Clone> PoolAlloc<T> {
  fn new(value: T) -> Self {
    Self {
      value,
      free: Vec::new(),
    }
  }
}

impl<T: Clone + Default> Default for PoolAlloc<T> {
  fn default() -> Self {
    Self::new(T::default())
  }
}

impl<T: Clone> Allocator<T> for PoolAlloc<T> {
  type AllocatedMemory = PoolCell<T>;

  fn alloc_cell(&mut self, len: usize) -> Self::AllocatedMemory {
    if let Some(idx) = self.free.iter().position(|buf| buf.capacity() >= len) {
      let mut buf = self.free.swap_remove(idx);
      buf.clear();
      buf.resize(len, self.value.clone());
      return PoolCell(buf);
    }
    PoolCell(vec![self.value.clone(); len])
  }

  fn free_cell(&mut self, mut data: Self::AllocatedMemory) {
    if data.0.capacity() > 0 && self.free.len() < MAX_POOL_CELLS {
      data.0.clear();
      self.free.push(data.0);
    }
  }
}

/// The eighteen pooling allocators the Brotli encoder uses.
type BrEncoderAlloc = CombiningAllocator<
  PoolAlloc<u8>,
  PoolAlloc<u16>,
  PoolAlloc<i32>,
  PoolAlloc<u32>,
  PoolAlloc<u64>,
  PoolAlloc<Command>,
  PoolAlloc<floatX>,
  PoolAlloc<v8>,
  PoolAlloc<s16>,
  PoolAlloc<PDF>,
  PoolAlloc<StaticCommand>,
  PoolAlloc<HistogramLiteral>,
  PoolAlloc<HistogramCommand>,
  PoolAlloc<HistogramDistance>,
  PoolAlloc<HistogramPair>,
  PoolAlloc<ContextType>,
  PoolAlloc<HuffmanTree>,
  PoolAlloc<ZopfliNode>,
>;

/// Builds a fresh Brotli encoder state over `alloc`.
fn new_state_enc(
  alloc: BrEncoderAlloc,
  quality: u32,
  lgwin: u32,
  size_hint: Option<usize>,
) -> BrotliEncoderStateStruct<BrEncoderAlloc> {
  let mut state = BrotliEncoderStateStruct::new(alloc);
  state.set_parameter(BrotliEncoderParameter::BROTLI_PARAM_QUALITY, quality);
  state.set_parameter(BrotliEncoderParameter::BROTLI_PARAM_LGWIN, lgwin);
  if let Some(len) = size_hint {
    let hint = len.min(u32::MAX as usize) as u32;
    state.set_parameter(BrotliEncoderParameter::BROTLI_PARAM_SIZE_HINT, hint);
  }
  state
}

/// Destroys `state` on drop and returns its allocator pools to `pool`.
struct EncStateGuard<'a> {
  state: Option<BrotliEncoderStateStruct<BrEncoderAlloc>>,
  pool: &'a mut Option<BrEncoderAlloc>,
}

impl Drop for EncStateGuard<'_> {
  fn drop(&mut self) {
    if let Some(mut state) = self.state.take() {
      BrotliEncoderDestroyInstance(&mut state);
      *self.pool = Some(mem::take(&mut state.m8));
    }
  }
}

/// No-op metablock callback required by Brotli's streaming encoder API.
fn nop_metablock(
  _map: &mut PredictionModeContextMap<InputReferenceMut<'_>>,
  _cmds: &mut [StaticCommand],
  _pair: InputPair<'_>,
  _alloc: &mut BrEncoderAlloc,
) {
}

/// Drives `state` with `op` over `src`, writing encoded chunks directly to `dst`.
fn drive_enc(
  state: &mut BrotliEncoderStateStruct<BrEncoderAlloc>,
  op: BrotliEncoderOperation,
  src: &[u8],
  out_buf: &mut [u8],
  dst: &mut Vec<u8>,
) -> Result<(), CompressError> {
  let mut avail_in = src.len();
  let mut in_off = 0usize;
  let mut nop = nop_metablock;
  loop {
    let mut avail_out = out_buf.len();
    let mut out_off = 0usize;
    let mut total_out = None;
    let ok = state.compress_stream(
      op,
      &mut avail_in,
      src,
      &mut in_off,
      &mut avail_out,
      out_buf,
      &mut out_off,
      &mut total_out,
      &mut nop,
    );
    if out_off > 0 {
      dst.extend_from_slice(&out_buf[..out_off]);
    }
    if !ok || state.allocation_failed() {
      return Err(CompressError::Backend);
    }
    match op {
      BrotliEncoderOperation::BROTLI_OPERATION_PROCESS => {
        if avail_in == 0 && !state.has_more_output() {
          return Ok(());
        }
      }
      BrotliEncoderOperation::BROTLI_OPERATION_FLUSH => {
        if !state.has_more_output() {
          return Ok(());
        }
      }
      BrotliEncoderOperation::BROTLI_OPERATION_FINISH => {
        if state.is_finished() {
          return Ok(());
        }
      }
      _ => return Ok(()),
    }
  }
}

/// One-shot Brotli encoder reusing scratch and allocator pools across calls.
pub struct BrOneShot {
  cfg: BrCfg,
  alloc: Option<BrEncoderAlloc>,
  out_buf: Vec<u8>,
}

impl OneShotEncoder for BrOneShot {
  fn compress_into(&mut self, src: &[u8], dst: &mut Vec<u8>) -> Result<(), CompressError> {
    if self.out_buf.is_empty() {
      self.out_buf.resize(BUF_BYTE, 0);
    }
    let alloc = self.alloc.take().unwrap_or_default();
    let state = new_state_enc(alloc, self.cfg.quality, self.cfg.lgwin, Some(src.len()));
    let mut guard = EncStateGuard {
      state: Some(state),
      pool: &mut self.alloc,
    };
    let state = guard.state.as_mut().ok_or(CompressError::Backend)?;
    if !src.is_empty() {
      drive_enc(
        state,
        BrotliEncoderOperation::BROTLI_OPERATION_PROCESS,
        src,
        &mut self.out_buf,
        dst,
      )?;
    }
    drive_enc(
      state,
      BrotliEncoderOperation::BROTLI_OPERATION_FINISH,
      &[],
      &mut self.out_buf,
      dst,
    )
  }
}

/// Streaming Brotli encoder.
pub struct BrStream {
  cfg: BrCfg,
  alloc: Option<BrEncoderAlloc>,
  state: Option<BrotliEncoderStateStruct<BrEncoderAlloc>>,
  out_buf: Vec<u8>,
}

impl Drop for BrStream {
  fn drop(&mut self) {
    if let Some(mut state) = self.state.take() {
      BrotliEncoderDestroyInstance(&mut state);
    }
  }
}

impl StreamEncoder for BrStream {
  fn push(&mut self, src: &[u8], dst: &mut Vec<u8>) -> Result<(), CompressError> {
    if src.is_empty() {
      return Ok(());
    }
    let state = self.state.as_mut().ok_or(CompressError::Backend)?;
    drive_enc(
      state,
      BrotliEncoderOperation::BROTLI_OPERATION_PROCESS,
      src,
      &mut self.out_buf,
      dst,
    )
  }

  fn flush(&mut self, dst: &mut Vec<u8>) -> Result<(), CompressError> {
    let state = self.state.as_mut().ok_or(CompressError::Backend)?;
    drive_enc(
      state,
      BrotliEncoderOperation::BROTLI_OPERATION_FLUSH,
      &[],
      &mut self.out_buf,
      dst,
    )
  }

  fn finish(&mut self, dst: &mut Vec<u8>) -> Result<(), CompressError> {
    let state = self.state.take().ok_or(CompressError::Backend)?;
    let mut guard = EncStateGuard {
      state: Some(state),
      pool: &mut self.alloc,
    };
    let state = guard.state.as_mut().ok_or(CompressError::Backend)?;
    drive_enc(
      state,
      BrotliEncoderOperation::BROTLI_OPERATION_FINISH,
      &[],
      &mut self.out_buf,
      dst,
    )
  }

  fn reset(&mut self) {
    if let Some(mut state) = self.state.take() {
      BrotliEncoderDestroyInstance(&mut state);
      self.alloc = Some(mem::take(&mut state.m8));
    }
    let alloc = self.alloc.take().unwrap_or_default();
    self.state = Some(new_state_enc(
      alloc,
      self.cfg.quality,
      self.cfg.stream_lgwin(),
      None,
    ));
  }
}

/// The decoder state type.
type BrState = BrotliState<HeapAlloc<u8>, HeapAlloc<u32>, HeapAlloc<HuffmanCode>>;

/// Builds a fresh decoder state.
fn new_state() -> BrState {
  BrotliState::new(
    HeapAlloc::new(0u8),
    HeapAlloc::new(0u32),
    HeapAlloc::new(HuffmanCode { bits: 2, value: 1 }),
  )
}

/// Streaming Brotli decoder with an output budget.
pub struct BrDecoder {
  state: BrState,
  buf: Vec<u8>,
  out_cnt: usize,
  limit: DecodeLimit,
  done: bool,
  err: Option<CompressError>,
}

impl BrDecoder {
  /// Builds a decoder bounded by `limit`.
  #[must_use]
  pub fn new(limit: DecodeLimit) -> Self {
    Self {
      state: new_state(),
      buf: vec![0; BUF_BYTE],
      out_cnt: 0,
      limit,
      done: false,
      err: None,
    }
  }

  /// Appends one backend call's output, enforcing the cumulative budget.
  fn take(&mut self, produced: usize, dst: &mut Vec<u8>) -> Result<(), CompressError> {
    let out_cnt = self.out_cnt.saturating_add(produced);
    if out_cnt > self.limit.max_output_byte {
      self.err = Some(CompressError::OutputLimitExceeded);
      return Err(CompressError::OutputLimitExceeded);
    }
    self.out_cnt = out_cnt;
    dst.extend_from_slice(&self.buf[..produced]);
    Ok(())
  }
}

impl StreamDecoder for BrDecoder {
  fn push(&mut self, src: &[u8], dst: &mut Vec<u8>) -> Result<DecodeStep, CompressError> {
    if let Some(err) = self.err {
      return Err(err);
    }
    // RFC 7932 has no concatenated-stream semantics: anything offered after the
    // stream ended is trailing garbage.
    if self.done {
      return if src.is_empty() {
        Ok(DecodeStep::Done)
      } else {
        Err(CompressError::CorruptData)
      };
    }
    let mut rest = src;
    loop {
      let mut avail_in = rest.len();
      let mut in_off = 0;
      let mut avail_out = self.buf.len();
      let mut out_off = 0;
      let mut total_out = 0;
      let result = BrotliDecompressStream(
        &mut avail_in,
        &mut in_off,
        rest,
        &mut avail_out,
        &mut out_off,
        &mut self.buf,
        &mut total_out,
        &mut self.state,
      );
      let consumed = rest.len() - avail_in;
      rest = &rest[consumed..];
      self.take(out_off, dst)?;
      match result {
        BrotliResult::ResultSuccess => {
          if !rest.is_empty() {
            self.err = Some(CompressError::CorruptData);
            return Err(CompressError::CorruptData);
          }
          self.done = true;
          return Ok(DecodeStep::Done);
        }
        BrotliResult::NeedsMoreInput => {
          if rest.is_empty() {
            return Ok(DecodeStep::NeedInput);
          }
          if consumed == 0 && out_off == 0 {
            self.err = Some(CompressError::CorruptData);
            return Err(CompressError::CorruptData);
          }
        }
        BrotliResult::NeedsMoreOutput => {}
        BrotliResult::ResultFailure => {
          self.err = Some(CompressError::CorruptData);
          return Err(CompressError::CorruptData);
        }
      }
    }
  }

  fn finish(&mut self, dst: &mut Vec<u8>) -> Result<(), CompressError> {
    if let Some(err) = self.err {
      return Err(err);
    }
    if self.done {
      return Ok(());
    }
    loop {
      let mut avail_in = 0;
      let mut in_off = 0;
      let mut avail_out = self.buf.len();
      let mut out_off = 0;
      let mut total_out = 0;
      let result = BrotliDecompressStream(
        &mut avail_in,
        &mut in_off,
        &[],
        &mut avail_out,
        &mut out_off,
        &mut self.buf,
        &mut total_out,
        &mut self.state,
      );
      self.take(out_off, dst)?;
      match result {
        BrotliResult::ResultSuccess => {
          self.done = true;
          return Ok(());
        }
        BrotliResult::NeedsMoreOutput => {}
        BrotliResult::NeedsMoreInput | BrotliResult::ResultFailure => {
          self.err = Some(CompressError::CorruptData);
          return Err(CompressError::CorruptData);
        }
      }
    }
  }

  fn reset(&mut self, limit: DecodeLimit) {
    self.state = new_state();
    self.buf.fill(0);
    self.out_cnt = 0;
    self.limit = limit;
    self.done = false;
    self.err = None;
  }
}
