//! Point-read request/response messages with lightweight execution details.

use prost::{
  DecodeError, Message,
  bytes::{Buf, BufMut, Bytes},
  encoding::{self, DecodeContext, WireType},
};

use super::*;
use crate::errorpb;

/// Read one key at a snapshot.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GetRequest {
  /// Routing context.
  pub context: Option<Context>,
  /// Key to read.
  pub key: Vec<u8>,
  /// Snapshot timestamp.
  pub version: u64,
  /// Preencoded wire bytes of `context`, shared from the region cache.
  #[doc(hidden)]
  pub preencoded_context: Option<Bytes>,
  /// Per-request execution timeout omitted from the cached context bytes.
  #[doc(hidden)]
  pub preencoded_max_execution_duration_ms: u64,
}

impl GetRequest {
  /// Writes field 1 using the preencoded context bytes and current timeout.
  pub fn write_preencoded_context(&self, buf: &mut impl BufMut) {
    let Some(wire) = &self.preencoded_context else {
      return;
    };
    let payload_len = wire.len()
      + if self.preencoded_max_execution_duration_ms == 0 {
        0
      } else {
        encoding::key_len(14)
          + encoding::encoded_len_varint(self.preencoded_max_execution_duration_ms)
      };
    encoding::encode_key(1, WireType::LengthDelimited, buf);
    encoding::encode_varint(payload_len as u64, buf);
    buf.put_slice(wire);
    if self.preencoded_max_execution_duration_ms != 0 {
      encoding::encode_key(14, WireType::Varint, buf);
      encoding::encode_varint(self.preencoded_max_execution_duration_ms, buf);
    }
  }
}

impl Message for GetRequest {
  fn encode_raw(&self, buf: &mut impl BufMut) {
    if self.preencoded_context.is_some() {
      self.write_preencoded_context(buf);
    } else if let Some(context) = &self.context {
      encoding::message::encode(1, context, buf);
    }
    if !self.key.is_empty() {
      encoding::bytes::encode(2, &self.key, buf);
    }
    if self.version != 0 {
      encoding::uint64::encode(3, &self.version, buf);
    }
  }

  fn merge_field(
    &mut self,
    tag: u32,
    wire_type: WireType,
    buf: &mut impl Buf,
    ctx: DecodeContext,
  ) -> Result<(), DecodeError> {
    match tag {
      1 => encoding::message::merge(
        wire_type,
        self.context.get_or_insert_with(Context::default),
        buf,
        ctx,
      ),
      2 => encoding::bytes::merge(wire_type, &mut self.key, buf, ctx),
      3 => encoding::uint64::merge(wire_type, &mut self.version, buf, ctx),
      _ => encoding::skip_field(wire_type, tag, buf, ctx),
    }
  }

  fn encoded_len(&self) -> usize {
    let context_len = if let Some(wire) = &self.preencoded_context {
      let payload_len = wire.len()
        + if self.preencoded_max_execution_duration_ms == 0 {
          0
        } else {
          encoding::key_len(14)
            + encoding::encoded_len_varint(self.preencoded_max_execution_duration_ms)
        };
      preencoded_field_len(1, payload_len)
    } else if let Some(context) = &self.context {
      encoding::message::encoded_len(1, context)
    } else {
      0
    };
    context_len
      + if self.key.is_empty() {
        0
      } else {
        encoding::bytes::encoded_len(2, &self.key)
      }
      + if self.version == 0 {
        0
      } else {
        encoding::uint64::encoded_len(3, &self.version)
      }
  }

  fn clear(&mut self) {
    self.context = None;
    self.key.clear();
    self.version = 0;
    self.preencoded_context = None;
    self.preencoded_max_execution_duration_ms = 0;
  }
}

/// Lightweight inline execution details consumed from a point-read response.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExecDetailLite {
  /// Versions processed by the scan detail, if present.
  pub processed_version: u64,
  /// Bytes of processed versions, if present.
  pub processed_version_size: u64,
  /// Whether the response carried a scan detail message.
  pub has_scan_detail: bool,
}

/// Result of [`GetRequest`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GetResponse {
  /// Region error.
  pub region_error: Option<Box<errorpb::Error>>,
  /// Key level error.
  pub error: Option<Box<KeyError>>,
  /// Value bytes.
  pub value: Vec<u8>,
  /// Whether the key is absent.
  pub not_found: bool,
  /// Execution details.
  pub exec_detail_v2: Option<ExecDetailLite>,
}

impl Message for GetResponse {
  fn encode_raw(&self, buf: &mut impl BufMut) {
    if let Some(region_error) = &self.region_error {
      encoding::message::encode(1, region_error, buf);
    }
    if let Some(error) = &self.error {
      encoding::message::encode(2, error, buf);
    }
    if !self.value.is_empty() {
      encoding::bytes::encode(3, &self.value, buf);
    }
    if self.not_found {
      encoding::bool::encode(4, &self.not_found, buf);
    }
    if let Some(detail) = &self.exec_detail_v2 {
      encode_exec_detail_lite(6, detail, buf);
    }
  }

  fn merge_field(
    &mut self,
    tag: u32,
    wire_type: WireType,
    buf: &mut impl Buf,
    ctx: DecodeContext,
  ) -> Result<(), DecodeError> {
    match tag {
      1 => encoding::message::merge(
        wire_type,
        self.region_error.get_or_insert_with(Box::default),
        buf,
        ctx,
      ),
      2 => encoding::message::merge(
        wire_type,
        self.error.get_or_insert_with(Box::default),
        buf,
        ctx,
      ),
      3 => encoding::bytes::merge(wire_type, &mut self.value, buf, ctx),
      4 => encoding::bool::merge(wire_type, &mut self.not_found, buf, ctx),
      6 => {
        let mut probe = ExecDetailProbe::default();
        encoding::message::merge(wire_type, &mut probe, buf, ctx)?;
        self.exec_detail_v2 = Some(probe.lite);
        Ok(())
      }
      _ => encoding::skip_field(wire_type, tag, buf, ctx),
    }
  }

  fn encoded_len(&self) -> usize {
    (if let Some(region_error) = &self.region_error {
      encoding::message::encoded_len(1, region_error)
    } else {
      0
    }) + (if let Some(error) = &self.error {
      encoding::message::encoded_len(2, error)
    } else {
      0
    }) + (if self.value.is_empty() {
      0
    } else {
      encoding::bytes::encoded_len(3, &self.value)
    }) + (if self.not_found {
      encoding::bool::encoded_len(4, &self.not_found)
    } else {
      0
    }) + self
      .exec_detail_v2
      .as_ref()
      .map_or(0, |detail| exec_detail_lite_len(6, detail))
  }

  fn clear(&mut self) {
    self.region_error = None;
    self.error = None;
    self.value.clear();
    self.not_found = false;
    self.exec_detail_v2 = None;
  }
}

/// Minimal probe skipping unconsumed `ExecDetailsV2` sub-messages.
#[derive(Default)]
struct ExecDetailProbe {
  lite: ExecDetailLite,
}

impl Message for ExecDetailProbe {
  fn encode_raw(&self, _buf: &mut impl BufMut) {}

  fn merge_field(
    &mut self,
    tag: u32,
    wire_type: WireType,
    buf: &mut impl Buf,
    ctx: DecodeContext,
  ) -> Result<(), DecodeError> {
    if tag == 2 {
      let mut scan = ScanDetailProbe::default();
      encoding::message::merge(wire_type, &mut scan, buf, ctx)?;
      self.lite.processed_version = scan.processed_version;
      self.lite.processed_version_size = scan.processed_version_size;
      self.lite.has_scan_detail = true;
      Ok(())
    } else {
      encoding::skip_field(wire_type, tag, buf, ctx)
    }
  }

  fn encoded_len(&self) -> usize {
    0
  }

  fn clear(&mut self) {
    self.lite = ExecDetailLite::default();
  }
}

/// Minimal probe extracting only the two consumed scan counter fields.
#[derive(Default)]
struct ScanDetailProbe {
  processed_version: u64,
  processed_version_size: u64,
}

impl Message for ScanDetailProbe {
  fn encode_raw(&self, _buf: &mut impl BufMut) {}

  fn merge_field(
    &mut self,
    tag: u32,
    wire_type: WireType,
    buf: &mut impl Buf,
    ctx: DecodeContext,
  ) -> Result<(), DecodeError> {
    match tag {
      1 => encoding::uint64::merge(wire_type, &mut self.processed_version, buf, ctx),
      8 => encoding::uint64::merge(wire_type, &mut self.processed_version_size, buf, ctx),
      _ => encoding::skip_field(wire_type, tag, buf, ctx),
    }
  }

  fn encoded_len(&self) -> usize {
    0
  }

  fn clear(&mut self) {
    self.processed_version = 0;
    self.processed_version_size = 0;
  }
}

fn preencoded_field_len(tag: u32, len: usize) -> usize {
  encoding::key_len(tag) + encoding::encoded_len_varint(len as u64) + len
}

fn encode_exec_detail_lite(tag: u32, detail: &ExecDetailLite, buf: &mut impl BufMut) {
  encoding::encode_key(tag, WireType::LengthDelimited, buf);
  let len = exec_detail_lite_payload_len(detail);
  encoding::encode_varint(len as u64, buf);
  if detail.has_scan_detail {
    let scan_len = scan_detail_payload_len(detail);
    encoding::encode_key(2, WireType::LengthDelimited, buf);
    encoding::encode_varint(scan_len as u64, buf);
    if detail.processed_version != 0 {
      encoding::uint64::encode(1, &detail.processed_version, buf);
    }
    if detail.processed_version_size != 0 {
      encoding::uint64::encode(8, &detail.processed_version_size, buf);
    }
  }
}

fn exec_detail_lite_payload_len(detail: &ExecDetailLite) -> usize {
  if detail.has_scan_detail {
    let scan_len = scan_detail_payload_len(detail);
    encoding::key_len(2) + encoding::encoded_len_varint(scan_len as u64) + scan_len
  } else {
    0
  }
}

fn scan_detail_payload_len(detail: &ExecDetailLite) -> usize {
  (if detail.processed_version == 0 {
    0
  } else {
    encoding::uint64::encoded_len(1, &detail.processed_version)
  }) + (if detail.processed_version_size == 0 {
    0
  } else {
    encoding::uint64::encoded_len(8, &detail.processed_version_size)
  })
}

fn exec_detail_lite_len(tag: u32, detail: &ExecDetailLite) -> usize {
  let len = exec_detail_lite_payload_len(detail);
  encoding::key_len(tag) + encoding::encoded_len_varint(len as u64) + len
}
