//! Bounded single-segment aligned frame scanner for recovery and live-item collection.

use core::str::from_utf8;

use anydb_spi_obj::{
  ChecksumAlg, ChecksumHasher, CodecKind, ObjErr, ObjResult, StreamClass, VolStore,
};
use zerocopy::FromBytes;

use crate::{
  seg_io::{
    FRAME_HEADER_LEN, SEGMENT_HEADER_LEN, map_vol_err, read_vol_exact_into, seg_base_offset,
  },
  seg_proto::{FRAME_MAGIC, FRAME_PROTO_VERSION, FrameHeader, SegmentHeader},
};

const SCAN_CHUNK_BYTES: usize = 256 * 1024;

#[inline]
const fn trunc_u32(val: u64) -> u32 {
  if val > u32::MAX as u64 {
    u32::MAX
  } else {
    val as u32
  }
}

/// Logical record kind decoded from a validated segment frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ScannedFrameKind {
  /// Standard object payload frame.
  Object = 0,
  /// Reserved tombstone variant retained for caller classification checks.
  Tombstone = 1,
}

/// Ordered location and header descriptor for one CRC32C-verified segment frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScannedFrame {
  /// Segment-relative byte offset where this frame starts.
  pub offset: u64,
  /// Total on-disk frame byte length (`FRAME_HEADER_LEN + key_len + stored_len`).
  pub len: u64,
  /// Decoded record kind (`Object` vs `Tombstone`).
  pub kind: ScannedFrameKind,
  /// Validated UTF-8 object key carried by this frame.
  pub obj_key: String,
  /// Optional object generation populated by catalog/WAL callers (`None` on wire decode alone).
  pub obj_gen: Option<u64>,
  /// Raw frame bitflags (`FRAME_FLAG_*`).
  pub flags: u32,
  /// Compression codec recorded in the wire frame header.
  pub codec: CodecKind,
  /// Lifecycle stream classification recorded in the wire frame header.
  pub stream_class: StreamClass,
  /// UTF-8 key byte length.
  pub key_len: u16,
  /// Uncompressed payload byte length.
  pub raw_len: u32,
  /// Stored payload + optional trailer byte length.
  pub stored_len: u32,
  /// Reserved tier profile identifier.
  pub tier_id: u16,
  /// Reserved Zstd dictionary identifier.
  pub dict_id: u32,
  /// Full-record CRC32C recorded in the wire frame header.
  pub record_crc32c: u32,
}

/// Header-level frame descriptor produced by [`scan_active_frame_bounds`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ScannedFrameBound {
  /// Segment-relative byte offset where this frame starts.
  pub(crate) offset: u64,
  /// Decoded record kind (`Object` vs `Tombstone`).
  pub(crate) kind: ScannedFrameKind,
  /// UTF-8 key byte length recorded in the frame header.
  pub(crate) key_len: u16,
  /// Uncompressed payload byte length recorded in the frame header.
  pub(crate) raw_len: u32,
  /// Stored payload byte length recorded in the frame header.
  pub(crate) stored_len: u32,
  /// Frame key decoded as UTF-8 (`None` when the key bytes are not valid UTF-8).
  pub(crate) obj_key: Option<String>,
}

/// Bounded single-segment scan specification for [`scan_segment_frames`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegScanReq {
  /// Target physical segment identifier.
  pub seg_id: u64,
  /// Expected segment generation that the scanned header must match.
  pub expected_gen: u64,
  /// Uniform segment stride in bytes.
  pub seg_bytes: u64,
  /// Inclusive segment-relative start offset (`>= SEGMENT_HEADER_LEN`).
  pub start_off: u64,
  /// Exclusive segment-relative committed end offset (`<= seg_bytes`).
  pub committed_end: u64,
}

/// Validated segment header and ordered decoded frames returned by [`scan_segment_frames`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegScanResult {
  /// Validated 64-byte segment header at offset 0 of the scanned segment.
  pub header: SegmentHeader,
  /// Ordered CRC32C-verified frame descriptors covering `[start_off..committed_end)`.
  pub frame_li: Vec<ScannedFrame>,
  /// Verified exclusive end offset (`committed_end`).
  pub end_off: u64,
}

struct SegChunkReader<'a, V: VolStore> {
  vol: &'a V,
  chunk_step: u64,
  next_abs_read: u64,
  abs_committed_end: u64,
  abs_aligned_limit: u64,
  skip_head: usize,
  buf: Vec<u8>,
  pos: usize,
}

impl<'a, V: VolStore> SegChunkReader<'a, V> {
  fn new(vol: &'a V, base: u64, start_off: u64, committed_end: u64, mut buf: Vec<u8>) -> Self {
    buf.clear();
    let align = u64::from(vol.align_byte().max(1));
    let chunk_step = (SCAN_CHUNK_BYTES as u64)
      .div_ceil(align)
      .saturating_mul(align);
    let abs_start = base.saturating_add(start_off);
    let abs_committed_end = base.saturating_add(committed_end);
    let abs_aligned_start = (abs_start / align) * align;
    let abs_aligned_limit = abs_committed_end.div_ceil(align) * align;
    let skip_head = (abs_start - abs_aligned_start) as usize;
    Self {
      vol,
      chunk_step,
      next_abs_read: abs_aligned_start,
      abs_committed_end,
      abs_aligned_limit,
      skip_head,
      buf,
      pos: 0,
    }
  }

  #[inline]
  fn avail(&self) -> usize {
    self.buf.len().saturating_sub(self.pos)
  }

  #[inline]
  fn peek_slice(&self, len: usize) -> Option<&[u8]> {
    let end = self.pos.checked_add(len)?;
    self.buf.get(self.pos..end)
  }

  #[inline]
  fn consume(&mut self, len: usize) {
    self.pos = self.pos.saturating_add(len).min(self.buf.len());
  }

  async fn fill_chunk(&mut self, min_need: usize) -> ObjResult<()> {
    if self.avail() >= min_need {
      return Ok(());
    }
    if self.pos > 0 {
      let rem = self.buf.len() - self.pos;
      self.buf.copy_within(self.pos.., 0);
      self.buf.truncate(rem);
      self.pos = 0;
    }
    while self.avail() < min_need && self.next_abs_read < self.abs_aligned_limit {
      let disk_rem = self.abs_aligned_limit - self.next_abs_read;
      let want = self.chunk_step.min(disk_rem);
      let read_len = usize::try_from(want)
        .map_err(|_| ObjErr::Backend("aligned scan read length overflow".into()))?;
      let old_len = self.buf.len();
      self.buf.resize(old_len + read_len, 0);
      let got = self
        .vol
        .read_at(
          self.next_abs_read,
          &mut self.buf[old_len..old_len + read_len],
        )
        .await
        .map_err(map_vol_err)?;
      if got < read_len {
        return Err(ObjErr::Corrupt {
          expected: trunc_u32(want),
          actual: trunc_u32(got as u64),
        });
      }
      self.next_abs_read = self.next_abs_read.saturating_add(want);
      if self.skip_head > 0 {
        self.pos = self.skip_head;
        self.skip_head = 0;
      }
      if self.next_abs_read > self.abs_committed_end {
        let excess =
          usize::try_from(self.next_abs_read - self.abs_committed_end).unwrap_or(usize::MAX);
        self.buf.truncate(self.buf.len().saturating_sub(excess));
      }
    }
    Ok(())
  }
}

async fn read_and_validate_segment_header<V: VolStore>(
  vol: &V,
  base: u64,
  req: SegScanReq,
  scratch: &mut Vec<u8>,
) -> ObjResult<SegmentHeader> {
  let hdr_bytes = read_vol_exact_into(vol, base, SEGMENT_HEADER_LEN as usize, scratch).await?;
  let hdr = SegmentHeader::decode(hdr_bytes).map_err(|_| ObjErr::Corrupt {
    expected: 1,
    actual: 0,
  })?;
  if hdr.flags != 0 {
    return Err(ObjErr::Corrupt {
      expected: 0,
      actual: u32::from(hdr.flags),
    });
  }
  if StreamClass::from_tag(hdr.stream_class).is_none() {
    return Err(ObjErr::Corrupt {
      expected: 0,
      actual: u32::from(hdr.stream_class),
    });
  }
  if hdr.seg_id.get() != req.seg_id {
    return Err(ObjErr::Corrupt {
      expected: trunc_u32(req.seg_id),
      actual: trunc_u32(hdr.seg_id.get()),
    });
  }
  if hdr.seg_bytes.get() != req.seg_bytes {
    return Err(ObjErr::Corrupt {
      expected: trunc_u32(req.seg_bytes),
      actual: trunc_u32(hdr.seg_bytes.get()),
    });
  }
  if hdr.seg_gen() != req.expected_gen {
    return Err(ObjErr::Corrupt {
      expected: trunc_u32(req.expected_gen),
      actual: trunc_u32(hdr.seg_gen()),
    });
  }
  Ok(hdr)
}

fn validate_scan_range<V: VolStore>(vol: &V, req: SegScanReq) -> ObjResult<u64> {
  if req.seg_bytes < SEGMENT_HEADER_LEN {
    return Err(ObjErr::Corrupt {
      expected: SEGMENT_HEADER_LEN as u32,
      actual: trunc_u32(req.seg_bytes),
    });
  }
  if req.committed_end > req.seg_bytes {
    return Err(ObjErr::Corrupt {
      expected: trunc_u32(req.seg_bytes),
      actual: trunc_u32(req.committed_end),
    });
  }
  if req.start_off < SEGMENT_HEADER_LEN || req.start_off > req.committed_end {
    return Err(ObjErr::InvalidArg(
      format!(
        "invalid segment scan range [{}..{}) for seg {}",
        req.start_off, req.committed_end, req.seg_id
      )
      .into(),
    ));
  }
  let base = seg_base_offset(req.seg_id, req.seg_bytes)?;
  let seg_end = base.checked_add(req.seg_bytes).ok_or(ObjErr::Corrupt {
    expected: u32::MAX,
    actual: 0,
  })?;
  if seg_end > vol.capacity_byte() {
    return Err(ObjErr::Corrupt {
      expected: trunc_u32(seg_end),
      actual: trunc_u32(vol.capacity_byte()),
    });
  }
  Ok(base)
}

/// Validates `SegmentHeader` and sequentially verifies all frames in `[start_off..committed_end)`
/// using bounded aligned volume reads, failing closed with `ObjErr::Corrupt` on any header,
/// payload, CRC32C, or truncation mismatch before `committed_end`.
pub async fn scan_segment_frames<V: VolStore>(
  vol: &V,
  req: SegScanReq,
) -> ObjResult<SegScanResult> {
  let base = validate_scan_range(vol, req)?;
  let mut scratch = Vec::new();
  let header = read_and_validate_segment_header(vol, base, req, &mut scratch).await?;
  if req.start_off == req.committed_end {
    return Ok(SegScanResult {
      header,
      frame_li: Vec::new(),
      end_off: req.committed_end,
    });
  }

  let mut reader = SegChunkReader::new(vol, base, req.start_off, req.committed_end, scratch);
  let mut frame_li = Vec::new();
  let mut cursor = req.start_off;

  while cursor < req.committed_end {
    reader.fill_chunk(FRAME_HEADER_LEN as usize).await?;
    let Some(hdr_bytes) = reader.peek_slice(FRAME_HEADER_LEN as usize) else {
      return Err(ObjErr::Corrupt {
        expected: FRAME_HEADER_LEN as u32,
        actual: trunc_u32(reader.avail() as u64),
      });
    };
    let hdr = FrameHeader::decode(hdr_bytes).map_err(|_| ObjErr::Corrupt {
      expected: 1,
      actual: 0,
    })?;
    let key_len_u16 = hdr.key_len.get();
    let key_len = usize::from(key_len_u16);
    let stored_len = hdr.stored_len.get();
    let frame_len = FRAME_HEADER_LEN
      .checked_add(u64::from(key_len_u16))
      .and_then(|v| v.checked_add(u64::from(stored_len)))
      .ok_or(ObjErr::Corrupt {
        expected: u32::MAX,
        actual: 0,
      })?;
    let frame_end = cursor.checked_add(frame_len).ok_or(ObjErr::Corrupt {
      expected: u32::MAX,
      actual: 0,
    })?;
    if frame_end > req.committed_end {
      return Err(ObjErr::Corrupt {
        expected: trunc_u32(frame_end),
        actual: trunc_u32(req.committed_end),
      });
    }

    let hdr_and_key_len =
      (FRAME_HEADER_LEN as usize)
        .checked_add(key_len)
        .ok_or(ObjErr::Corrupt {
          expected: u32::MAX,
          actual: 0,
        })?;
    reader.fill_chunk(hdr_and_key_len).await?;
    let Some(hdr_and_key) = reader.peek_slice(hdr_and_key_len) else {
      return Err(ObjErr::Corrupt {
        expected: trunc_u32(hdr_and_key_len as u64),
        actual: trunc_u32(reader.avail() as u64),
      });
    };
    let key_bytes = &hdr_and_key[FRAME_HEADER_LEN as usize..];
    let obj_key = from_utf8(key_bytes)
      .map_err(|_| ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      })?
      .to_owned();

    let mut hasher = ChecksumHasher::new(ChecksumAlg::Crc32c);
    hasher.update(&hdr_and_key[..28]);
    hasher.update(key_bytes);
    reader.consume(hdr_and_key_len);

    let mut remaining = usize::try_from(stored_len).map_err(|_| ObjErr::Corrupt {
      expected: stored_len,
      actual: u32::MAX,
    })?;
    while remaining > 0 {
      if reader.avail() == 0 {
        reader.fill_chunk(1).await?;
      }
      let avail = reader.avail();
      if avail == 0 {
        return Err(ObjErr::Corrupt {
          expected: stored_len,
          actual: stored_len.saturating_sub(trunc_u32(remaining as u64)),
        });
      }
      let take_len = remaining.min(avail);
      let Some(chunk) = reader.peek_slice(take_len) else {
        return Err(ObjErr::Corrupt {
          expected: trunc_u32(take_len as u64),
          actual: 0,
        });
      };
      hasher.update(chunk);
      reader.consume(take_len);
      remaining -= take_len;
    }

    let actual_crc = hasher.finalize().value;
    let expected_crc = hdr.record_crc32c.get();
    if actual_crc != expected_crc {
      return Err(ObjErr::Corrupt {
        expected: expected_crc,
        actual: actual_crc,
      });
    }

    let codec = hdr.codec_kind().map_err(|_| ObjErr::Corrupt {
      expected: 1,
      actual: 0,
    })?;
    let stream_class = hdr.stream().map_err(|_| ObjErr::Corrupt {
      expected: 1,
      actual: 0,
    })?;
    let flags = hdr.flags.get();
    let kind = ScannedFrameKind::Object;

    frame_li.push(ScannedFrame {
      offset: cursor,
      len: frame_len,
      kind,
      obj_key,
      obj_gen: None,
      flags,
      codec,
      stream_class,
      key_len: key_len_u16,
      raw_len: hdr.raw_len.get(),
      stored_len,
      tier_id: hdr.tier_id.get(),
      dict_id: hdr.dict_id.get(),
      record_crc32c: expected_crc,
    });
    cursor = frame_end;
  }

  Ok(SegScanResult {
    header,
    frame_li,
    end_off: req.committed_end,
  })
}

/// Validates `SegmentHeader` and walks the sequential frame boundaries of
/// `[start_off..committed_end)` without verifying per-object payload CRCs, codec tags, or
/// stream tags. Header magic/version, frame header layout, and truncation fail closed with
/// `ObjErr::Corrupt`, while per-object bitrot stays visible when the object itself is read.
pub(crate) async fn scan_active_frame_bounds<V: VolStore>(
  vol: &V,
  req: SegScanReq,
) -> ObjResult<(SegmentHeader, Vec<ScannedFrameBound>, u64)> {
  let base = validate_scan_range(vol, req)?;
  let mut scratch = Vec::new();
  let header = read_and_validate_segment_header(vol, base, req, &mut scratch).await?;
  if req.start_off == req.committed_end {
    return Ok((header, Vec::new(), req.committed_end));
  }

  let mut reader = SegChunkReader::new(vol, base, req.start_off, req.committed_end, scratch);
  let mut bound_li = Vec::new();
  let mut cursor = req.start_off;

  while cursor < req.committed_end {
    reader.fill_chunk(FRAME_HEADER_LEN as usize).await?;
    let Some(hdr_bytes) = reader.peek_slice(FRAME_HEADER_LEN as usize) else {
      return Err(ObjErr::Corrupt {
        expected: FRAME_HEADER_LEN as u32,
        actual: trunc_u32(reader.avail() as u64),
      });
    };
    let hdr = *FrameHeader::ref_from_bytes(hdr_bytes).map_err(|_| ObjErr::Corrupt {
      expected: 1,
      actual: 0,
    })?;
    if hdr.magic != FRAME_MAGIC {
      return Err(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      });
    }
    let ver = hdr.version.get();
    if ver != FRAME_PROTO_VERSION {
      return Err(ObjErr::Corrupt {
        expected: u32::from(FRAME_PROTO_VERSION),
        actual: u32::from(ver),
      });
    }
    let key_len_u16 = hdr.key_len.get();
    let stored_len = hdr.stored_len.get();
    let frame_len = FRAME_HEADER_LEN
      .checked_add(u64::from(key_len_u16))
      .and_then(|v| v.checked_add(u64::from(stored_len)))
      .ok_or(ObjErr::Corrupt {
        expected: u32::MAX,
        actual: 0,
      })?;
    let frame_end = cursor.checked_add(frame_len).ok_or(ObjErr::Corrupt {
      expected: u32::MAX,
      actual: 0,
    })?;
    if frame_end > req.committed_end {
      return Err(ObjErr::Corrupt {
        expected: trunc_u32(frame_end),
        actual: trunc_u32(req.committed_end),
      });
    }

    let hdr_and_key_len = (FRAME_HEADER_LEN as usize)
      .checked_add(usize::from(key_len_u16))
      .ok_or(ObjErr::Corrupt {
        expected: u32::MAX,
        actual: 0,
      })?;
    reader.fill_chunk(hdr_and_key_len).await?;
    let Some(hdr_and_key) = reader.peek_slice(hdr_and_key_len) else {
      return Err(ObjErr::Corrupt {
        expected: trunc_u32(hdr_and_key_len as u64),
        actual: trunc_u32(reader.avail() as u64),
      });
    };
    let obj_key = from_utf8(&hdr_and_key[FRAME_HEADER_LEN as usize..])
      .ok()
      .map(str::to_owned);
    reader.consume(hdr_and_key_len);

    let mut remaining = usize::try_from(stored_len).map_err(|_| ObjErr::Corrupt {
      expected: stored_len,
      actual: u32::MAX,
    })?;
    while remaining > 0 {
      if reader.avail() == 0 {
        reader.fill_chunk(1).await?;
      }
      let avail = reader.avail();
      if avail == 0 {
        return Err(ObjErr::Corrupt {
          expected: stored_len,
          actual: stored_len.saturating_sub(trunc_u32(remaining as u64)),
        });
      }
      let take_len = remaining.min(avail);
      reader.consume(take_len);
      remaining -= take_len;
    }

    let kind = ScannedFrameKind::Object;
    bound_li.push(ScannedFrameBound {
      offset: cursor,
      kind,
      key_len: key_len_u16,
      raw_len: hdr.raw_len.get(),
      stored_len,
      obj_key,
    });
    cursor = frame_end;
  }
  Ok((header, bound_li, req.committed_end))
}
