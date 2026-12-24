//! Single-IOPS frame read, slice validation, and zero-double-CRC decoding for `DiskObjStore`.

use std::mem::take;

use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjResult, VolStore};
use crc32c_simd::crc32c;

use crate::{
  catalog::CatalogEntry,
  format::to_tier_codec,
  seg_io::{FrameSpan, read_frame_into_buf},
  seg_proto::FrameHeader,
  store::{DiskObjStore, restore_scratch},
};

impl<V: VolStore> DiskObjStore<V> {
  pub(crate) fn decode_verified_frame(
    &self,
    key: &ObjKey,
    entry: &CatalogEntry,
    buf: &mut Vec<u8>,
    meta: (FrameHeader, usize, usize),
    range: Option<(usize, usize)>,
  ) -> ObjResult<Option<Vec<u8>>> {
    let (hdr, key_start, payload_start) = meta;
    let key_slice = &buf[key_start..payload_start];
    if key_slice != key.as_str().as_bytes() {
      return Err(ObjErr::Corrupt {
        expected: crc32c(key.as_str().as_bytes()),
        actual: crc32c(key_slice),
      });
    }
    if hdr.codec_kind() != entry.codec || hdr.raw_len.get() != entry.size_byte {
      return Err(ObjErr::Corrupt {
        expected: entry.size_byte as u32,
        actual: hdr.raw_len.get() as u32,
      });
    }
    let slen = entry.stored_len as usize;
    let payload_end = payload_start + slen;
    if hdr.codec_kind() == CodecKind::Raw {
      if slen as u64 != entry.size_byte {
        return Err(ObjErr::Corrupt {
          expected: entry.size_byte as u32,
          actual: slen as u32,
        });
      }
      if entry.checksum.alg == ChecksumAlg::Crc32c {
        if hdr.payload_crc32c.get() != entry.checksum.value {
          return Err(ObjErr::Corrupt {
            expected: entry.checksum.value,
            actual: hdr.payload_crc32c.get(),
          });
        }
      } else {
        entry.checksum.verify(&buf[payload_start..payload_end])?;
      }
      let (copy_start, copy_end, out_len) = match range {
        Some((r_off, r_end)) => (payload_start + r_off, payload_start + r_end, r_end - r_off),
        None => (payload_start, payload_end, slen),
      };
      if range.is_some() && out_len <= 4096 {
        return Ok(Some(buf[copy_start..copy_end].to_vec()));
      }
      buf.copy_within(copy_start..copy_end, 0);
      buf.truncate(out_len);
      return Ok(None);
    }

    let mut codec_ref = self.codec.borrow_mut();
    let raw = codec_ref
      .decode_ref(
        to_tier_codec(hdr.codec_kind()),
        &buf[payload_start..payload_end],
        entry.size_byte as usize,
      )
      .map_err(|_| ObjErr::Corrupt {
        expected: entry.checksum.value,
        actual: 0,
      })?;
    entry.checksum.verify(raw)?;
    Ok(Some(match range {
      Some((r_off, r_end)) => raw[r_off..r_end].to_vec(),
      None => raw.to_vec(),
    }))
  }

  pub(crate) async fn read_entry_slice(
    &self,
    key: &ObjKey,
    entry: &CatalogEntry,
    range: Option<(usize, usize)>,
  ) -> ObjResult<Vec<u8>> {
    if entry.vol_id == 0 {
      return Err(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      });
    }
    let seg_id = entry.vol_id - 1;
    let seg_bytes = self.vol_meta.borrow().seg_bytes;
    let span = FrameSpan {
      seg_id,
      seg_bytes,
      frame_off: entry.offset,
      key_len: entry.key_len,
      stored_len: entry.stored_len,
    };
    let mut buf = take(&mut *self.read_scratch.borrow_mut());
    let read_res = read_frame_into_buf(&self.vol, span, &mut buf).await;
    let out = match read_res {
      Ok(meta) => self.decode_verified_frame(key, entry, &mut buf, meta, range),
      Err(err) => Err(err),
    };
    match out {
      Ok(Some(owned)) => {
        restore_scratch(&self.read_scratch, buf);
        Ok(owned)
      }
      Ok(None) => Ok(buf),
      Err(err) => {
        restore_scratch(&self.read_scratch, buf);
        Err(err)
      }
    }
  }
}
