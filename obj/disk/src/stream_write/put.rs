//! Single-buffer object append path shared by `put` and small compressed streams.

use std::mem::take;

use anydb_spi_obj::{Checksum, CodecKind, ObjErr, ObjKey, ObjMeta, ObjResult, PutCond, VolStore};
use anydb_spi_type::Epoch;
use ihash::hash128;
use tier_codec::{DefaultCodecPolicy, EncodeOpts};

use crate::{
  format::{from_tier_codec, prepare_frame_write, tier_profile_for_codec},
  seg_io::{AppendTailCtx, FRAME_HEADER_LEN, FrameWriteLoc, FrameWriteParts, append_frame_at},
  store::{DiskObjStore, PublishFrameReq, restore_scratch},
};

impl<V: VolStore> DiskObjStore<V> {
  pub(crate) async fn put_inner_locked(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: &PutCond,
    payload_checksum: Checksum,
    cur_fence: Epoch,
  ) -> ObjResult<ObjMeta> {
    let raw_len = data.len();
    let key_bytes = key.as_str().as_bytes();
    let key_len = u16::try_from(key_bytes.len())
      .map_err(|_| ObjErr::InvalidArg("key exceeds u16::MAX".into()))?;
    let profile = tier_profile_for_codec(cond.codec);
    let policy = DefaultCodecPolicy::new();

    let mut comp_buf = take(&mut *self.comp_scratch.borrow_mut());
    let mut stored_codec = CodecKind::Raw;
    let mut high_entropy = cond.high_entropy_hint;
    let stored_len_usize: usize;

    if cond.codec == CodecKind::Raw {
      stored_len_usize = raw_len;
    } else {
      if comp_buf.len() < raw_len {
        comp_buf.resize(raw_len, 0);
      }
      let encoded = self.codec.borrow_mut().encode_into(
        data,
        &mut comp_buf[..raw_len],
        EncodeOpts {
          tier: profile,
          inherited_high_entropy: cond.high_entropy_hint,
          policy: &policy,
          dict: None,
        },
      );
      match encoded {
        Ok(enc) => {
          stored_codec = from_tier_codec(enc.codec);
          stored_len_usize = enc.stored_len;
          high_entropy = enc.high_entropy_hint;
        }
        Err(err) => {
          restore_scratch(&self.comp_scratch, comp_buf);
          return Err(ObjErr::Backend(
            format!("codec encode failed: {err}").into(),
          ));
        }
      }
    }

    let stored_slice = if stored_codec == CodecKind::Raw {
      data
    } else {
      &comp_buf[..stored_len_usize]
    };

    let prepared = prepare_frame_write(
      key_bytes,
      raw_len,
      stored_slice,
      stored_codec,
      cond.stream_class,
      high_entropy,
    );
    let prepared = match prepared {
      Ok(ok) => ok,
      Err(err) => {
        restore_scratch(&self.comp_scratch, comp_buf);
        return Err(err);
      }
    };

    let needed = FRAME_HEADER_LEN
      .saturating_add(u64::from(key_len))
      .saturating_add(u64::from(prepared.stored_len));
    let (seg_id, frame_off) = match self.allocate_frame_space_locked(needed).await {
      Ok(loc) => loc,
      Err(err) => {
        restore_scratch(&self.comp_scratch, comp_buf);
        return Err(err);
      }
    };

    let mut write_scratch = take(&mut *self.write_scratch.borrow_mut());
    let mut tail = self.tail_page.borrow_mut().take();
    let seg_bytes = self.vol_meta.borrow().seg_bytes;
    let append_res = append_frame_at(
      &self.vol,
      FrameWriteLoc {
        seg_id,
        seg_bytes,
        frame_off,
      },
      FrameWriteParts {
        hdr: &prepared.hdr,
        key_bytes,
        stored_payload: stored_slice,
        trailer: &prepared.trailer,
      },
      AppendTailCtx {
        write_scratch: &mut write_scratch,
        tail: &mut tail,
      },
    )
    .await;
    *self.tail_page.borrow_mut() = tail;
    restore_scratch(&self.write_scratch, write_scratch);
    restore_scratch(&self.comp_scratch, comp_buf);
    self.scratch_reclaim.ensure_armed();
    let new_end = append_res?;

    let (next_lsn, next_gen, cur_wal_len) = {
      let state = self.catalog.borrow();
      (
        state.next_lsn.saturating_add(1),
        state.max_version.saturating_add(1),
        state.synced_wal_len,
      )
    };
    let content_digest = hash128(data).to_le_bytes();
    let etag = u64::from_le_bytes([
      content_digest[0],
      content_digest[1],
      content_digest[2],
      content_digest[3],
      content_digest[4],
      content_digest[5],
      content_digest[6],
      content_digest[7],
    ]) ^ next_gen;
    self
      .publish_frame_locked(PublishFrameReq {
        key,
        seg_id,
        frame_off,
        new_end,
        size_byte: raw_len as u64,
        stored_len: prepared.stored_len,
        etag,
        content_digest,
        payload_checksum,
        epoch: cur_fence,
        stored_codec,
        stream_class: cond.stream_class,
        high_entropy,
        next_lsn,
        next_gen,
        cur_wal_len,
      })
      .await
  }
}
