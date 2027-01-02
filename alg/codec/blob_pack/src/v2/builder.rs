//! In-memory `BLPK v2` pack volume builder.

use alloc::{vec, vec::Vec};

use crc32c_simd::crc32c;
use eliasfano::EliasFano;
use ptr_mph::{Error as PtrMphError, PtrMph};

use super::format::{
  INDEX_V2_HDR_LEN, MAX_DIGEST_ALG, NEEDLE_HDR_V2_LEN, NeedleAlgFlags, NeedleSpanV2,
  PACK_FLAG_COMPRESSED_NEEDLES, PACK_FLAG_CONTENT_DIGEST, PACK_FLAG_ENCRYPTED_NEEDLES,
  PACK_FLAG_HAS_ENVELOPE, PACK_INCOMPAT_ENVELOPE_REQUIRED, PACK_INCOMPAT_NEEDLE_ALG, PackTrailerV2,
  TRAILER_V2_LEN, VERSION_V2, encode_needle_header_v2, padded_needle_len_v2,
};
use crate::{
  error::Error,
  format::{
    MAX_ALIGN_SHIFT, MIN_ALIGN_SHIFT, append_packed_u32, bits_for_max, packed_table_bytes,
    slot_bits,
  },
};

#[derive(Debug, Clone, Copy)]
struct EntryMetaV2 {
  blob_id: u64,
  offset: u64,
  raw_len: u32,
  stored_len: u32,
  alg_flags: NeedleAlgFlags,
}

/// Options controlling `BLPK v2` pack trailer metadata, content digest, and envelope tail.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PackV2Opts<'a> {
  /// Package content digest algorithm tag.
  pub digest_alg: u8,
  /// End-to-end 128-bit content digest across the pack.
  pub content_digest: [u8; 16],
  /// Optional pack-level envelope tail bytes (e.g. `CENV v2` header).
  pub envelope_tail: &'a [u8],
  /// Additional forward-compatible `flags` bits.
  pub flags: u16,
  /// Required `incompat_flags` bits.
  pub incompat_flags: u16,
}

/// In-memory `BLPK v2` pack volume builder supporting per-needle algorithm metadata and envelope tails.
#[derive(Debug, Clone)]
pub struct PackBuilderV2 {
  pack_id: u64,
  align_shift: u8,
  body: Vec<u8>,
  entries: Vec<EntryMetaV2>,
}

impl PackBuilderV2 {
  /// Creates an empty `BLPK v2` pack builder.
  pub fn new(pack_id: u64, align_shift: u8) -> Result<Self, Error> {
    if !(MIN_ALIGN_SHIFT..=MAX_ALIGN_SHIFT).contains(&align_shift) {
      return Err(Error::InvalidAlignment);
    }
    Ok(Self {
      pack_id,
      align_shift,
      body: Vec::new(),
      entries: Vec::new(),
    })
  }

  /// Appends an uncompressed/unencrypted `Raw` needle.
  pub fn push(&mut self, blob_id: u64, payload: &[u8]) -> Result<NeedleSpanV2, Error> {
    let raw_len = u32::try_from(payload.len()).map_err(|_| Error::LimitExceeded)?;
    self.push_encoded(blob_id, raw_len, payload, NeedleAlgFlags::RAW)
  }

  /// Appends a pre-encoded (compressed/encrypted) needle with explicit `raw_len` and `alg_flags`.
  pub fn push_encoded(
    &mut self,
    blob_id: u64,
    raw_len: u32,
    stored_payload: &[u8],
    alg_flags: NeedleAlgFlags,
  ) -> Result<NeedleSpanV2, Error> {
    if !alg_flags.is_consistent() {
      return Err(Error::InvalidFormat);
    }
    let (hdr, stored_len) = encode_needle_header_v2(blob_id, raw_len, stored_payload, alg_flags)?;
    let (padded_len, pad_len) = padded_needle_len_v2(stored_len, self.align_shift)?;
    let record_len = u32::try_from(NEEDLE_HDR_V2_LEN)
      .ok()
      .and_then(|h| h.checked_add(stored_len))
      .ok_or(Error::LimitExceeded)?;
    let offset = u64::try_from(self.body.len()).map_err(|_| Error::LimitExceeded)?;
    let pad_usize = usize::try_from(padded_len).map_err(|_| Error::LimitExceeded)?;
    self.body.reserve(pad_usize);
    self.body.extend_from_slice(&hdr);
    self.body.extend_from_slice(stored_payload);
    if pad_len > 0 {
      self.body.resize(self.body.len() + pad_len, 0);
    }
    self.entries.push(EntryMetaV2 {
      blob_id,
      offset,
      raw_len,
      stored_len,
      alg_flags,
    });
    Ok(NeedleSpanV2 {
      offset,
      raw_len,
      stored_len,
      alg_flags,
      record_len,
    })
  }

  /// Finalizes the immutable `BLPK v2` volume with optional package digest and envelope tail.
  pub fn finish(self, opts: PackV2Opts<'_>) -> Result<Vec<u8>, Error> {
    if self.entries.is_empty() {
      return Err(Error::EmptyPack);
    }
    if opts.digest_alg > MAX_DIGEST_ALG {
      return Err(Error::InvalidFormat);
    }
    if opts.digest_alg == 0
      && ((opts.flags & PACK_FLAG_CONTENT_DIGEST) != 0 || opts.content_digest != [0_u8; 16])
    {
      return Err(Error::InvalidFormat);
    }
    if ((opts.flags & PACK_FLAG_HAS_ENVELOPE) != 0
      || (opts.incompat_flags & PACK_INCOMPAT_ENVELOPE_REQUIRED) != 0)
      && opts.envelope_tail.is_empty()
    {
      return Err(Error::InvalidFormat);
    }
    let entry_n = u32::try_from(self.entries.len()).map_err(|_| Error::LimitExceeded)?;
    let envelope_len = u32::try_from(opts.envelope_tail.len()).map_err(|_| Error::LimitExceeded)?;
    let index_offset = u64::try_from(self.body.len()).map_err(|_| Error::LimitExceeded)?;

    let mut id_li = Vec::with_capacity(self.entries.len());
    let mut unit_li = Vec::with_capacity(self.entries.len());
    for e in &self.entries {
      id_li.push(e.blob_id);
      unit_li.push(e.offset >> self.align_shift);
    }

    let mph = PtrMph::from_hashes(&id_li).map_err(|err| match err {
      PtrMphError::DuplicateKey => Error::DuplicateBlobId,
      _ => Error::InvalidLayout,
    })?;
    let mph_bytes = mph.to_bytes();
    let ef = EliasFano::from_sorted(&unit_li).map_err(|_| Error::InvalidLayout)?;
    let ef_bytes = ef.to_bytes();

    let mut slot_to_phys = vec![0_u32; self.entries.len()];
    for (phys_idx, &id) in id_li.iter().enumerate() {
      let slot = mph.index_hash(id);
      if slot >= self.entries.len() {
        return Err(Error::InvalidLayout);
      }
      slot_to_phys[slot] = phys_idx as u32;
    }

    let mut min_raw_len = u32::MAX;
    let mut max_raw_len = 0_u32;
    let mut min_stored_len = u32::MAX;
    let mut max_stored_len = 0_u32;
    let base_alg = self.entries[0].alg_flags.0;
    let mut any_diff_alg = false;
    let mut any_comp = false;
    let mut any_enc = false;

    for e in &self.entries {
      min_raw_len = min_raw_len.min(e.raw_len);
      max_raw_len = max_raw_len.max(e.raw_len);
      min_stored_len = min_stored_len.min(e.stored_len);
      max_stored_len = max_stored_len.max(e.stored_len);
      if e.alg_flags.0 != base_alg {
        any_diff_alg = true;
      }
      if e.alg_flags.comp_alg() != 0 {
        any_comp = true;
      }
      if e.alg_flags.enc_alg() != 0 {
        any_enc = true;
      }
    }

    let raw_len_bits = bits_for_max(max_raw_len - min_raw_len);
    let stored_len_bits = bits_for_max(max_stored_len - min_stored_len);
    let alg_bits = if any_diff_alg { 16_u8 } else { 0_u8 };
    let phys_bits = slot_bits(self.entries.len());

    let mph_len = u32::try_from(mph_bytes.len()).map_err(|_| Error::LimitExceeded)?;
    let ef_len = u32::try_from(ef_bytes.len()).map_err(|_| Error::LimitExceeded)?;
    let slot_tab_bytes =
      packed_table_bytes(self.entries.len(), phys_bits).ok_or(Error::LimitExceeded)?;
    let raw_tab_bytes =
      packed_table_bytes(self.entries.len(), raw_len_bits).ok_or(Error::LimitExceeded)?;
    let stored_tab_bytes =
      packed_table_bytes(self.entries.len(), stored_len_bits).ok_or(Error::LimitExceeded)?;
    let alg_tab_bytes =
      packed_table_bytes(self.entries.len(), alg_bits).ok_or(Error::LimitExceeded)?;

    let idx_total = INDEX_V2_HDR_LEN
      .checked_add(mph_bytes.len())
      .and_then(|v| v.checked_add(ef_bytes.len()))
      .and_then(|v| v.checked_add(slot_tab_bytes))
      .and_then(|v| v.checked_add(raw_tab_bytes))
      .and_then(|v| v.checked_add(stored_tab_bytes))
      .and_then(|v| v.checked_add(alg_tab_bytes))
      .ok_or(Error::LimitExceeded)?;

    let mut out = self.body;
    out.reserve(
      idx_total
        .checked_add(opts.envelope_tail.len())
        .and_then(|v| v.checked_add(TRAILER_V2_LEN))
        .ok_or(Error::LimitExceeded)?,
    );
    let idx_start = out.len();
    out.extend_from_slice(&mph_len.to_le_bytes());
    out.extend_from_slice(&ef_len.to_le_bytes());
    out.extend_from_slice(&min_raw_len.to_le_bytes());
    out.extend_from_slice(&min_stored_len.to_le_bytes());
    out.extend_from_slice(&base_alg.to_le_bytes());
    out.push(raw_len_bits);
    out.push(stored_len_bits);
    out.push(alg_bits);
    out.extend_from_slice(&mph_bytes);
    out.extend_from_slice(&ef_bytes);
    append_packed_u32(&mut out, slot_to_phys.iter().copied(), phys_bits);
    append_packed_u32(
      &mut out,
      self.entries.iter().map(|e| e.raw_len - min_raw_len),
      raw_len_bits,
    );
    append_packed_u32(
      &mut out,
      self.entries.iter().map(|e| e.stored_len - min_stored_len),
      stored_len_bits,
    );
    if alg_bits != 0 {
      append_packed_u32(
        &mut out,
        self.entries.iter().map(|e| u32::from(e.alg_flags.0)),
        alg_bits,
      );
    }

    let index_crc32c = crc32c(&out[idx_start..]);
    let envelope_crc32c = if envelope_len > 0 {
      crc32c(opts.envelope_tail)
    } else {
      0
    };
    out.extend_from_slice(opts.envelope_tail);

    let mut flags = opts.flags;
    if (flags & PACK_FLAG_COMPRESSED_NEEDLES) != 0 && !any_comp {
      return Err(Error::InvalidFormat);
    }
    if (flags & PACK_FLAG_ENCRYPTED_NEEDLES) != 0 && !any_enc {
      return Err(Error::InvalidFormat);
    }
    if envelope_len > 0 {
      flags |= PACK_FLAG_HAS_ENVELOPE;
    }
    if any_comp {
      flags |= PACK_FLAG_COMPRESSED_NEEDLES;
    }
    if any_enc {
      flags |= PACK_FLAG_ENCRYPTED_NEEDLES;
    }
    if opts.digest_alg != 0 {
      flags |= PACK_FLAG_CONTENT_DIGEST;
    }

    let mut incompat_flags = opts.incompat_flags;
    if any_comp || any_enc || base_alg != 0 || any_diff_alg {
      incompat_flags |= PACK_INCOMPAT_NEEDLE_ALG;
    }

    let trailer = PackTrailerV2 {
      version: VERSION_V2,
      align_shift: self.align_shift,
      digest_alg: opts.digest_alg,
      flags,
      incompat_flags,
      pack_id: self.pack_id,
      entry_n,
      envelope_len,
      index_offset,
      index_crc32c,
      envelope_crc32c,
      content_digest: opts.content_digest,
    };
    out.extend_from_slice(&trailer.encode()?);
    Ok(out)
  }
}
