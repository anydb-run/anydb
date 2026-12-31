use std::error::Error as StdError;

use blob_pack::{
  CompactionPicker, CompactionPolicy, Error, PackBuilder, PackIndexBuilder, PackIndexRef, PackStat,
  PackTrailer, PackView, TRAILER_LEN, decode_needle_record, encode_needle_header,
  padded_needle_len,
};

#[test]
fn roundtrip_alignment_and_absent_ids() {
  for align_shift in [6u8, 12u8] {
    let align = 1u64 << align_shift;
    let mut builder = PackBuilder::new(100 + align_shift as u64, align_shift).unwrap();
    let count = 512usize;
    for i in 0..count {
      let id = (i as u64) * 31 + 7;
      let payload = vec![(i % 251) as u8; (i * 17) % 2048];
      builder.push(id, &payload).unwrap();
    }
    let raw = builder.finish().unwrap();
    let view = PackView::from_bytes(&raw).unwrap();
    assert_eq!(view.index().len(), count);
    assert_eq!(view.trailer().align(), align);

    for i in 0..count {
      let id = (i as u64) * 31 + 7;
      let expected = vec![(i % 251) as u8; (i * 17) % 2048];
      let span = view.index().locate(id).unwrap();
      assert_eq!(span.offset % align, 0);
      assert_eq!(view.get(id).unwrap(), Some(expected.as_slice()));
    }

    // Absent IDs must never produce false positives.
    for absent in [0u64, 1, 2, 3, 999_999, u64::MAX] {
      assert_eq!(view.get(absent).unwrap(), None);
    }

    // Verified sequential iterator matches exact write order.
    let seen: Vec<_> = view.iter().map(|r| r.unwrap().0).collect();
    let expected_ids: Vec<_> = (0..count).map(|i| (i as u64) * 31 + 7).collect();
    assert_eq!(seen, expected_ids);
  }
}

#[test]
fn remote_range_read_and_header_mismatch() {
  let mut builder = PackBuilder::new(55, 6).unwrap();
  for i in 0..64u64 {
    builder
      .push(i + 10, format!("payload-{i}").as_bytes())
      .unwrap();
  }
  let raw = builder.finish().unwrap();
  let t_start = raw.len() - TRAILER_LEN;
  let trailer = PackTrailer::decode(&raw[t_start..]).unwrap();
  let idx_start = trailer.index_offset as usize;
  let idx_end = t_start;
  let index = PackIndexRef::from_parts(trailer, &raw[idx_start..idx_end]).unwrap();

  let span = index.locate(42).unwrap();
  let slice = &raw[span.offset as usize..(span.offset as usize + span.record_len as usize)];
  assert_eq!(
    decode_needle_record(slice, 42, span.raw_len).unwrap(),
    b"payload-32"
  );
  assert_eq!(
    decode_needle_record(slice, 43, span.raw_len),
    Err(Error::BlobIdMismatch)
  );
  assert_eq!(
    decode_needle_record(slice, 42, span.raw_len + 1),
    Err(Error::Truncated)
  );
}

#[test]
fn rejects_invalid_inputs_and_corruption() {
  assert!(matches!(
    PackBuilder::new(1, 5),
    Err(Error::InvalidAlignment)
  ));
  assert!(matches!(
    PackBuilder::new(1, 17),
    Err(Error::InvalidAlignment)
  ));
  assert!(matches!(
    PackBuilder::new(1, 6).unwrap().finish(),
    Err(Error::EmptyPack)
  ));

  let mut dup = PackBuilder::new(1, 6).unwrap();
  dup.push(9, b"a").unwrap();
  dup.push(9, b"b").unwrap();
  assert!(matches!(dup.finish(), Err(Error::DuplicateBlobId)));

  let mut builder = PackBuilder::new(9, 6).unwrap();
  builder.push(1, b"first").unwrap();
  builder.push(2, b"second").unwrap();
  let raw = builder.finish().unwrap();

  // Corrupt payload byte.
  let mut bad_body = raw.clone();
  bad_body[16] ^= 0x01;
  assert!(matches!(
    PackView::from_bytes(&bad_body).unwrap().get(1),
    Err(Error::ChecksumMismatch)
  ));

  // Corrupt index byte.
  let mut bad_idx = raw.clone();
  let trailer = PackTrailer::decode(&raw[raw.len() - TRAILER_LEN..]).unwrap();
  bad_idx[trailer.index_offset as usize] ^= 0x01;
  assert!(matches!(
    PackView::from_bytes(&bad_idx),
    Err(Error::ChecksumMismatch)
  ));

  // Corrupt trailer byte.
  let mut bad_tr = raw.clone();
  let last = bad_tr.len() - 1;
  bad_tr[last] ^= 0x01;
  assert!(matches!(
    PackView::from_bytes(&bad_tr),
    Err(Error::ChecksumMismatch)
  ));

  // Truncated pack.
  assert!(matches!(
    PackView::from_bytes(&raw[..10]),
    Err(Error::Truncated)
  ));

  // Bad magic.
  let mut bad_magic = raw.clone();
  let t_start = bad_magic.len() - TRAILER_LEN;
  bad_magic[t_start] = b'X';
  assert!(matches!(
    PackView::from_bytes(&bad_magic),
    Err(Error::InvalidFormat)
  ));
}

#[test]
fn compaction_picker_is_deterministic_and_budgeted() {
  let stat_li = [
    PackStat {
      pack_id: 10,
      total_bytes: 100,
      live_bytes: 20,
    },
    PackStat {
      pack_id: 20,
      total_bytes: 200,
      live_bytes: 40,
    },
    PackStat {
      pack_id: 30,
      total_bytes: 100,
      live_bytes: 20,
    },
    PackStat {
      pack_id: 40,
      total_bytes: 100,
      live_bytes: 90,
    },
    PackStat {
      pack_id: 50,
      total_bytes: 500,
      live_bytes: 50,
    },
  ];
  let policy = CompactionPolicy {
    min_live_ratio_bps: 5_000,
    min_reclaim_bytes: 50,
    max_batch_bytes: 350,
  };
  // Order: pack 50 (10%, skipped > budget), pack 20 (20%, reclaim 160), pack 10 (20%, reclaim 80, id 10), pack 30 (20%, reclaim 80, id 30).
  assert_eq!(CompactionPicker::pick(&stat_li, policy), vec![20, 10]);
}

#[test]
fn locate_batch_matches_single_lookup() {
  let mut builder = PackBuilder::new(99, 6).unwrap();
  let mut id_li = Vec::new();
  for i in 0..150u64 {
    let id = i * 19 + 5;
    builder.push(id, format!("v-{i}").as_bytes()).unwrap();
    id_li.push(id);
  }
  let raw = builder.finish().unwrap();
  let view = PackView::from_bytes(&raw).unwrap();
  let mut batch_out = vec![None; id_li.len()];
  view.index().locate_batch(&id_li, &mut batch_out);
  for (i, &id) in id_li.iter().enumerate() {
    assert_eq!(batch_out[i], view.index().locate(id));
  }
}

#[test]
fn needle_header_bitflip_is_checksum_mismatch_and_index_rejects_bad_layout() {
  let mut builder = PackBuilder::new(77, 6).unwrap();
  for id in [10u64, 42, 99, 256] {
    builder
      .push(id, format!("blob-{id}-data").as_bytes())
      .unwrap();
  }
  let raw = builder.finish().unwrap();
  let t_start = raw.len() - TRAILER_LEN;
  let trailer = PackTrailer::decode(&raw[t_start..]).unwrap();
  let idx_start = trailer.index_offset as usize;
  let idx_end = t_start;
  let index = PackIndexRef::from_parts(trailer, &raw[idx_start..idx_end]).unwrap();
  let span = index.locate(42).unwrap();
  let rec_start = span.offset as usize;
  let rec_end = rec_start + span.record_len as usize;

  // Every single-bit flip in needle header bytes 0..12 (`blob_id` / `raw_len`) must report ChecksumMismatch.
  for byte_off in 0..12 {
    for bit in 0..8u8 {
      let mut flipped = raw.clone();
      flipped[rec_start + byte_off] ^= 1 << bit;
      assert_eq!(
        decode_needle_record(&flipped[rec_start..rec_end], 42, span.raw_len),
        Err(Error::ChecksumMismatch),
        "decode_needle_record byte={byte_off} bit={bit}"
      );
      let view = PackView::from_bytes(&flipped).unwrap();
      assert_eq!(
        view.get(42),
        Err(Error::ChecksumMismatch),
        "PackView::get byte={byte_off} bit={bit}"
      );
    }
  }

  // Absent ID hitting a valid needle via MPH must still report BlobIdMismatch / Ok(None).
  let absent_id = (1000..5000u64)
    .find(|&cand| index.locate(cand).is_some())
    .unwrap();
  let cand_span = index.locate(absent_id).unwrap();
  let cand_slice =
    &raw[cand_span.offset as usize..(cand_span.offset as usize + cand_span.record_len as usize)];
  assert_eq!(
    decode_needle_record(cand_slice, absent_id, cand_span.raw_len),
    Err(Error::BlobIdMismatch)
  );
  assert_eq!(
    PackView::from_bytes(&raw).unwrap().get(absent_id).unwrap(),
    None
  );

  // Tamper bit-packed `slot_to_phys` (2 bits/slot for 4 entries) with duplicate `phys_idx = 0`.
  let mph_len = u32::from_le_bytes(raw[idx_start..idx_start + 4].try_into().unwrap()) as usize;
  let ef_len = u32::from_le_bytes(raw[idx_start + 4..idx_start + 8].try_into().unwrap()) as usize;
  let slot_tab_off = 13 + mph_len + ef_len;
  let mut dup_idx = raw[idx_start..idx_end].to_vec();
  dup_idx[slot_tab_off] = 0;
  let mut dup_trailer = trailer;
  dup_trailer.index_crc32c = crc32c_simd::crc32c(&dup_idx);
  assert_eq!(
    PackIndexRef::from_parts(dup_trailer, &dup_idx).err(),
    Some(Error::InvalidLayout)
  );

  // Tamper bit-packed `raw_len_tab` so record 0 overlaps record 1's aligned start (`offset + 16 + raw_len > 64`).
  let mut overlap_builder = PackBuilder::new(78, 6).unwrap();
  overlap_builder.push(1, &[0x11u8; 10]).unwrap();
  overlap_builder.push(2, &[0x22u8; 74]).unwrap();
  let overlap_raw = overlap_builder.finish().unwrap();
  let ov_t_start = overlap_raw.len() - TRAILER_LEN;
  let ov_trailer = PackTrailer::decode(&overlap_raw[ov_t_start..]).unwrap();
  let ov_idx_start = ov_trailer.index_offset as usize;
  let ov_mph_len = u32::from_le_bytes(
    overlap_raw[ov_idx_start..ov_idx_start + 4]
      .try_into()
      .unwrap(),
  ) as usize;
  let ov_ef_len = u32::from_le_bytes(
    overlap_raw[ov_idx_start + 4..ov_idx_start + 8]
      .try_into()
      .unwrap(),
  ) as usize;
  // For 2 entries (`slot_bits = 1`), `slot_to_phys` occupies 1 byte and `raw_len` delta occupies 7 bits (`max_delta = 64`).
  let ov_raw_len_off = 13 + ov_mph_len + ov_ef_len + 1;
  let mut overlap_idx = overlap_raw[ov_idx_start..ov_t_start].to_vec();
  overlap_idx[ov_raw_len_off] = (overlap_idx[ov_raw_len_off] & !0x7F) | 64;
  let mut overlap_trailer = ov_trailer;
  overlap_trailer.index_crc32c = crc32c_simd::crc32c(&overlap_idx);
  assert_eq!(
    PackIndexRef::from_parts(overlap_trailer, &overlap_idx).err(),
    Some(Error::InvalidLayout)
  );
}

#[test]
fn df1_05_trailer_is_compact_and_validates_flags_version_and_single_entry()
-> Result<(), Box<dyn StdError>> {
  const { assert!(TRAILER_LEN == 34) };

  let mut single = PackBuilder::new(501, 6)?;
  single.push(42, b"only-needle")?;
  let raw = single.finish()?;
  let t_start = raw.len() - TRAILER_LEN;
  let view = PackView::from_bytes(&raw)?;
  assert_eq!(view.get(42), Ok(Some(&b"only-needle"[..])));
  assert_eq!(view.get(43), Ok(None));

  // Non-zero flags in v1 trailer must fail with InvalidFormat.
  let mut bad_flags = raw[t_start..].to_vec();
  bad_flags[5] = 0x01;
  let fcrc = crc32c_simd::crc32c(&bad_flags[0..30]);
  bad_flags[30..34].copy_from_slice(&fcrc.to_le_bytes());
  assert_eq!(PackTrailer::decode(&bad_flags), Err(Error::InvalidFormat));

  // Unsupported version nibble must fail with UnsupportedVersion.
  let mut bad_ver = raw[t_start..].to_vec();
  bad_ver[4] = (2 << 4) | (bad_ver[4] & 0x0F);
  let vcrc = crc32c_simd::crc32c(&bad_ver[0..30]);
  bad_ver[30..34].copy_from_slice(&vcrc.to_le_bytes());
  assert_eq!(
    PackTrailer::decode(&bad_ver),
    Err(Error::UnsupportedVersion)
  );
  Ok(())
}

#[test]
fn df1_05_4096_small_objects_index_shrinks_over_40_percent_and_locate_batch_matches()
-> Result<(), Box<dyn StdError>> {
  for varied in [false, true] {
    let mut builder = PackBuilder::new(900 + u64::from(varied), 6)?;
    let count = 4096usize;
    let mut id_li = Vec::with_capacity(count);
    for i in 0..count {
      let id = (i as u64) * 13 + 3;
      let len = if varied { 512 + (i % 1024) } else { 1024 };
      let payload = vec![(i & 0xFF) as u8; len];
      builder.push(id, &payload)?;
      id_li.push(id);
    }
    let raw = builder.finish()?;
    let t_start = raw.len() - TRAILER_LEN;
    let trailer = PackTrailer::decode(&raw[t_start..])?;
    let idx_start = trailer.index_offset as usize;
    let new_index_len = t_start - idx_start;

    let mph_arr: [u8; 4] = raw[idx_start..idx_start + 4].try_into()?;
    let ef_arr: [u8; 4] = raw[idx_start + 4..idx_start + 8].try_into()?;
    let mph_len = u32::from_le_bytes(mph_arr) as usize;
    let ef_len = u32::from_le_bytes(ef_arr) as usize;
    let old_index_len = 8 + mph_len + ef_len + count * 8;
    assert!(
      new_index_len * 100 <= old_index_len * 60,
      "varied={varied}: expected >=40% index reduction, new={new_index_len} old={old_index_len}"
    );

    let view = PackView::from_bytes(&raw)?;
    let mut batch_out = vec![None; count];
    view.index().locate_batch(&id_li, &mut batch_out);
    for (i, &id) in id_li.iter().enumerate() {
      let single = view.index().locate(id);
      assert_eq!(batch_out[i], single);
      let expected_len = if varied { 512 + (i % 1024) } else { 1024 };
      assert_eq!(single.map(|s| s.raw_len as usize), Some(expected_len));
    }
  }
  Ok(())
}

#[test]
fn streaming_index_builder_matches_pack_builder_bytes() -> Result<(), Box<dyn StdError>> {
  let pack_id = 77u64;
  let align_shift = 6u8;
  let items: Vec<(u64, Vec<u8>)> = (0..64u64)
    .map(|i| (i * 17 + 3, vec![(i % 251) as u8; (i as usize * 13) % 1024]))
    .collect();

  let mut builder = PackBuilder::new(pack_id, align_shift)?;
  for (id, payload) in &items {
    builder.push(*id, payload)?;
  }
  let expected = builder.finish()?;

  let mut idx = PackIndexBuilder::with_capacity(pack_id, align_shift, items.len())?;
  let mut body = Vec::new();
  for (id, payload) in &items {
    let placement = idx.push_len(*id, payload.len())?;
    assert_eq!(placement.offset as usize, body.len());
    let (hdr, raw_len) = encode_needle_header(*id, payload)?;
    assert_eq!(raw_len, placement.raw_len);
    let (padded, pad_len) = padded_needle_len(raw_len, align_shift)?;
    assert_eq!(pad_len, placement.pad_len);
    body.extend_from_slice(&hdr);
    body.extend_from_slice(payload);
    body.resize(body.len() + pad_len, 0);
    assert_eq!(body.len() as u64, placement.offset + padded);
  }
  let footer = idx.finish()?;
  assert_eq!(footer.body_bytes as usize, body.len());
  assert_eq!(
    footer.live_bytes,
    items
      .iter()
      .map(|(_, payload)| payload.len() as u64)
      .sum::<u64>()
  );
  body.extend_from_slice(&footer.footer);
  assert_eq!(body, expected);
  Ok(())
}
