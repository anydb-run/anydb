use blob_pack::{
  CompactionPicker, CompactionPolicy, PackBuilder, PackIndexRef, PackStat, PackTrailer, PackView,
  TRAILER_LEN, decode_needle_record,
};

fn main() {
  // Pack small objects aligned to 64 bytes (1 << 6).
  let mut builder = PackBuilder::new(7, 6).expect("create pack builder");
  builder
    .push(1001, b"hello small object")
    .expect("push 1001");
  builder
    .push(1002, b"second blob payload")
    .expect("push 1002");
  let raw = builder.finish().expect("seal pack");

  // Full in-memory zero-copy lookup.
  let view = PackView::from_bytes(&raw).expect("open pack view");
  assert_eq!(
    view.get(1001).expect("read 1001"),
    Some(&b"hello small object"[..])
  );
  assert_eq!(view.get(9999).expect("absent id"), None);

  // Remote single-IO range-read simulation using trailer + footer index.
  let trailer_start = raw.len() - TRAILER_LEN;
  let trailer = PackTrailer::decode(&raw[trailer_start..]).expect("decode trailer");
  let idx_start = trailer.index_offset as usize;
  let idx_end = trailer_start;
  let index = PackIndexRef::from_parts(trailer, &raw[idx_start..idx_end]).expect("open index");
  let span = index.locate(1002).expect("locate span");
  let slice = &raw[span.offset as usize..(span.offset as usize + span.record_len as usize)];
  let body = decode_needle_record(slice, 1002, span.raw_len).expect("verify needle");
  assert_eq!(body, b"second blob payload");

  // Deterministic compaction volume selection.
  let stat_li = [
    PackStat {
      pack_id: 1,
      total_bytes: 1000,
      live_bytes: 900,
    },
    PackStat {
      pack_id: 2,
      total_bytes: 1000,
      live_bytes: 200,
    },
    PackStat {
      pack_id: 3,
      total_bytes: 1000,
      live_bytes: 400,
    },
  ];
  let pick_li = CompactionPicker::pick(
    &stat_li,
    CompactionPolicy {
      min_live_ratio_bps: 5_000,
      min_reclaim_bytes: 500,
      max_batch_bytes: 2_000,
    },
  );
  assert_eq!(pick_li, vec![2, 3]);
  println!(
    "pack_bytes={} entries={} pick_li={pick_li:?}",
    raw.len(),
    view.index().len()
  );
}
