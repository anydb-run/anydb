//! Integration tests for run buffering, framed decoding, duplicate policies,
//! incremental k-way merging, and multi-round merge simulation.

use std::{error::Error, io};

use ext_sort::{
  DEFAULT_BUDGET_BYTE, DEFAULT_MERGE_FAN_IN, DEFAULT_READ_CHUNK_BYTE, DEFAULT_WRITE_CHUNK_BYTE,
  DecodeStep, DupPolicy, FrameDecoder, KWayMerge, MergeStep, RunBuffer, SortCfg, SortEntry,
  SortError, encode_batch, encode_record, next_merge_round,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn entry(key: &str, value: &str) -> SortEntry {
  (key.as_bytes().to_vec(), value.as_bytes().to_vec())
}

fn decode_chunks(raw: &[u8], chunk_size: usize) -> Result<Vec<SortEntry>, SortError> {
  let mut decoder = FrameDecoder::new();
  let mut out = Vec::new();
  let mut pos = 0_usize;
  while pos < raw.len() {
    let end = (pos + chunk_size).min(raw.len());
    decoder.feed(&raw[pos..end]);
    pos = end;
    loop {
      match decoder.next_record()? {
        DecodeStep::Record(record) => out.push(record),
        DecodeStep::NeedMore => break,
        DecodeStep::End => break,
      }
    }
  }
  decoder.mark_eof();
  loop {
    match decoder.next_record()? {
      DecodeStep::Record(record) => out.push(record),
      DecodeStep::NeedMore => return Err(SortError::CorruptRecord),
      DecodeStep::End => break,
    }
  }
  Ok(out)
}

fn decode_all(raw: &[u8]) -> Result<Vec<SortEntry>, SortError> {
  decode_chunks(raw, raw.len().max(1))
}

fn merge_streams(
  streams: &[Vec<SortEntry>],
  policy: DupPolicy,
) -> Result<Vec<SortEntry>, SortError> {
  let mut cursors = vec![0_usize; streams.len()];
  let heads = streams
    .iter()
    .map(|stream| stream.first().cloned())
    .collect();
  let mut merge = KWayMerge::from_heads(heads, policy);
  let mut out = Vec::new();
  loop {
    let next = merge.next_with(|idx| -> Result<Option<SortEntry>, SortError> {
      let Some(stream) = streams.get(idx) else {
        return Err(SortError::CorruptRecord);
      };
      let Some(cursor) = cursors.get_mut(idx) else {
        return Err(SortError::CorruptRecord);
      };
      *cursor += 1;
      Ok(stream.get(*cursor).cloned())
    })?;
    match next {
      Some(record) => out.push(record),
      None => break,
    }
  }
  Ok(out)
}

fn merge_runs_rounds(
  mut run_li: Vec<Vec<u8>>,
  fan_in: usize,
  policy: DupPolicy,
) -> Result<Vec<SortEntry>, SortError> {
  while run_li.len() > fan_in {
    let batches = next_merge_round(run_li, fan_in);
    let mut next_round = Vec::with_capacity(batches.len());
    for batch in batches {
      if batch.len() == 1 {
        if let Some(single) = batch.into_iter().next() {
          next_round.push(single);
        }
        continue;
      }
      let mut streams = Vec::with_capacity(batch.len());
      for raw in &batch {
        streams.push(decode_all(raw)?);
      }
      let merged = merge_streams(&streams, policy)?;
      let mut encoded = Vec::new();
      encode_batch(
        merged
          .iter()
          .map(|(key, value)| (key.as_slice(), value.as_slice())),
        &mut encoded,
      );
      next_round.push(encoded);
    }
    run_li = next_round;
  }
  let mut streams = Vec::with_capacity(run_li.len());
  for raw in &run_li {
    streams.push(decode_all(raw)?);
  }
  merge_streams(&streams, policy)
}

#[test]
fn run_buffer_in_memory_fast_path_stays_within_budget() -> TestResult {
  let mut buf = RunBuffer::new(256, DupPolicy::DedupeIdentical);
  assert!(buf.is_empty());
  assert_eq!(buf.len(), 0);
  assert_eq!(buf.byte_used(), 0);
  assert!(!buf.is_over_budget());
  assert!(buf.push_fits(b"alpha", b"one"));
  for idx in 0..8_u8 {
    let key = vec![b'k', b'a' + idx];
    let value = vec![b'v', b'a' + idx];
    assert!(buf.push_fits(&key, &value));
    buf.push(key, value);
    assert!(!buf.is_over_budget());
  }
  assert_eq!(buf.len(), 8);
  assert_eq!(buf.byte_used(), 8 * 4);
  let sorted = buf.drain_sorted().map_err(|_| "drain failed")?;
  assert_eq!(sorted.len(), 8);
  assert!(sorted.windows(2).all(|pair| pair[0].0 <= pair[1].0));
  assert!(buf.is_empty());
  assert_eq!(buf.byte_used(), 0);

  // An oversized single entry is accepted while empty, then flagged over budget.
  let mut small = RunBuffer::new(4, DupPolicy::KeepAll);
  assert!(small.push_fits(b"long-key", b"long-value"));
  small.push(b"long-key".to_vec(), b"long-value".to_vec());
  assert!(small.is_over_budget());
  assert!(!small.push_fits(b"x", b"y"));
  small.clear();
  assert!(small.is_empty());
  assert_eq!(small.len(), 0);
  assert!(!small.is_over_budget());
  Ok(())
}

#[test]
fn frame_decoder_handles_one_byte_and_odd_chunk_splits() -> TestResult {
  let entries = vec![
    (Vec::new(), Vec::new()),
    (b"a".to_vec(), b"1".to_vec()),
    (vec![b'k'; 130], vec![b'v'; 300]),
    (b"tail".to_vec(), b"done".to_vec()),
  ];
  let mut raw = Vec::new();
  encode_batch(
    entries
      .iter()
      .map(|(key, value)| (key.as_slice(), value.as_slice())),
    &mut raw,
  );
  for chunk_size in [1_usize, 2, 3, 5, 7, 13, 64, 257] {
    let decoded = decode_chunks(&raw, chunk_size).map_err(|_| "decode failed")?;
    assert_eq!(decoded, entries, "chunk size {chunk_size}");
  }

  let mut decoder = FrameDecoder::new();
  decoder.feed(&raw);
  assert!(decoder.has_buffered());
  assert!(!decoder.is_eof());
  let mut decoded = Vec::new();
  loop {
    match decoder.next_record().map_err(|_| "decode failed")? {
      DecodeStep::Record(record) => decoded.push(record),
      DecodeStep::NeedMore => break,
      DecodeStep::End => break,
    }
  }
  assert_eq!(decoded, entries);
  assert!(!decoder.has_buffered());
  decoder.mark_eof();
  assert!(decoder.is_eof());
  assert!(matches!(decoder.next_record(), Ok(DecodeStep::End)));

  let mut spaced = FrameDecoder::with_capacity(16);
  spaced.feed(&raw);
  assert!(matches!(spaced.next_record(), Ok(DecodeStep::Record(_))));
  assert!(spaced.has_buffered());
  spaced.mark_eof();
  Ok(())
}

#[test]
fn frame_decoder_rejects_bad_varint_truncation_and_crc_flips() -> TestResult {
  let mut bad_varint = FrameDecoder::new();
  bad_varint.feed(&[0x80, 0x00]);
  assert!(matches!(
    bad_varint.next_record(),
    Err(SortError::CorruptRecord)
  ));

  let mut truncated_varint = FrameDecoder::new();
  truncated_varint.feed(&[0x80]);
  truncated_varint.mark_eof();
  assert!(matches!(
    truncated_varint.next_record(),
    Err(SortError::CorruptRecord)
  ));

  let mut truncated_raw = Vec::new();
  encode_record(b"key", b"value", &mut truncated_raw);
  truncated_raw.truncate(truncated_raw.len() - 2);
  let mut truncated = FrameDecoder::new();
  truncated.feed(&truncated_raw);
  truncated.mark_eof();
  assert!(matches!(
    truncated.next_record(),
    Err(SortError::CorruptRecord)
  ));

  let mut crc_flip = Vec::new();
  encode_record(b"key", b"value", &mut crc_flip);
  let last = crc_flip.len() - 1;
  crc_flip[last] ^= 0x01;
  let mut bad_crc = FrameDecoder::new();
  bad_crc.feed(&crc_flip);
  bad_crc.mark_eof();
  assert!(matches!(
    bad_crc.next_record(),
    Err(SortError::CorruptRecord)
  ));

  let mut payload_flip = Vec::new();
  encode_record(b"key", b"value", &mut payload_flip);
  payload_flip[2] ^= 0x80;
  let mut bad_payload = FrameDecoder::new();
  bad_payload.feed(&payload_flip);
  bad_payload.mark_eof();
  assert!(matches!(
    bad_payload.next_record(),
    Err(SortError::CorruptRecord)
  ));

  let mut two = Vec::new();
  encode_record(b"good", b"1", &mut two);
  encode_record(b"bad", b"2", &mut two);
  let last = two.len() - 1;
  two[last] ^= 0x01;
  let mut decoder = FrameDecoder::new();
  decoder.feed(&two);
  decoder.mark_eof();
  assert!(matches!(
    decoder.next_record(),
    Ok(DecodeStep::Record(record)) if record == entry("good", "1")
  ));
  assert!(matches!(
    decoder.next_record(),
    Err(SortError::CorruptRecord)
  ));
  Ok(())
}

#[test]
fn run_buffer_dedupe_policies() -> TestResult {
  let make = |policy| {
    let mut buf = RunBuffer::new(1 << 20, policy);
    for (key, value) in [("b", "2"), ("a", "1"), ("b", "2"), ("a", "0"), ("c", "3")] {
      buf.push(key.as_bytes().to_vec(), value.as_bytes().to_vec());
    }
    buf
  };

  let mut keep = make(DupPolicy::KeepAll);
  assert_eq!(
    keep.drain_sorted().map_err(|_| "drain failed")?,
    vec![
      entry("a", "1"),
      entry("a", "0"),
      entry("b", "2"),
      entry("b", "2"),
      entry("c", "3"),
    ]
  );

  let mut dedupe = make(DupPolicy::DedupeIdentical);
  assert_eq!(
    dedupe.drain_sorted().map_err(|_| "drain failed")?,
    vec![
      entry("a", "0"),
      entry("a", "1"),
      entry("b", "2"),
      entry("c", "3"),
    ]
  );

  let mut conflict = make(DupPolicy::RejectConflict);
  assert!(matches!(conflict.drain_sorted(), Err(SortError::Conflict)));
  assert!(conflict.is_empty());
  assert_eq!(conflict.byte_used(), 0);

  let mut identical = RunBuffer::new(1 << 20, DupPolicy::RejectConflict);
  identical.push(b"a".to_vec(), b"1".to_vec());
  identical.push(b"a".to_vec(), b"1".to_vec());
  identical.push(b"b".to_vec(), b"2".to_vec());
  assert_eq!(
    identical.drain_sorted().map_err(|_| "drain failed")?,
    vec![entry("a", "1"), entry("b", "2")]
  );
  Ok(())
}

#[test]
fn kway_merge_poll_and_supply_protocol() -> TestResult {
  let mut merge = KWayMerge::from_heads(
    vec![Some(entry("a", "1")), Some(entry("b", "2"))],
    DupPolicy::KeepAll,
  );
  assert_eq!(
    merge.poll_next().map_err(|_| "poll failed")?,
    MergeStep::NeedInput(0)
  );
  merge
    .supply(0, Some(entry("c", "3")))
    .map_err(|_| "supply failed")?;
  assert_eq!(
    merge.poll_next().map_err(|_| "poll failed")?,
    MergeStep::Entry(entry("a", "1"))
  );
  assert_eq!(
    merge.poll_next().map_err(|_| "poll failed")?,
    MergeStep::NeedInput(1)
  );
  merge.supply(1, None).map_err(|_| "supply failed")?;
  assert_eq!(
    merge.poll_next().map_err(|_| "poll failed")?,
    MergeStep::Entry(entry("b", "2"))
  );
  assert_eq!(
    merge.poll_next().map_err(|_| "poll failed")?,
    MergeStep::NeedInput(0)
  );
  merge.supply(0, None).map_err(|_| "supply failed")?;
  assert_eq!(
    merge.poll_next().map_err(|_| "poll failed")?,
    MergeStep::Entry(entry("c", "3"))
  );
  assert_eq!(
    merge.poll_next().map_err(|_| "poll failed")?,
    MergeStep::Done
  );

  let mut wrong_idx = KWayMerge::from_heads(vec![Some(entry("a", "1"))], DupPolicy::KeepAll);
  assert_eq!(
    wrong_idx.poll_next().map_err(|_| "poll failed")?,
    MergeStep::NeedInput(0)
  );
  assert!(matches!(
    wrong_idx.supply(1, None),
    Err(SortError::CorruptRecord)
  ));
  Ok(())
}

#[test]
fn kway_merge_dedupe_policies_across_streams() -> TestResult {
  let streams = vec![
    vec![entry("a", "1"), entry("c", "3")],
    vec![entry("a", "1"), entry("b", "2")],
    vec![entry("a", "2"), entry("b", "2")],
  ];

  let keep = merge_streams(&streams, DupPolicy::KeepAll).map_err(|_| "keep merge failed")?;
  assert_eq!(
    keep,
    vec![
      entry("a", "1"),
      entry("a", "1"),
      entry("a", "2"),
      entry("b", "2"),
      entry("b", "2"),
      entry("c", "3"),
    ]
  );

  let dedupe =
    merge_streams(&streams, DupPolicy::DedupeIdentical).map_err(|_| "dedupe merge failed")?;
  assert_eq!(
    dedupe,
    vec![
      entry("a", "1"),
      entry("a", "2"),
      entry("b", "2"),
      entry("c", "3"),
    ]
  );

  assert!(matches!(
    merge_streams(&streams, DupPolicy::RejectConflict),
    Err(SortError::Conflict)
  ));

  let identical = vec![
    vec![entry("a", "1"), entry("b", "2")],
    vec![entry("a", "1"), entry("c", "3")],
  ];
  let merged = merge_streams(&identical, DupPolicy::RejectConflict).map_err(|_| "merge failed")?;
  assert_eq!(
    merged,
    vec![entry("a", "1"), entry("b", "2"), entry("c", "3")]
  );
  Ok(())
}

#[test]
fn multi_round_merge_with_framing_and_kway_merge() -> TestResult {
  assert_eq!(
    next_merge_round((0..10_u32).collect::<Vec<_>>(), 4),
    vec![vec![0, 1, 2, 3], vec![4, 5, 6, 7], vec![8, 9]]
  );
  assert_eq!(next_merge_round(vec![7_u8], 1), vec![vec![7_u8]]);
  let empty: Vec<Vec<u8>> = next_merge_round(Vec::new(), 8);
  assert!(empty.is_empty());

  let mut raw_runs = Vec::new();
  let mut all_entries = Vec::new();
  for run_idx in 0..67_usize {
    let mut buf = RunBuffer::new(1 << 20, DupPolicy::DedupeIdentical);
    for step in 0..4_usize {
      let key_id = (run_idx * 7 + step * 13) % 53;
      let val_id = (run_idx + step * 3) % 6;
      let key = format!("key-{key_id:03}").into_bytes();
      let value = format!("val-{val_id:02}").into_bytes();
      all_entries.push((key.clone(), value.clone()));
      buf.push(key, value);
    }
    let sorted = buf.drain_sorted().map_err(|_| "run drain failed")?;
    let mut encoded = Vec::new();
    encode_batch(
      sorted
        .iter()
        .map(|(key, value)| (key.as_slice(), value.as_slice())),
      &mut encoded,
    );
    raw_runs.push(encoded);
  }
  assert!(raw_runs.len() > DEFAULT_MERGE_FAN_IN);
  let merged = merge_runs_rounds(raw_runs, 8, DupPolicy::DedupeIdentical)
    .map_err(|_| "multi-round merge failed")?;
  all_entries.sort_by(|lhs, rhs| lhs.0.cmp(&rhs.0).then_with(|| lhs.1.cmp(&rhs.1)));
  all_entries.dedup();
  assert_eq!(merged, all_entries);

  let mut conflict_runs = Vec::new();
  let mut unique = Vec::new();
  for run_idx in 0..25_usize {
    let mut buf = RunBuffer::new(1 << 20, DupPolicy::RejectConflict);
    for step in 0..3_usize {
      let key_id = (run_idx + step * 11) % 31;
      let key = format!("dup-{key_id:02}").into_bytes();
      let value = format!("same-{key_id:02}").into_bytes();
      unique.push((key.clone(), value.clone()));
      buf.push(key, value);
    }
    let sorted = buf.drain_sorted().map_err(|_| "run drain failed")?;
    let mut encoded = Vec::new();
    encode_batch(
      sorted
        .iter()
        .map(|(key, value)| (key.as_slice(), value.as_slice())),
      &mut encoded,
    );
    conflict_runs.push(encoded);
  }
  unique.sort_by(|lhs, rhs| lhs.0.cmp(&rhs.0));
  unique.dedup();
  let merged = merge_runs_rounds(conflict_runs, 4, DupPolicy::RejectConflict)
    .map_err(|_| "conflict merge failed")?;
  assert_eq!(merged, unique);
  Ok(())
}

#[test]
fn cfg_and_error_helpers() -> TestResult {
  let cfg = SortCfg::default();
  assert_eq!(cfg.budget_byte, DEFAULT_BUDGET_BYTE);
  assert_eq!(cfg.merge_fan_in, DEFAULT_MERGE_FAN_IN);
  assert_eq!(cfg.read_chunk_byte, DEFAULT_READ_CHUNK_BYTE);
  assert_eq!(cfg.write_chunk_byte, DEFAULT_WRITE_CHUNK_BYTE);
  cfg.validate().map_err(|_| "default cfg invalid")?;

  let custom = SortCfg::with_budget(4096);
  assert_eq!(custom.budget_byte, 4096);
  assert_eq!(custom.merge_fan_in, DEFAULT_MERGE_FAN_IN);
  assert_eq!(custom.read_chunk_byte, DEFAULT_READ_CHUNK_BYTE);
  assert_eq!(custom.write_chunk_byte, DEFAULT_WRITE_CHUNK_BYTE);
  assert!(matches!(
    (SortCfg {
      budget_byte: 0,
      ..custom
    })
    .validate(),
    Err(SortError::InvalidCfg(_))
  ));
  assert!(matches!(
    (SortCfg {
      merge_fan_in: 1,
      ..custom
    })
    .validate(),
    Err(SortError::InvalidCfg(_))
  ));
  assert!(matches!(
    (SortCfg {
      read_chunk_byte: 0,
      ..custom
    })
    .validate(),
    Err(SortError::InvalidCfg(_))
  ));
  assert!(matches!(
    (SortCfg {
      write_chunk_byte: 0,
      ..custom
    })
    .validate(),
    Err(SortError::InvalidCfg(_))
  ));

  let backend_err: SortError<io::Error> = SortError::Backend(io::Error::other("boom"));
  let mapped: SortError<u32> = backend_err.map_backend(|_| 7);
  assert_eq!(mapped.into_backend(), Some(7));
  let conflict: SortError<io::Error> = SortError::Conflict;
  assert!(conflict.into_backend().is_none());
  Ok(())
}
