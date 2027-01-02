use std::time::{Duration, Instant};

use anydb_spi_rel::{RelResult, SpiRowCodec, decode_spi_row, encode_spi_row, project_spi_row};
use anydb_spi_type::{
  ColId, ColSchema, Datum, InetAddr, OwnedDatum, RowCodec, RowRef, RowScratch, SqlType,
};

fn build_row_cols(width: usize, stride: u32, half_null: bool) -> Vec<(ColId, OwnedDatum)> {
  let mut cols = Vec::with_capacity(width);
  for i in 0..width {
    let cid = ColId::new(1 + (i as u32) * stride);
    let val = if half_null && ((i ^ (i >> 1)) & 1) == 0 {
      OwnedDatum::Null
    } else {
      match i % 6 {
        0 => OwnedDatum::Uint8(i as u64 * 17 + 3),
        1 => OwnedDatum::Text(format!("col_{i:03}").into()),
        2 => OwnedDatum::Bool(i % 4 == 2),
        3 => OwnedDatum::Float4(i as f32 * 0.25),
        4 => OwnedDatum::Bytea(vec![(i & 0xFF) as u8; (i % 5) + 1].into()),
        _ => OwnedDatum::Inet(InetAddr::v4([10, 0, (i >> 8) as u8, (i & 0xFF) as u8], 24).unwrap()),
      }
    };
    cols.push((cid, val));
  }
  cols
}

fn ref_project_row(raw: &[u8], proj: &[ColId]) -> RelResult<Vec<u8>> {
  let decoded = decode_spi_row(raw)?;
  let filtered: Vec<(ColId, OwnedDatum)> = decoded
    .into_iter()
    .filter(|(cid, _)| proj.is_empty() || proj.contains(cid))
    .collect();
  encode_spi_row(&filtered)
}

fn make_proj(cols: &[(ColId, OwnedDatum)], take: usize, rev: bool, dup: bool) -> Vec<ColId> {
  let mut out: Vec<ColId> = if take == 0 {
    Vec::new()
  } else if take == cols.len() {
    cols.iter().map(|(c, _)| *c).collect()
  } else if take == 1 {
    vec![cols[cols.len() / 2].0]
  } else {
    cols.iter().step_by(2).take(take).map(|(c, _)| *c).collect()
  };
  if rev {
    out.reverse();
  }
  if dup && !out.is_empty() {
    let extra = out.clone();
    out.extend(extra);
  }
  out
}

#[test]
fn sf15_projection_byte_exact_matrix_dense_sparse_orders_dups_nulls() {
  let mut scratch = RowScratch::new();
  for width in [16_usize, 128, 512] {
    for stride in [1_u32, 3, 100_003] {
      for half_null in [false, true] {
        let cols = build_row_cols(width, stride, half_null);
        let raw = encode_spi_row(&cols).expect("encode row");
        for take in [0_usize, 1, width / 2, width] {
          for (rev, dup) in [(false, false), (true, false), (true, true)] {
            if take == 0 && (rev || dup) {
              continue;
            }
            let proj = make_proj(&cols, take, rev, dup);
            let got = project_spi_row(&raw, &proj).expect("project_spi_row");
            let want = ref_project_row(&raw, &proj).expect("ref_project_row");
            assert_eq!(
              got, want,
              "mismatch width={width} stride={stride} half_null={half_null} take={take} rev={rev} dup={dup}"
            );

            let view = SpiRowCodec
              .decode_row(&[], &raw, &proj, &mut scratch)
              .expect("decode_row proj");
            let via_decode: Vec<(ColId, OwnedDatum)> =
              view.iter().map(|(c, d)| (c, d.to_owned())).collect();
            let roundtrip = decode_spi_row(&got).expect("decode projected");
            assert_eq!(via_decode, roundtrip);
          }
        }
        // Disjoint missing column ID returns empty canonical row.
        let miss = [ColId::new(u32::MAX - 7)];
        assert_eq!(
          project_spi_row(&raw, &miss).expect("missing proj"),
          ref_project_row(&raw, &miss).expect("ref missing")
        );
      }
    }
  }
}

#[test]
fn sf15_schema_dense_projection_matrix_across_widths() {
  let mut scratch = RowScratch::new();
  for width in [16_usize, 128, 512] {
    let mut schema = Vec::with_capacity(width);
    let mut ids = Vec::with_capacity(width);
    let mut datums = Vec::with_capacity(width);
    for i in 0..width {
      let cid = ColId::new(i as u32 + 1);
      ids.push(cid);
      let (ty, d) = if i % 2 == 0 {
        (
          SqlType::Int8,
          if i % 4 == 0 {
            Datum::Null
          } else {
            Datum::Int8(i as i64)
          },
        )
      } else {
        (
          SqlType::Text,
          if i % 4 == 3 {
            Datum::Null
          } else {
            Datum::Text("v")
          },
        )
      };
      schema.push(ColSchema::new(cid, "c", ty, false));
      datums.push(d);
    }
    let mut raw = Vec::new();
    SpiRowCodec
      .encode_row(&schema, &RowRef::new(&ids, &datums), &mut raw)
      .expect("encode schema dense");

    for take in [0_usize, 1, width / 2, width] {
      let mut proj: Vec<ColId> = if take == 0 {
        Vec::new()
      } else if take == 1 {
        vec![ids[width - 1]]
      } else {
        ids
          .iter()
          .step_by(if take == width { 1 } else { 2 })
          .copied()
          .collect()
      };
      proj.reverse();
      if !proj.is_empty() {
        let copy = proj.clone();
        proj.extend(copy);
      }
      let view = SpiRowCodec
        .decode_row(&schema, &raw, &proj, &mut scratch)
        .expect("decode schema dense");
      let expected_len = if proj.is_empty() {
        width
      } else if take == 1 {
        1
      } else {
        width / if take == width { 1 } else { 2 }
      };
      assert_eq!(view.len(), expected_len);
      for (idx, (cid, datum)) in view.iter().enumerate() {
        let slot = (cid.get() - 1) as usize;
        assert_eq!(datum, datums[slot]);
        if idx > 0 {
          assert!(view.col_id_at(idx - 1).unwrap() < cid);
        }
      }
    }
  }
}

#[test]
fn sf15_corrupt_unselected_columns_and_unordered_rows_are_handled_strictly() {
  let mut scratch = RowScratch::new();
  // 10 columns with half nulls so trailing null bitmap byte has unused upper padding bits.
  let cols = build_row_cols(10, 1, true);
  let raw = encode_spi_row(&cols).expect("encode 10 cols");
  let sel = [ColId::new(1)];

  // Baseline valid projection succeeds.
  assert_eq!(
    project_spi_row(&raw, &sel).expect("valid proj"),
    ref_project_row(&raw, &sel).expect("valid ref")
  );

  // Header offsets for dense 10-col row with FLAG_HAS_NULL:
  // header(2) | bitmap(2) | tags(5) | offsets(10*2 = 20) | payload(...)
  let bitmap_pad_idx = 3_usize;
  let tags_start = 4_usize;
  let off_start = 9_usize;

  // 1. Non-zero null bitmap padding bits must fail.
  let mut bad_pad = raw.clone();
  bad_pad[bitmap_pad_idx] |= 0x80;
  assert!(project_spi_row(&bad_pad, &sel).is_err());
  assert!(
    SpiRowCodec
      .decode_row(&[], &bad_pad, &sel, &mut scratch)
      .is_err()
  );

  // 2. Regressing offset on unselected column (slot 6 end < slot 5 end) must fail.
  let mut bad_regress = raw.clone();
  let slot5_end = u16::from_le_bytes([bad_regress[off_start + 10], bad_regress[off_start + 11]]);
  bad_regress[off_start + 12..off_start + 14]
    .copy_from_slice(&slot5_end.saturating_sub(1).to_le_bytes());
  assert!(project_spi_row(&bad_regress, &sel).is_err());
  assert!(
    SpiRowCodec
      .decode_row(&[], &bad_regress, &sel, &mut scratch)
      .is_err()
  );

  // 3. Non-zero span on NULL unselected column (slot 3 has bit 3 set; make end > prev) must fail.
  let mut bad_null_span = raw.clone();
  let slot3_end = u16::from_le_bytes([bad_null_span[off_start + 6], bad_null_span[off_start + 7]]);
  bad_null_span[off_start + 6..off_start + 8].copy_from_slice(&(slot3_end + 1).to_le_bytes());
  assert!(project_spi_row(&bad_null_span, &sel).is_err());
  assert!(
    SpiRowCodec
      .decode_row(&[], &bad_null_span, &sel, &mut scratch)
      .is_err()
  );

  // 4. Non-null unselected column carrying TAG_NULL (0) must fail.
  let mut bad_tag = raw.clone();
  bad_tag[tags_start + 4] = 0;
  assert!(project_spi_row(&bad_tag, &sel).is_err());
  assert!(
    SpiRowCodec
      .decode_row(&[], &bad_tag, &sel, &mut scratch)
      .is_err()
  );

  // 5. Trailing byte or truncated byte must fail even when unselected.
  let mut trailing = raw.clone();
  trailing.push(0xAA);
  assert!(project_spi_row(&trailing, &sel).is_err());
  let truncated = &raw[..raw.len() - 1];
  assert!(project_spi_row(truncated, &sel).is_err());

  // 6. Unordered or duplicate sparse column IDs must be rejected on decode and projection.
  let unordered_cols = vec![
    (ColId::new(100_000), OwnedDatum::Uint8(10)),
    (ColId::new(5), OwnedDatum::Text("five".into())),
    (ColId::new(200_000), OwnedDatum::Null),
    (ColId::new(2), OwnedDatum::Bool(true)),
    (ColId::new(300_000), OwnedDatum::Uint4(30)),
    (ColId::new(1), OwnedDatum::Int8(-1)),
  ];
  let unordered_raw = encode_spi_row(&unordered_cols).expect("encode unordered");
  let sparse_proj = vec![ColId::new(1), ColId::new(5)];
  assert!(project_spi_row(&unordered_raw, &sparse_proj).is_err());
  assert!(
    SpiRowCodec
      .decode_row(&[], &unordered_raw, &sparse_proj, &mut scratch)
      .is_err()
  );
}

#[test]
fn sf15_sparse_max_col_id_and_zero_col_id_no_oom() {
  let zero_cols = vec![
    (ColId::new(0), OwnedDatum::Uint4(7)),
    (ColId::new(1), OwnedDatum::Text("one".into())),
  ];
  let zero_raw = encode_spi_row(&zero_cols).expect("encode zero col_id");
  assert!(project_spi_row(&zero_raw, &[ColId::new(1)]).is_err());

  let cols = vec![
    (ColId::new(1), OwnedDatum::Text("one".into())),
    (ColId::new(50_000_000), OwnedDatum::Null),
    (ColId::new(u32::MAX - 1), OwnedDatum::Uint8(42)),
    (ColId::new(u32::MAX), OwnedDatum::Bool(true)),
  ];
  let raw = encode_spi_row(&cols).expect("encode extreme sparse");
  let proj = vec![
    ColId::new(u32::MAX),
    ColId::new(50_000_000),
    ColId::new(1),
    ColId::new(999_999_999),
    ColId::new(1),
  ];
  let got = project_spi_row(&raw, &proj).expect("extreme sparse project");
  assert_eq!(got, ref_project_row(&raw, &proj).expect("ref extreme"));
}

#[test]
fn sf15_cold_warm_projection_scaling_and_p99_regression() {
  let mut scratch = RowScratch::new();
  let mut durations = Vec::with_capacity(64);
  for &(width, stride) in &[(16_usize, 1_u32), (128, 1), (512, 1), (512, 100_003)] {
    let cols = build_row_cols(width, stride, true);
    let raw = encode_spi_row(&cols).expect("encode bench row");
    for take in [1_usize, width / 2, width] {
      let proj = make_proj(&cols, take, true, false);
      // Warmup 1 pass.
      let _ = project_spi_row(&raw, &proj).expect("warmup proj");
      let _ = SpiRowCodec
        .decode_row(&[], &raw, &proj, &mut scratch)
        .expect("warmup decode");
      let warm_cap = scratch.capacity();

      // Cold projections (fresh output Vec per iteration) & warm scratch decode loop.
      durations.clear();
      let rounds = 32_usize;
      for _ in 0..rounds {
        let t0 = Instant::now();
        let out = project_spi_row(&raw, &proj).expect("cold proj");
        let view = SpiRowCodec
          .decode_row(&[], &raw, &proj, &mut scratch)
          .expect("warm decode");
        assert!(!out.is_empty());
        assert_eq!(view.len(), take);
        assert_eq!(scratch.capacity(), warm_cap);
        durations.push(t0.elapsed());
      }
      durations.sort_unstable();
      let p99 = durations[(durations.len() * 99) / 100];
      // Guard only against pathological stalls while keeping debug CI flake-free.
      assert!(
        p99 < Duration::from_secs(2),
        "width={width} take={take} p99={p99:?}"
      );
    }
  }
}
