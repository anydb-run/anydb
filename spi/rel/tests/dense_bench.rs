//! Comparative timing for schema-driven row encoding.

use std::{
  hint::black_box,
  io::{Write, stdout},
  time::Instant,
};

use anydb_spi_rel::SpiRowCodec;
use anydb_spi_type::{ColId, ColSchema, Datum, RowCodec, RowRef, RowScratch, SqlType};

#[test]
fn dense_bench() {
  let mut report = stdout().lock();
  for width in [16_u32, 64, 128, 256, 512, 1024] {
    let id_li = (1..=width).map(ColId::new).collect::<Vec<_>>();
    let schema = id_li
      .iter()
      .map(|&id| ColSchema::new(id, "n", SqlType::Int4, true))
      .collect::<Vec<_>>();
    let val_li = (0..width)
      .map(|i| Datum::Int4(i as i32))
      .collect::<Vec<_>>();
    let mut out = Vec::new();
    for (case, key_li) in [
      ("ordered", id_li.clone()),
      ("reversed", id_li.iter().rev().copied().collect()),
      ("missing", id_li.iter().step_by(2).copied().collect()),
    ] {
      let row = RowRef::new(&key_li, &val_li);
      let cnt = 65_536 / width;
      out.clear();
      SpiRowCodec.encode_row(&schema, &row, &mut out).unwrap();
      let mut scratch = RowScratch::new();
      let decoded = SpiRowCodec
        .decode_row(&schema, &out, &[], &mut scratch)
        .unwrap();
      for id in [1, 2, width / 2, width] {
        let key = ColId::new(id);
        assert_eq!(decoded.get(key), Some(row.get(key).unwrap_or(Datum::Null)));
      }
      let mut timing = [0_u128; 5];
      for elapsed in &mut timing {
        let now = Instant::now();
        for _ in 0..cnt {
          out.clear();
          SpiRowCodec
            .encode_row(black_box(&schema), black_box(&row), &mut out)
            .unwrap();
          black_box(&out);
        }
        *elapsed = now.elapsed().as_nanos();
      }
      timing.sort_unstable();
      writeln!(
        report,
        "{case} {width}: {:.2} ns/row",
        timing[2] as f64 / f64::from(cnt)
      )
      .unwrap();
    }
  }
}
