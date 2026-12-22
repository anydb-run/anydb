use anydb_base::{Datum, SqlType};
use anydb_plan::stats::{AnalyzeColumnResp, encode_sample, frequency_key};

type ColStatSeed<'a> = (i64, u64, u64, u64, &'a [(&'a str, u64)]);

pub fn encode_table(phys_id: i64, row_cnt: u64, col_li: &[ColStatSeed<'_>]) -> Vec<u8> {
  let col_li: Vec<_> = col_li
    .iter()
    .map(
      |&(column_id, row_cnt, null_cnt, ndv, mcv)| AnalyzeColumnResp {
        column_id,
        row_cnt,
        null_cnt,
        ndv,
        histogram: None,
        sketch: None,
        distribution: Default::default(),
        mcv_li: mcv
          .iter()
          .map(|&(text, count)| {
            let key = frequency_key(Datum::Text(text), SqlType::Text).unwrap();
            (key.into_vec(), count)
          })
          .collect(),
      },
    )
    .collect();
  encode_sample(phys_id, row_cnt, &col_li)
}
