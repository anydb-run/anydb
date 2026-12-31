use anydb_spi_kv::{CdcCursor, CdcEvent, CdcSource};

pub async fn drain_all<S: CdcSource>(
  src: &S,
  mut cursor: CdcCursor,
  page_size: usize,
) -> Vec<CdcEvent> {
  let mut out = Vec::new();
  loop {
    let page = src.poll_cdc(cursor, page_size, None).await.unwrap();
    assert!(page.event_li.len() <= page_size);
    for pair in page.event_li.windows(2) {
      assert!(pair[0].cursor() < pair[1].cursor());
    }
    cursor = page.next_cursor;
    out.extend(page.event_li);
    if !page.has_more {
      break;
    }
  }
  out
}
