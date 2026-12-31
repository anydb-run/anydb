//! Targeted `AR72_05` tests: missing attribute O(C) rejection, duplicate-key
//! cross-batch application, half-batch abort rollback, and three-round
//! idempotent replay verification.

use std::{io, net::Ipv4Addr, time::Duration};

use anydb_pg_net::{Conn, NetCfg};
use anydb_pg_repl::{
  Error, InboundRelation, InboundRow, InboundSink, PgReplSubscriber, PublishedRowFilter, Result,
  SslMode, SubscriberCfg,
};
use anydb_pg_server::{Incoming, Listener};
use hio::current_net_core;
use hio_exec::timeout;
use pg_copy_wire::BinaryWriter;

const COPY_TXN_BYTE_MAX: usize = 4 * 1024 * 1024;

#[derive(Default)]
struct TxnCopySink {
  staged: Vec<Vec<u8>>,
  committed: Vec<Vec<u8>>,
  commit_cnt: usize,
  abort_cnt: usize,
  insert_cnt: usize,
}

impl InboundSink for TxnCopySink {
  async fn begin(&mut self, _txn_source: u64) -> Result<()> {
    self.staged.clear();
    Ok(())
  }

  async fn commit(&mut self, _end_lsn: u64) -> Result<()> {
    for key in self.staged.drain(..) {
      if !self.committed.contains(&key) {
        self.committed.push(key);
      }
    }
    self.commit_cnt += 1;
    Ok(())
  }

  async fn abort(&mut self) -> Result<()> {
    self.staged.clear();
    self.abort_cnt += 1;
    Ok(())
  }

  async fn relation(&mut self, _relation: &InboundRelation) -> Result<()> {
    Ok(())
  }

  async fn insert(&mut self, _relation: &InboundRelation, row: &InboundRow) -> Result<()> {
    if let Some(Some(key)) = row.value_li.first() {
      self.insert_cnt += 1;
      self.staged.push(key.clone());
    }
    Ok(())
  }

  async fn update(
    &mut self,
    _relation: &InboundRelation,
    _old: Option<&InboundRow>,
    _row: &InboundRow,
  ) -> Result<()> {
    Ok(())
  }

  async fn delete(&mut self, _relation: &InboundRelation, _key: &InboundRow) -> Result<()> {
    Ok(())
  }

  async fn truncate(&mut self, _rel_id_li: &[u32], _option: u8) -> Result<()> {
    Ok(())
  }

  async fn read_row(
    &mut self,
    _relation: &InboundRelation,
    _key: &InboundRow,
  ) -> Result<Option<InboundRow>> {
    Ok(None)
  }

  async fn set_session_replication_role(&mut self, _replica: bool) -> Result<()> {
    Ok(())
  }
}

fn push_row(buf: &mut Vec<u8>, payload: &[u8]) {
  buf.extend_from_slice(&1_i16.to_be_bytes());
  buf.extend_from_slice(&(payload.len() as i32).to_be_bytes());
  buf.extend_from_slice(payload);
}

fn encode_data_row(col_li: &[Option<&[u8]>]) -> Vec<u8> {
  let mut body = Vec::new();
  body.extend_from_slice(&(col_li.len() as i16).to_be_bytes());
  for col in col_li {
    match col {
      None => body.extend_from_slice(&(-1_i32).to_be_bytes()),
      Some(raw) => {
        body.extend_from_slice(&(raw.len() as i32).to_be_bytes());
        body.extend_from_slice(raw);
      }
    }
  }
  body
}

async fn write_ready(conn: &mut Conn, tag: &[u8]) -> io::Result<()> {
  conn.write_frame(b'C', tag).await?;
  conn.write_frame(b'Z', b"I").await?;
  conn.flush().await?;
  Ok(())
}

async fn serve_missing_attr_publisher(mut conn: Conn, total_col_cnt: usize) -> io::Result<()> {
  conn.read_startup().await?;
  conn.write_frame(b'R', &0_i32.to_be_bytes()).await?;
  conn.write_frame(b'Z', b"I").await?;
  conn.flush().await?;

  let meta_q = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing metadata query"))?;
  assert_eq!(meta_q.tag, b'Q');
  for attnum in 1..=total_col_cnt {
    let att_s = attnum.to_string();
    let name_s = format!("c{attnum}");
    let row = encode_data_row(&[
      Some(b"1"),
      Some(b"d"),
      Some(att_s.as_bytes()),
      Some(name_s.as_bytes()),
      Some(b"23"),
      Some(b"-1"),
      Some(if attnum == 1 { b"t" } else { b"f" }),
    ]);
    conn.write_frame(b'D', &row).await?;
  }
  write_ready(&mut conn, b"SELECT 1200\0").await?;

  let att_q = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing publication column query"))?;
  assert_eq!(att_q.tag, b'Q');
  conn
    .write_frame(b'D', &encode_data_row(&[Some(b"{1,9999}")]))
    .await?;
  write_ready(&mut conn, b"SELECT 1\0").await?;
  Ok(())
}

async fn serve_three_row_copy(mut conn: Conn, fail_after_row3: bool) -> io::Result<()> {
  conn.read_startup().await?;
  conn.write_frame(b'R', &0_i32.to_be_bytes()).await?;
  conn.write_frame(b'Z', b"I").await?;
  conn.flush().await?;

  let meta_q = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing metadata query"))?;
  assert_eq!(meta_q.tag, b'Q');
  let meta_row = encode_data_row(&[
    Some(b"1"),
    Some(b"d"),
    Some(b"1"),
    Some(b"v"),
    Some(b"25"),
    Some(b"-1"),
    Some(b"t"),
  ]);
  conn.write_frame(b'D', &meta_row).await?;
  write_ready(&mut conn, b"SELECT 1\0").await?;

  let att_q = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing publication column query"))?;
  assert_eq!(att_q.tag, b'Q');
  conn.write_frame(b'D', &encode_data_row(&[None])).await?;
  write_ready(&mut conn, b"SELECT 1\0").await?;

  let copy_q = conn
    .read_frame()
    .await?
    .ok_or_else(|| io::Error::other("missing COPY query"))?;
  assert_eq!(copy_q.tag, b'Q');
  conn.write_frame(b'H', &[1, 0, 1, 0, 1]).await?;

  let mut first = Vec::new();
  BinaryWriter::write_header(&mut first);
  push_row(&mut first, b"k1");
  let rotate_payload = vec![b'r'; COPY_TXN_BYTE_MAX];
  push_row(&mut first, &rotate_payload);
  conn.write_frame(b'd', &first).await?;

  let mut half_batch = Vec::new();
  push_row(&mut half_batch, b"k3");
  // A duplicate key in the rotated batch must still take effect only once.
  push_row(&mut half_batch, b"k1");
  if fail_after_row3 {
    conn.write_frame(b'd', &half_batch).await?;
    conn.flush().await?;
    drop(conn);
    return Ok(());
  }
  half_batch.extend_from_slice(&(-1_i16).to_be_bytes());
  conn.write_frame(b'd', &half_batch).await?;
  conn.write_frame(b'c', &[]).await?;
  write_ready(&mut conn, b"COPY 4\0").await?;
  Ok(())
}

#[hio::test]
async fn ar72_05_copy_abort_reopen_does_not_replay_half_batch_across_three_rounds() -> io::Result<()>
{
  let miss_listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg::default(),
  )?;
  let miss_addr = miss_listener.tcp_addr()?;
  let miss_server = async move {
    let conn = match miss_listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(Error::Protocol("expected replication connection".into())),
    };
    serve_missing_attr_publisher(*conn, 1200)
      .await
      .map_err(|err| Error::Backend(err.to_string()))
  };
  let miss_client = async move {
    let mut cfg = SubscriberCfg::new("127.0.0.1", miss_addr.port(), "repl", "app", "pw", "slot_m");
    cfg.binary = true;
    cfg.ssl_mode = SslMode::Disable;
    cfg.publication_li = vec![String::from("pub_miss")];
    let mut sub = PgReplSubscriber::connect(cfg).await?;
    let mut sink = TxnCopySink::default();
    let err = match sub
      .copy_initial_table(
        "public",
        "wide_t",
        &PublishedRowFilter::Unrestricted,
        &mut sink,
      )
      .await
    {
      Ok(applied) => {
        return Err(Error::Protocol(format!(
          "missing attribute number must fail, applied {applied}"
        )));
      }
      Err(err) => err,
    };
    assert!(
      err
        .to_string()
        .contains("references missing attribute 9999"),
      "unexpected error: {err}"
    );
    Ok::<(), Error>(())
  };
  timeout(Duration::from_secs(15), async {
    hio::try_join(miss_server, miss_client).await
  })
  .await
  .map_err(|_| io::Error::other("missing attnum test timed out"))?
  .map_err(|err| io::Error::other(err.to_string()))?;

  // Round 0 aborts mid-batch after batch 1 commits; rounds 1..=3 replay idempotently.
  let mut sink = TxnCopySink::default();
  for round in 0..4_usize {
    let fail = round == 0;
    let listener = Listener::bind_tcp(
      current_net_core(),
      (Ipv4Addr::LOCALHOST, 0),
      NetCfg::default(),
    )?;
    let addr = listener.tcp_addr()?;
    let server = async move {
      let conn = match listener.accept().await {
        Ok(Incoming::Conn(conn)) => conn,
        _ => return Err(Error::Protocol("expected replication connection".into())),
      };
      serve_three_row_copy(*conn, fail)
        .await
        .map_err(|err| Error::Backend(err.to_string()))
    };
    let port = addr.port();
    let client = async {
      let mut cfg = SubscriberCfg::new("127.0.0.1", port, "repl", "app", "pw", "slot_3r");
      cfg.binary = true;
      cfg.ssl_mode = SslMode::Disable;
      cfg.publication_li = vec![String::from("pub_3r")];
      let mut sub = PgReplSubscriber::connect(cfg).await?;
      sub
        .copy_initial_table("public", "t3", &PublishedRowFilter::Unrestricted, &mut sink)
        .await
    };
    let res = timeout(Duration::from_secs(15), async {
      hio::try_join(server, client).await
    })
    .await
    .map_err(|_| io::Error::other("three-round copy test timed out"))?;
    if fail {
      let err = match res {
        Ok(((), applied)) => {
          return Err(io::Error::other(format!(
            "interrupted stream must abort half batch, applied {applied}"
          )));
        }
        Err(err) => err,
      };
      assert!(
        err.to_string().contains("COPY stream ended unexpectedly"),
        "unexpected abort error: {err}"
      );
      assert_eq!(sink.abort_cnt, 1);
      assert_eq!(sink.commit_cnt, 1);
      assert_eq!(sink.committed.len(), 2);
      assert!(sink.staged.is_empty());
    } else {
      let ((), applied) = res.map_err(|err| io::Error::other(err.to_string()))?;
      assert_eq!(applied, 4);
      assert_eq!(sink.committed.len(), 3);
    }
  }
  assert_eq!(sink.insert_cnt, 16);
  assert_eq!(sink.commit_cnt, 7);
  assert_eq!(sink.committed[0], b"k1");
  assert_eq!(sink.committed[1].len(), COPY_TXN_BYTE_MAX);
  assert_eq!(sink.committed[2], b"k3");
  Ok(())
}
